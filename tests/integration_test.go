//go:build integration

package yuumi_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	yuumi "github.com/YuumiConnectionLibrary/yuumi"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	integrationPipeName = "my-service"
	pongTimeout         = 5 * time.Second
)

type cppServerRunner struct {
	cmd      *exec.Cmd
	waitDone chan error
	stopOnce sync.Once
}

type prereqMissingError struct {
	message string
}

func (e prereqMissingError) Error() string {
	return e.message
}

func startCPPServer(binaryPath string, expectedPID int) (*cppServerRunner, error) {
	cmd := exec.Command(binaryPath, strconv.Itoa(expectedPID))

	var logBuffer bytes.Buffer
	cmd.Stdout = &logBuffer
	cmd.Stderr = &logBuffer

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start C++ server binary %q: %w", binaryPath, err)
	}

	runner := &cppServerRunner{
		cmd:      cmd,
		waitDone: make(chan error, 1),
	}

	go func() {
		waitErr := cmd.Wait()
		if waitErr != nil {
			waitErr = fmt.Errorf("%w. output: %s", waitErr, strings.TrimSpace(logBuffer.String()))
		}
		runner.waitDone <- waitErr
		close(runner.waitDone)
	}()

	return runner, nil
}

func (r *cppServerRunner) Stop() error {
	var stopErr error
	r.stopOnce.Do(func() {
		if r.cmd == nil || r.cmd.Process == nil {
			return
		}

		_ = r.cmd.Process.Signal(os.Interrupt)

		select {
		case waitErr := <-r.waitDone:
			if waitErr != nil {
				stopErr = fmt.Errorf("server exited with error: %w", waitErr)
			}
		case <-time.After(pongTimeout):
			if killErr := r.cmd.Process.Kill(); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
				stopErr = fmt.Errorf("failed to kill server process after timeout: %w", killErr)
				return
			}

			if waitErr := <-r.waitDone; waitErr != nil {
				if exitErr := new(exec.ExitError); errors.As(waitErr, &exitErr) {
					return
				}
				stopErr = fmt.Errorf("server wait after kill failed: %w", waitErr)
			}
		}
	})
	return stopErr
}

func TestIntegrationPingPong(t *testing.T) {
	cmakePath, err := exec.LookPath("cmake")
	if err != nil {
		t.Skip("cmake non disponibile: test di integrazione saltato")
	}

	cppRepoRoot, err := resolveCPPRepoRoot()
	if err != nil {
		t.Fatalf("impossibile risolvere il repository yuumi-cpp: %v", err)
	}

	cppBinary, err := buildCPPServerBinary(cmakePath, cppRepoRoot)
	if err != nil {
		var prereqErr prereqMissingError
		if errors.As(err, &prereqErr) {
			t.Skipf("prerequisiti build C++ non disponibili: %s", prereqErr.Error())
		}
		t.Fatalf("build del server C++ fallita: %v", err)
	}

	for _, enc := range []yuumi.Encoding{yuumi.EncodingJSON, yuumi.EncodingMsgPack} {
		t.Run(encodingName(enc), func(t *testing.T) {
			runner, err := startCPPServer(cppBinary, os.Getpid())
			if err != nil {
				t.Fatalf("avvio server C++ fallito: %v", err)
			}
			defer func() {
				if stopErr := runner.Stop(); stopErr != nil {
					t.Fatalf("arresto server C++ fallito: %v", stopErr)
				}
			}()

			conn, err := connectWithRetry(integrationPipeName, pongTimeout)
			if err != nil {
				t.Fatalf("connessione al server fallita: %v", err)
			}
			defer func() {
				if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					t.Fatalf("chiusura connessione client fallita: %v", closeErr)
				}
			}()

			if err := performHandshake(conn, enc); err != nil {
				t.Fatalf("handshake %s fallito: %v", encodingName(enc), err)
			}

			if err := sendFrame(conn, map[string]interface{}{"action": "ping"}, yuumi.ChannelCommand, enc); err != nil {
				t.Fatalf("invio ping su ChannelCommand fallito (%s): %v", encodingName(enc), err)
			}

			payload, channel, err := waitForPong(conn, enc, pongTimeout)
			if err != nil {
				t.Fatalf("attesa pong su ChannelData fallita (%s): %v", encodingName(enc), err)
			}

			if channel != yuumi.ChannelData {
				t.Fatalf("canale risposta errato (%s): atteso ChannelData, ottenuto %v", encodingName(enc), channel)
			}

			if action, ok := payload["action"].(string); !ok || action != "pong" {
				t.Fatalf("payload risposta errato (%s): atteso action=pong, ottenuto %v", encodingName(enc), payload)
			}
		})
	}
}

func resolveCPPRepoRoot() (string, error) {
	if envPath := strings.TrimSpace(os.Getenv("YUUMI_CPP_DIR")); envPath != "" {
		if fileExists(filepath.Join(envPath, "include", "yuumi", "bridge.hpp")) {
			return envPath, nil
		}
	}

	candidates := []string{}

	if wd, err := os.Getwd(); err == nil {
		candidates = append(candidates,
			filepath.Join(wd, "..", "yuumi-cpp"),
			filepath.Join(wd, "..", "..", "yuumi-cpp"),
			filepath.Join(wd, "yuumi-cpp"),
		)
	}

	if _, file, _, ok := runtime.Caller(0); ok {
		testsDir := filepath.Dir(file)
		repoDir := filepath.Dir(testsDir)
		candidates = append(candidates, filepath.Join(repoDir, "..", "yuumi-cpp"))
	}

	for _, candidate := range candidates {
		if fileExists(filepath.Join(candidate, "include", "yuumi", "bridge.hpp")) {
			return filepath.Clean(candidate), nil
		}
	}

	return "", fmt.Errorf("repository yuumi-cpp non trovato (usa YUUMI_CPP_DIR)")
}

func buildCPPServerBinary(cmakePath, cppRepoRoot string) (string, error) {
	buildDir := filepath.Join(cppRepoRoot, "build", "integration-test")

	configureArgs := []string{
		"-S", cppRepoRoot,
		"-B", buildDir,
		"-DYUUMI_BUILD_TESTS=OFF",
		"-DYUUMI_BUILD_EXAMPLES=ON",
	}
	configure := exec.Command(cmakePath, configureArgs...)
	configureOutput, configureErr := configure.CombinedOutput()
	if configureErr != nil {
		out := strings.TrimSpace(string(configureOutput))
		if strings.Contains(out, "VCPKG_ROOT is not set") ||
			strings.Contains(out, "could not find any instance of Visual Studio") ||
			strings.Contains(out, "CMAKE_CXX_COMPILER") {
			return "", prereqMissingError{message: out}
		}
		return "", fmt.Errorf("cmake configure failed: %w (output: %s)", configureErr, out)
	}

	buildArgs := []string{
		"--build", buildDir,
		"--target", "yuumi_cpp_server",
	}
	if runtime.GOOS == "windows" {
		buildArgs = append(buildArgs, "--config", "Debug")
	}
	build := exec.Command(cmakePath, buildArgs...)
	buildOutput, buildErr := build.CombinedOutput()
	if buildErr != nil {
		out := strings.TrimSpace(string(buildOutput))
		if strings.Contains(out, "is not recognized") ||
			strings.Contains(out, "No such file or directory") {
			return "", prereqMissingError{message: out}
		}
		return "", fmt.Errorf("cmake build failed: %w (output: %s)", buildErr, out)
	}

	binaryCandidates := []string{
		filepath.Join(buildDir, "yuumi_cpp_server"),
		filepath.Join(buildDir, "yuumi_cpp_server.exe"),
		filepath.Join(buildDir, "Debug", "yuumi_cpp_server.exe"),
		filepath.Join(buildDir, "Release", "yuumi_cpp_server.exe"),
	}
	for _, candidate := range binaryCandidates {
		if fileExists(candidate) {
			return candidate, nil
		}
	}

	return "", fmt.Errorf("binario yuumi_cpp_server non trovato in %q", buildDir)
}

func connectWithRetry(pipeName string, timeout time.Duration) (net.Conn, error) {
	address := yuumi.ResolveTransportAddress(pipeName)
	deadline := time.Now().Add(timeout)

	var lastErr error
	for {
		conn, err := net.DialTimeout("unix", address, 300*time.Millisecond)
		if err == nil {
			return conn, nil
		}
		lastErr = err

		if time.Now().After(deadline) {
			return nil, fmt.Errorf("impossibile connettersi a %q entro %s: %w", address, timeout, lastErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func performHandshake(conn net.Conn, enc yuumi.Encoding) error {
	handshake := make([]byte, 16)
	binary.BigEndian.PutUint32(handshake[0:4], 0x59554D49)
	binary.BigEndian.PutUint32(handshake[4:8], uint32(yuumi.ProtocolVersion))
	binary.BigEndian.PutUint32(handshake[8:12], uint32(os.Getpid()))
	handshake[12] = byte(enc)

	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return fmt.Errorf("set write deadline handshake failed: %w", err)
	}
	if _, err := conn.Write(handshake); err != nil {
		return fmt.Errorf("write handshake failed: %w", err)
	}

	ack := make([]byte, 4)
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return fmt.Errorf("set read deadline handshake failed: %w", err)
	}
	if _, err := io.ReadFull(conn, ack); err != nil {
		return fmt.Errorf("read handshake ack failed: %w", err)
	}
	if yuumi.Encoding(ack[0]) != enc {
		return fmt.Errorf("encoding ack mismatch: atteso 0x%02x, ricevuto 0x%02x", byte(enc), ack[0])
	}

	if err := conn.SetDeadline(time.Time{}); err != nil {
		return fmt.Errorf("reset socket deadline failed: %w", err)
	}
	return nil
}

func sendFrame(conn net.Conn, payload map[string]interface{}, ch yuumi.Channel, enc yuumi.Encoding) error {
	body, err := marshalPayload(payload, enc)
	if err != nil {
		return fmt.Errorf("marshal payload failed: %w", err)
	}

	header := make([]byte, 6)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(body)))
	header[4] = byte(ch)
	header[5] = 0

	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return fmt.Errorf("set write deadline frame failed: %w", err)
	}
	if _, err := conn.Write(append(header, body...)); err != nil {
		return fmt.Errorf("write frame failed: %w", err)
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		return fmt.Errorf("reset write deadline frame failed: %w", err)
	}
	return nil
}

func waitForPong(conn net.Conn, enc yuumi.Encoding, timeout time.Duration) (map[string]interface{}, yuumi.Channel, error) {
	type frameResult struct {
		payload map[string]interface{}
		channel yuumi.Channel
		err     error
	}

	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return nil, 0, fmt.Errorf("set read deadline failed: %w", err)
	}

	resultCh := make(chan frameResult, 1)
	go func() {
		for {
			payload, channel, err := receiveFrame(conn, enc)
			if err != nil {
				resultCh <- frameResult{err: err}
				return
			}

			if channel == yuumi.ChannelData {
				if action, ok := payload["action"].(string); ok && action == "pong" {
					resultCh <- frameResult{payload: payload, channel: channel}
					return
				}
			}
		}
	}()

	select {
	case result := <-resultCh:
		if result.err != nil {
			if ne, ok := result.err.(net.Error); ok && ne.Timeout() {
				return nil, 0, fmt.Errorf("timeout esplicito %s superato in attesa di pong", timeout)
			}
			return nil, 0, result.err
		}
		return result.payload, result.channel, nil
	case <-time.After(timeout):
		return nil, 0, fmt.Errorf("timeout esplicito %s superato in attesa di pong", timeout)
	}
}

func receiveFrame(conn net.Conn, enc yuumi.Encoding) (map[string]interface{}, yuumi.Channel, error) {
	header := make([]byte, 6)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, 0, fmt.Errorf("read frame header failed: %w", err)
	}

	length := binary.BigEndian.Uint32(header[0:4])
	channel := yuumi.Channel(header[4])

	body := make([]byte, length)
	if _, err := io.ReadFull(conn, body); err != nil {
		return nil, 0, fmt.Errorf("read frame body failed: %w", err)
	}

	payload, err := unmarshalPayload(body, enc)
	if err != nil {
		return nil, 0, fmt.Errorf("decode payload failed: %w", err)
	}
	return payload, channel, nil
}

func marshalPayload(payload map[string]interface{}, enc yuumi.Encoding) ([]byte, error) {
	if enc == yuumi.EncodingMsgPack {
		return msgpack.Marshal(payload)
	}
	return json.Marshal(payload)
}

func unmarshalPayload(body []byte, enc yuumi.Encoding) (map[string]interface{}, error) {
	var payload map[string]interface{}
	if enc == yuumi.EncodingMsgPack {
		err := msgpack.Unmarshal(body, &payload)
		return payload, err
	}
	err := json.Unmarshal(body, &payload)
	return payload, err
}

func encodingName(enc yuumi.Encoding) string {
	if enc == yuumi.EncodingMsgPack {
		return "msgpack"
	}
	return "json"
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}
