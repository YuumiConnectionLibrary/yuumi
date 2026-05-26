package yuumi

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

const defaultLogFileName = "server.log"
const defaultPipeFlag = "--yuumi-pipe"

// Runner manages the lifecycle of the C++ server binary.
type Runner struct {
	// BinaryPath is the absolute path to the server binary.
	BinaryPath string

	// PipeName is the socket name passed to the server via PipeFlag.
	PipeName string

	// LogPath is where the server's stdout/stderr is written.
	// If empty, defaults to <binary-dir>/server.log.
	LogPath string

	// PipeFlag is the CLI flag used to pass the pipe name to the server.
	// If empty, defaults to --yuumi-pipe.
	PipeFlag string

	// ExtraArgs are additional CLI arguments forwarded to the server binary.
	ExtraArgs []string

	// OnCrash is called if the server process exits with an error.
	OnCrash func(error)

	cmd *exec.Cmd
}

// Start launches the server binary and monitors it in the background.
func (r *Runner) Start(ctx context.Context) error {
	pipeFlag := r.PipeFlag
	if pipeFlag == "" {
		pipeFlag = defaultPipeFlag
	}

	logPath := r.LogPath
	if logPath == "" {
		logPath = filepath.Join(filepath.Dir(r.BinaryPath), defaultLogFileName)
	}

	args := append([]string{pipeFlag, r.PipeName}, r.ExtraArgs...)
	r.cmd = exec.CommandContext(ctx, r.BinaryPath, args...)

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open log file %q: %w", logPath, err)
	}
	r.cmd.Stdout = logFile
	r.cmd.Stderr = logFile

	if err := r.cmd.Start(); err != nil {
		_ = logFile.Close()
		return err
	}

	go func() {
		err := r.cmd.Wait()
		_ = logFile.Close()
		if err != nil && r.OnCrash != nil {
			r.OnCrash(err)
		}
	}()

	return nil
}

// Stop sends an interrupt signal to the server process.
func (r *Runner) Stop() error {
	if r.cmd != nil && r.cmd.Process != nil {
		if err := r.cmd.Process.Signal(os.Interrupt); err != nil {
			return r.cmd.Process.Kill()
		}
		return nil
	}
	return nil
}

// GetPID returns the PID of the running server process, or 0 if not started.
func (r *Runner) GetPID() int {
	if r.cmd != nil && r.cmd.Process != nil {
		return r.cmd.Process.Pid
	}
	return 0
}
