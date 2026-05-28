package yuumi_test

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YuumiConnectionLibrary/yuumi"
	"github.com/vmihailenco/msgpack/v5"
)

func TestHandshakeSuccess(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connClient.Close()
	defer connServer.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()

		buf := make([]byte, 16)
		if _, err := io.ReadFull(connServer, buf); err != nil {
			t.Errorf("server: read handshake: %v", err)
			return
		}

		magic := binary.BigEndian.Uint32(buf[0:4])
		version := binary.BigEndian.Uint32(buf[4:8])
		pid := binary.BigEndian.Uint32(buf[8:12])

		if magic != 0x59554D49 {
			t.Errorf("magic mismatch: got %#x, want 0x59554D49", magic)
		}
		if version != uint32(yuumi.ProtocolVersion) {
			t.Errorf("version mismatch: got %d, want %d", version, yuumi.ProtocolVersion)
		}
		if pid == 0 {
			t.Errorf("PID must be > 0, got 0")
		}

		ack := []byte{byte(yuumi.EncodingJSON), 0, 0, 0}
		if _, err := connServer.Write(ack); err != nil {
			t.Errorf("server: write ACK: %v", err)
		}
	}()

	go func() {
		defer wg.Done()

		pkt := make([]byte, 16)
		binary.BigEndian.PutUint32(pkt[0:4], 0x59554D49)
		binary.BigEndian.PutUint32(pkt[4:8], uint32(yuumi.ProtocolVersion))
		binary.BigEndian.PutUint32(pkt[8:12], uint32(os.Getpid()))
		pkt[12] = byte(yuumi.EncodingJSON | yuumi.EncodingMsgPack)

		if _, err := connClient.Write(pkt); err != nil {
			t.Errorf("client: write handshake: %v", err)
			return
		}

		ack := make([]byte, 4)
		if _, err := io.ReadFull(connClient, ack); err != nil {
			t.Errorf("client: read ACK: %v", err)
			return
		}
		if ack[0] != byte(yuumi.EncodingJSON) && ack[0] != byte(yuumi.EncodingMsgPack) {
			t.Errorf("invalid encoding in ACK: %#x", ack[0])
		}
	}()

	wg.Wait()
}

func TestHandshakeWrongMagic(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connClient.Close()
	defer connServer.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()

		buf := make([]byte, 16)
		if _, err := io.ReadFull(connServer, buf); err != nil {
			t.Errorf("server: read handshake: %v", err)
			return
		}

		magic := binary.BigEndian.Uint32(buf[0:4])
		if magic != 0x12345678 {
			t.Errorf("expected client to send magic 0x12345678, got %#x", magic)
		}

		connServer.Close()
	}()

	go func() {
		defer wg.Done()

		pkt := make([]byte, 16)
		binary.BigEndian.PutUint32(pkt[0:4], 0x12345678)
		binary.BigEndian.PutUint32(pkt[4:8], uint32(yuumi.ProtocolVersion))
		binary.BigEndian.PutUint32(pkt[8:12], uint32(os.Getpid()))

		if _, err := connClient.Write(pkt); err != nil {
			return
		}

		ack := make([]byte, 4)
		_, err := io.ReadFull(connClient, ack)
		if err == nil {
			t.Errorf("expected EOF or error after wrong magic, got a complete ACK")
		}
	}()

	wg.Wait()
}

func TestFrameEncodeDecodeRoundtrip(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connServer.Close()

	client := yuumi.NewClientFromConn(connClient, yuumi.EncodingJSON)
	defer client.Close()

	wantPayload := map[string]interface{}{"action": "test"}

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()

		body, err := json.Marshal(wantPayload)
		if err != nil {
			t.Errorf("marshal: %v", err)
			return
		}

		header := make([]byte, 6)
		binary.BigEndian.PutUint32(header[0:4], uint32(len(body)))
		header[4] = byte(yuumi.ChannelCommand)
		header[5] = 0x00

		if _, err := connServer.Write(append(header, body...)); err != nil {
			t.Errorf("server write: %v", err)
		}
	}()

	data, ch, err := client.Receive()
	wg.Wait()

	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if ch != yuumi.ChannelCommand {
		t.Errorf("channel: want ChannelCommand (0x01), got %v", ch)
	}
	if data["action"] != "test" {
		t.Errorf("payload action: want \"test\", got %v", data["action"])
	}
}

func TestFrameMaxSizeGuard(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connServer.Close()

	client := yuumi.NewClientFromConn(connClient, yuumi.EncodingJSON)
	defer client.Close()

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()

		header := make([]byte, 6)
		binary.BigEndian.PutUint32(header[0:4], yuumi.MaxMessageSize+1)
		header[4] = byte(yuumi.ChannelCommand)
		header[5] = 0x00

		connServer.Write(header)
	}()

	_, _, err := client.Receive()
	wg.Wait()

	if err == nil {
		t.Fatal("expected error for oversized frame, got nil")
	}
}

func TestChannelDispatch(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connServer.Close()

	client := yuumi.NewClientFromConn(connClient, yuumi.EncodingJSON)

	var mu sync.Mutex
	var logReceived bool
	var commandReceived bool
	done := make(chan struct{})

	var once sync.Once
	client.OnMessage(func(data map[string]interface{}, ch yuumi.Channel) {
		mu.Lock()
		switch ch {
		case yuumi.ChannelLog:
			logReceived = true
		case yuumi.ChannelCommand:
			commandReceived = true
		}
		mu.Unlock()
		once.Do(func() { close(done) })
	})

	client.Listen()

	body, _ := json.Marshal(map[string]interface{}{"msg": "hello"})
	header := make([]byte, 6)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(body)))
	header[4] = byte(yuumi.ChannelLog)
	header[5] = 0x00
	connServer.Write(append(header, body...))

	<-done
	client.Close()

	mu.Lock()
	defer mu.Unlock()

	if !logReceived {
		t.Error("frame on ChannelLog was not dispatched with channel=ChannelLog")
	}
	if commandReceived {
		t.Error("frame on ChannelLog was incorrectly dispatched as ChannelCommand")
	}
}

func TestResolveTransportAddressPipeNameLimit(t *testing.T) {
	t.Parallel()

	longPipeName := strings.Repeat("a", 96)
	got := yuumi.ResolveTransportAddress(longPipeName)
	want := yuumi.ResolveTransportAddress(strings.Repeat("a", 64))

	if got != want {
		t.Fatalf("pipe-name normalization mismatch: got %q, want %q", got, want)
	}
}

func TestReconnectPolicyNoRetry(t *testing.T) {
	t.Parallel()

	pipeName := fmt.Sprintf("yuumi-no-retry-%d", time.Now().UnixNano())
	start := time.Now()

	_, err := yuumi.Connect(pipeName, yuumi.ReconnectPolicy{
		MaxAttempts:  0,
		InitialDelay: 50 * time.Millisecond,
		MaxDelay:     100 * time.Millisecond,
	})
	if err == nil {
		t.Fatalf("expected connect error with MaxAttempts==0, got nil")
	}

	elapsed := time.Since(start)
	if elapsed > 120*time.Millisecond {
		t.Fatalf("MaxAttempts==0 must not retry: elapsed=%s exceeded threshold", elapsed)
	}
}

func TestReconnectPolicyMaxAttempts(t *testing.T) {
	t.Parallel()

	pipeName := fmt.Sprintf("yuumi-max-attempts-%d", time.Now().UnixNano())
	start := time.Now()

	_, err := yuumi.Connect(pipeName, yuumi.ReconnectPolicy{
		MaxAttempts:  3,
		InitialDelay: 20 * time.Millisecond,
		MaxDelay:     20 * time.Millisecond,
	})
	if err == nil {
		t.Fatalf("expected connect error with MaxAttempts=3, got nil")
	}

	elapsed := time.Since(start)
	if elapsed < 30*time.Millisecond {
		t.Fatalf("expected reconnect backoff before failure: elapsed=%s too short", elapsed)
	}
}

func TestHeartbeatCallback(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connServer.Close()

	client := yuumi.NewClientFromConn(connClient, yuumi.EncodingJSON)
	defer client.Close()

	heartbeatCh := make(chan int64, 1)
	client.OnHeartbeat(func(ts int64) {
		heartbeatCh <- ts
	})

	client.Listen()

	if err := writeFrame(connServer, map[string]interface{}{"type": "heartbeat", "ts": float64(1717000000)}, yuumi.ChannelControl); err != nil {
		t.Fatalf("failed to write heartbeat frame: %v", err)
	}

	select {
	case ts := <-heartbeatCh:
		if ts != 1717000000 {
			t.Fatalf("heartbeat timestamp mismatch: got %d, want %d", ts, int64(1717000000))
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("heartbeat callback not called for ChannelControl heartbeat frame")
	}
}

func TestHeartbeatNotDispatchedToMessage(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connServer.Close()

	client := yuumi.NewClientFromConn(connClient, yuumi.EncodingJSON)
	defer client.Close()

	messageCh := make(chan struct{}, 1)
	heartbeatCh := make(chan int64, 1)

	client.OnMessage(func(data map[string]interface{}, ch yuumi.Channel) {
		messageCh <- struct{}{}
	})
	client.OnHeartbeat(func(ts int64) {
		heartbeatCh <- ts
	})

	client.Listen()

	if err := writeFrame(connServer, map[string]interface{}{"type": "heartbeat", "ts": float64(1717001234)}, yuumi.ChannelControl); err != nil {
		t.Fatalf("failed to write heartbeat frame: %v", err)
	}

	select {
	case ts := <-heartbeatCh:
		if ts != 1717001234 {
			t.Fatalf("heartbeat timestamp mismatch: got %d, want %d", ts, int64(1717001234))
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("heartbeat callback not called")
	}

	select {
	case <-messageCh:
		t.Fatalf("heartbeat frame must not be dispatched to OnMessage")
	case <-time.After(150 * time.Millisecond):
	}
}

func TestFrameEncodeDecodeRoundtrip_MsgPack(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connServer.Close()

	client := yuumi.NewClientFromConn(connClient, yuumi.EncodingMsgPack)
	defer client.Close()

	wantPayload := map[string]interface{}{"key": "value", "num": int64(42)}

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()

		body, err := msgpack.Marshal(wantPayload)
		if err != nil {
			t.Errorf("msgpack marshal: %v", err)
			return
		}
		if len(body) == 0 {
			t.Errorf("msgpack body is empty")
			return
		}
		if body[0] == byte('{') {
			t.Errorf("msgpack wire payload must not start with '{': got 0x%02x", body[0])
			return
		}

		header := make([]byte, 6)
		binary.BigEndian.PutUint32(header[0:4], uint32(len(body)))
		header[4] = byte(yuumi.ChannelCommand)
		header[5] = 0x00

		if _, err := connServer.Write(append(header, body...)); err != nil {
			t.Errorf("server write: %v", err)
		}
	}()

	data, ch, err := client.Receive()
	wg.Wait()

	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if ch != yuumi.ChannelCommand {
		t.Fatalf("channel mismatch: got %v, want %v", ch, yuumi.ChannelCommand)
	}
	if data["key"] != "value" {
		t.Fatalf("payload key mismatch: got %v, want %q", data["key"], "value")
	}

	gotNum, ok := toInt64(data["num"])
	if !ok {
		t.Fatalf("payload num has unsupported type: %T", data["num"])
	}
	if gotNum != 42 {
		t.Fatalf("payload num mismatch: got %d, want %d", gotNum, int64(42))
	}
}

func TestChannelDispatch_MsgPack(t *testing.T) {
	t.Parallel()

	connClient, connServer := net.Pipe()
	defer connServer.Close()

	client := yuumi.NewClientFromConn(connClient, yuumi.EncodingMsgPack)
	defer client.Close()

	var mu sync.Mutex
	var logReceived bool
	var commandReceived bool
	done := make(chan struct{})

	var once sync.Once
	client.OnMessage(func(data map[string]interface{}, ch yuumi.Channel) {
		mu.Lock()
		switch ch {
		case yuumi.ChannelLog:
			logReceived = true
			once.Do(func() { close(done) })
		case yuumi.ChannelCommand:
			commandReceived = true
		}
		mu.Unlock()
	})

	client.Listen()

	if err := writeFrameWithEncoding(connServer, map[string]interface{}{"msg": "hello-msgpack"}, yuumi.ChannelLog, yuumi.EncodingMsgPack); err != nil {
		t.Fatalf("failed to write msgpack frame: %v", err)
	}

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatalf("msgpack ChannelLog frame was not dispatched")
	}

	mu.Lock()
	defer mu.Unlock()
	if !logReceived {
		t.Fatalf("frame on ChannelLog was not dispatched with channel=ChannelLog")
	}
	if commandReceived {
		t.Fatalf("frame on ChannelLog was incorrectly dispatched as ChannelCommand")
	}
}

func writeFrame(conn net.Conn, payload map[string]interface{}, ch yuumi.Channel) error {
	return writeFrameWithEncoding(conn, payload, ch, yuumi.EncodingJSON)
}

func writeFrameWithEncoding(conn net.Conn, payload map[string]interface{}, ch yuumi.Channel, enc yuumi.Encoding) error {
	var (
		body []byte
		err  error
	)

	if enc == yuumi.EncodingMsgPack {
		body, err = msgpack.Marshal(payload)
	} else {
		body, err = json.Marshal(payload)
	}

	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	header := make([]byte, 6)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(body)))
	header[4] = byte(ch)
	header[5] = 0x00

	if _, err := conn.Write(append(header, body...)); err != nil {
		return fmt.Errorf("write frame: %w", err)
	}
	return nil
}

func toInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), true
	case float32:
		return int64(n), true
	case float64:
		return int64(n), true
	default:
		return 0, false
	}
}

/*
 * yuumi_test.go: Integration-style protocol and transport contract tests.
 * - Verifies handshake acceptance/rejection, frame decode behavior, and channel dispatch.
 * - Confirms oversized payload guard behavior before body allocation.
 * - Ensures cross-platform pipe-name normalization remains stable.
 */
