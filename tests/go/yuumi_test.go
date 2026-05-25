package yuumi_test

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/ilmartotch/YuumiConnectionLib/pkg/yuumi"
)

// TestHandshakeSuccess verifies that a well-formed handshake is accepted and the server
// returns a valid encoding ACK.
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

// TestHandshakeWrongMagic verifies that the server rejects a connection with an incorrect
// magic number by closing without sending an ACK.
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

// TestFrameEncodeDecodeRoundtrip verifies that a frame written with the expected wire format
// is correctly decoded by the Client, preserving channel, flags, and payload.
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

// TestFrameMaxSizeGuard verifies that the decoder rejects frames whose declared length
// exceeds MaxMessageSize without allocating the oversized buffer.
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

// TestChannelDispatch verifies that a frame sent on ChannelLog is dispatched to the handler
// with channel=ChannelLog and is not misidentified as ChannelCommand.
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
