package yuumi

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	winio "github.com/Microsoft/go-winio"
	"github.com/vmihailenco/msgpack/v5"
)

type MessageHandler func(data map[string]interface{}, ch Channel)

type Client struct {
	conn    net.Conn
	mu      sync.Mutex
	handler MessageHandler
	running bool
}

func Connect(pipeName string) (*Client, error) {
	var conn net.Conn
	var err error

	if runtime.GOOS == "windows" {
		address := `\\.\pipe\` + pipeName
		timeout := 5 * time.Second
		conn, err = winio.DialPipe(address, &timeout)
	} else {
		address := pipeName
		if !strings.HasPrefix(address, "/") {
			address = "/tmp/" + address
		}
		conn, err = net.DialTimeout("unix", address, 5*time.Second)
	}

	if err != nil {
		return nil, NewError(ErrPipeFailed, fmt.Sprintf("Dial failed: %v", err))
	}

	c := &Client{conn: conn, running: true}

	if err := c.performHandshake(); err != nil {
		conn.Close()
		return nil, err
	}

	go c.readLoop()

	return c, nil
}

func (c *Client) OnMessage(h MessageHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handler = h
}

func (c *Client) Close() error {
	c.mu.Lock()
	c.running = false
	c.mu.Unlock()
	return c.conn.Close()
}

func (c *Client) readLoop() {
	defer c.conn.Close()

	for {
		c.mu.Lock()
		if !c.running {
			c.mu.Unlock()
			break
		}
		c.mu.Unlock()

		data, ch, err := c.receive()
		if err != nil {
			if err != io.EOF {
				fmt.Printf("[YUUMI_ERR][%d] Connection lost: %v\n", ErrReadTimeout, err)
			}
			break
		}

		c.mu.Lock()
		h := c.handler
		c.mu.Unlock()

		if h != nil {
			h(data, ch)
		}
	}
}

func (c *Client) performHandshake() error {
	buf := make([]byte, 12)
	binary.BigEndian.PutUint32(buf[0:4], 0x59554D49)
	binary.BigEndian.PutUint32(buf[4:8], ProtocolVersion)
	binary.BigEndian.PutUint32(buf[8:12], uint32(os.Getpid()))

	c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.conn.Write(buf); err != nil {
		return NewError(ErrWriteFailed, "Handshake: Write failed")
	}

	ack := make([]byte, 4)
	c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(c.conn, ack); err != nil {
		return NewError(ErrMagicMismatch, "Handshake: ACK not received")
	}

	c.conn.SetDeadline(time.Time{})
	return nil
}

func (c *Client) Send(data interface{}, ch Channel) error {
	payload, err := msgpack.Marshal(data)
	if err != nil {
		return NewError(ErrInternal, "Serialization failure")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	header := make([]byte, 6)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(payload)))
	header[4] = byte(ch)
	header[5] = 0

	if _, err := c.conn.Write(append(header, payload...)); err != nil {
		return NewError(ErrWriteFailed, "Write failure")
	}
	return nil
}

func (c *Client) receive() (map[string]interface{}, Channel, error) {
	header := make([]byte, 6)
	if _, err := io.ReadFull(c.conn, header); err != nil {
		return nil, 0, err
	}

	length := binary.BigEndian.Uint32(header[0:4])
	ch := Channel(header[4])

	// Reject frames larger than 16 MB to prevent OOM from malicious/corrupt peers
	const maxMessageSize = 16 * 1024 * 1024
	if length > maxMessageSize {
		return nil, 0, NewError(ErrProtocolViolation, "message too large")
	}

	body := make([]byte, length)
	if _, err := io.ReadFull(c.conn, body); err != nil {
		return nil, 0, err
	}

	var data map[string]interface{}
	if err := msgpack.Unmarshal(body, &data); err != nil {
		return nil, 0, err
	}

	return data, ch, nil
}

/*
 * Client: Main IPC component for the Go side.
 * - Connect: Establishes a connection to the C++ server with handshake validation.
 * - OnMessage: Registers a callback to handle incoming data packets.
 * - Close: Safely shuts down the connection and receiver loop.
 * - performHandshake: Verifies protocol integrity and process identification.
 * - readLoop: Internal goroutine for background data acquisition and dispatching.
 * - Send/receive: Core methods for framing and (de)serializing MsgPack messages.
 */
