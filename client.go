package yuumi

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

type MessageHandler func(data map[string]interface{}, ch Channel)
type HeartbeatHandler func(ts int64)

type Client struct {
	conn             net.Conn
	mu               sync.Mutex
	handler          MessageHandler
	heartbeatHandler HeartbeatHandler
	running          bool
	encoding         Encoding
}

func Connect(pipeName string, policies ...ReconnectPolicy) (*Client, error) {
	if policy, ok := selectReconnectPolicy(policies); ok && policy.MaxAttempts > 0 {
		return connectWithPolicy(pipeName, policy)
	}
	return connectOnce(pipeName)
}

func connectOnce(pipeName string) (*Client, error) {
	conn, err := dialTransport(pipeName)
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

func (c *Client) OnHeartbeat(fn func(ts int64)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.heartbeatHandler = fn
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
		messageHandler := c.handler
		heartbeatHandler := c.heartbeatHandler
		c.mu.Unlock()

		if ch == ChannelControl {
			if ts, ok := heartbeatTimestamp(data); ok {
				if heartbeatHandler != nil {
					heartbeatHandler(ts)
				}
				continue
			}
		}

		if messageHandler != nil {
			messageHandler(data, ch)
		}
	}
}

func heartbeatTimestamp(payload map[string]interface{}) (int64, bool) {
	if payload == nil {
		return 0, false
	}

	msgType, ok := payload["type"].(string)
	if !ok || msgType != "heartbeat" {
		return 0, false
	}

	rawTs, ok := payload["ts"]
	if !ok {
		return 0, false
	}

	switch v := rawTs.(type) {
	case int64:
		return v, true
	case int32:
		return int64(v), true
	case int:
		return int64(v), true
	case uint64:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint:
		return int64(v), true
	case float64:
		return int64(v), true
	default:
		return 0, false
	}
}

func (c *Client) performHandshake() error {
	buf := buildHandshakePacket(os.Getpid())

	c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.conn.Write(buf); err != nil {
		return NewError(ErrWriteFailed, fmt.Sprintf("Handshake: write failed: %v", err))
	}

	ack := make([]byte, 4)
	c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(c.conn, ack); err != nil {
		return NewError(ErrMagicMismatch, fmt.Sprintf("Handshake: ACK not received: %v", err))
	}

	selected := Encoding(ack[0])
	if selected != EncodingJSON && selected != EncodingMsgPack {
		return NewError(ErrProtocolViolation, fmt.Sprintf("Handshake: unknown encoding 0x%02x", selected))
	}
	c.encoding = selected

	c.conn.SetDeadline(time.Time{})
	return nil
}

func (c *Client) Send(data interface{}, ch Channel) error {
	c.mu.Lock()
	enc := c.encoding
	c.mu.Unlock()

	payload, err := encodePayload(data, enc)
	if err != nil {
		return NewError(ErrInternal, fmt.Sprintf("Serialization failure: %v", err))
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	header := make([]byte, 6)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(payload)))
	header[4] = byte(ch)
	header[5] = 0

	if _, err := c.conn.Write(append(header, payload...)); err != nil {
		return NewError(ErrWriteFailed, fmt.Sprintf("Write failure: %v", err))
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

	if length > maxMessageSize {
		return nil, 0, NewError(ErrProtocolViolation, "message too large")
	}

	body := make([]byte, length)
	if _, err := io.ReadFull(c.conn, body); err != nil {
		return nil, 0, err
	}

	c.mu.Lock()
	enc := c.encoding
	c.mu.Unlock()

	data, err := decodePayload(body, enc)
	if err != nil {
		return nil, 0, err
	}

	return data, ch, nil
}

func NewClientFromConn(conn net.Conn, enc Encoding) *Client {
	return &Client{conn: conn, running: true, encoding: enc}
}

// Listen starts the background receive loop in a goroutine.
// Must be called at most once per Client.
func (c *Client) Listen() {
	go c.readLoop()
}

// Receive performs a single synchronous frame read from the connection.
// The caller is responsible for concurrency safety when mixing Receive with Listen.
func (c *Client) Receive() (map[string]interface{}, Channel, error) {
	return c.receive()
}

/*
 * Client: Main IPC component for the Go side.
 * - Connect: Establishes a connection to the C++ server with handshake validation and encoding negotiation.
 * - NewClientFromConn: Wraps an existing net.Conn into a Client without dialing or handshake; useful for testing.
 * - Listen: Starts the background receive loop (goroutine); must be called at most once per Client.
 * - Receive: Performs one synchronous frame read; intended for callers that drive reads explicitly.
 * - OnMessage: Registers a callback to handle incoming data packets.
 * - Close: Safely shuts down the connection and receiver loop.
 * - performHandshake: Verifies protocol integrity, PID, and negotiates payload encoding (JSON or MsgPack).
 * - readLoop: Internal goroutine for background data acquisition and dispatching.
 * - Send/receive: Core methods for framing and (de)serializing payloads using negotiated encoding.
 */
