package yuumi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type requestResult struct {
	data    any
	channel Channel
	err     error
}

type pendingRequest struct {
	epoch  uint64
	result chan requestResult
}

type Client struct {
	name    string
	token   Token
	address string
	options ConnectOptions

	stateMu      sync.RWMutex
	conn         net.Conn
	encoding     Encoding
	capabilities Capabilities
	sessionID    string
	epoch        uint64
	connected    bool
	closed       bool

	writeMu sync.Mutex

	callbackMu  sync.RWMutex
	onError     func(error)
	onReconnect func(string, uint64)
	onHeartbeat func(int64)

	pendingMu       sync.Mutex
	pending         map[uint32]pendingRequest
	nextCorrelation uint32

	fragmentMu       sync.Mutex
	fragments        map[uint32]*fragmentState
	fragmentChannels map[Channel]uint32

	messages chan Message
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once

	lastReceivedNS atomic.Int64
}

func Connect(name string, token Token, options ...ConnectOptions) (*Client, error) {
	normalized, err := normalizeConnectOptions(options)
	if err != nil {
		return nil, err
	}
	address, err := resolveTransportAddress(name, token)
	if err != nil {
		return nil, err
	}
	session, err := establishSession(address)
	if err != nil {
		return nil, err
	}

	client := &Client{
		name:             name,
		token:            token,
		address:          address,
		options:          normalized,
		conn:             session.conn,
		encoding:         session.encoding,
		capabilities:     session.capabilities,
		sessionID:        session.sessionID,
		connected:        true,
		pending:          make(map[uint32]pendingRequest),
		fragments:        make(map[uint32]*fragmentState),
		fragmentChannels: make(map[Channel]uint32),
		messages:         make(chan Message, normalized.MessageBuffer),
		stopCh:           make(chan struct{}),
		doneCh:           make(chan struct{}),
	}
	client.lastReceivedNS.Store(time.Now().UnixNano())

	go client.dispatchLoop(session)
	if !normalized.Heartbeat.Disabled {
		go client.heartbeatLoop()
	}
	return client, nil
}

func (c *Client) Send(data any, channel Channel) error {
	return c.writeApplication(data, channel, nil, nil)
}

func (c *Client) Request(ctx context.Context, data any, channel Channel) (any, Channel, error) {
	if ctx == nil {
		return nil, 0, &ConfigurationError{Field: "Request context", Message: "must not be nil"}
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, requestContextError(err)
	}

	c.stateMu.RLock()
	capabilities := c.capabilities
	epoch := c.epoch
	connected := c.connected && !c.closed
	sessionID := c.sessionID
	c.stateMu.RUnlock()
	if !connected {
		return nil, 0, &SessionLostError{SessionID: sessionID}
	}
	if capabilities&CapabilityCorrelation == 0 {
		return nil, 0, &CorrelationUnavailableError{}
	}

	requestCtx := ctx
	cancel := func() {}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		requestCtx, cancel = context.WithTimeout(ctx, c.options.RequestTimeout)
	}
	defer cancel()

	correlationID, result, err := c.registerPending(epoch)
	if err != nil {
		return nil, 0, err
	}
	if err := c.writeApplication(data, channel, &correlationID, &epoch); err != nil {
		c.removePending(correlationID, epoch)
		return nil, 0, err
	}

	select {
	case response := <-result:
		return response.data, response.channel, response.err
	case <-requestCtx.Done():
		c.removePending(correlationID, epoch)
		return nil, 0, requestContextError(requestCtx.Err())
	}
}

func requestContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return &RequestTimeoutError{Cause: err}
	}
	return err
}

func (c *Client) Messages() <-chan Message {
	return c.messages
}

func (c *Client) OnError(fn func(error)) {
	c.callbackMu.Lock()
	c.onError = fn
	c.callbackMu.Unlock()
}

func (c *Client) OnReconnect(fn func(sessionID string, epoch uint64)) {
	c.callbackMu.Lock()
	c.onReconnect = fn
	c.callbackMu.Unlock()
}

func (c *Client) OnHeartbeat(fn func(ts int64)) {
	c.callbackMu.Lock()
	c.onHeartbeat = fn
	c.callbackMu.Unlock()
}

func (c *Client) SessionID() string {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.sessionID
}

func (c *Client) Epoch() uint64 {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.epoch
}

func (c *Client) NegotiatedCapabilities() Capabilities {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.capabilities
}

func (c *Client) Close() error {
	closeErr := c.initiateStop()
	<-c.doneCh
	return closeErr
}

func (c *Client) initiateStop() error {
	var closeErr error
	c.stopOnce.Do(func() {
		close(c.stopCh)
		c.writeMu.Lock()
		c.stateMu.Lock()
		c.closed = true
		c.connected = false
		conn := c.conn
		c.conn = nil
		c.capabilities = 0
		c.sessionID = ""
		c.stateMu.Unlock()
		if conn != nil {
			closeErr = conn.Close()
		}
		c.writeMu.Unlock()
	})
	return closeErr
}

func (c *Client) dispatchLoop(session *sessionConnection) {
	defer c.finish()

	for {
		err := c.consumeSession(session)
		if c.stopping() {
			return
		}
		if err != nil {
			c.reportError(err)
		}

		lostSessionID := c.detachSession(session.conn)
		c.clearFragments()
		c.failPending(&SessionLostError{SessionID: lostSessionID})

		replacement, err := c.reconnect()
		if err != nil {
			c.reportError(err)
			return
		}
		if replacement == nil {
			return
		}

		epoch := c.installReplacement(replacement)
		session = replacement
		c.reportReconnect(replacement.sessionID, epoch)
	}
}

func (c *Client) consumeSession(session *sessionConnection) error {
	for {
		message, complete, err := c.readMessage(session)
		if err != nil {
			var protocolError *Error
			if errors.As(err, &protocolError) && protocolError.Code == ErrFragmentTimeout {
				c.reportError(err)
				continue
			}
			if errors.As(err, &protocolError) && (protocolError.Code == ErrProtocolViolation || protocolError.Code == ErrPayloadTooLarge) {
				_ = c.sendProtocolError(protocolError)
			}
			return err
		}
		if !complete {
			continue
		}
		if message.channel == ChannelControl {
			if err := c.handleControl(message.data); err != nil {
				return err
			}
			continue
		}
		if message.correlated {
			c.resolvePending(message)
			continue
		}
		c.enqueueMessage(Message{Data: message.data, Channel: message.channel})
	}
}

func (c *Client) readMessage(session *sessionConnection) (wireMessage, bool, error) {
	if deadline, ok := c.nextFragmentDeadline(); ok {
		_ = session.conn.SetReadDeadline(deadline)
	} else {
		_ = session.conn.SetReadDeadline(time.Time{})
	}

	frame, err := readRawFrame(session.conn)
	if err != nil {
		var protocolError *Error
		if errors.As(err, &protocolError) {
			return wireMessage{}, false, protocolError
		}
		var netError net.Error
		if errors.As(err, &netError) && netError.Timeout() {
			if c.expireFragments(time.Now()) > 0 {
				return wireMessage{}, false, NewError(ErrFragmentTimeout, "fragment reassembly timed out")
			}
			return wireMessage{}, false, &Error{Code: ErrReadTimeout, Message: "frame read timed out", Cause: err}
		}
		if errors.Is(err, io.EOF) {
			return wireMessage{}, false, &Error{Code: ErrConnectionLost, Message: "connection closed", Cause: err}
		}
		return wireMessage{}, false, &Error{Code: ErrConnectionLost, Message: "read frame", Cause: err}
	}

	message, fragmentID, payload, err := decodeFramePayload(frame, session.encoding, session.capabilities)
	if err != nil {
		return wireMessage{}, false, err
	}
	c.lastReceivedNS.Store(time.Now().UnixNano())

	if frame.flags&flagFragment != 0 {
		assembled, complete, err := c.consumeFragment(fragmentID, message, payload, frame.flags&flagLastFragment != 0)
		if err != nil || !complete {
			return wireMessage{}, false, err
		}
		payload = assembled
	}

	encoding := session.encoding
	if message.channel == ChannelControl {
		encoding = EncodingJSON
	}
	message.data, err = decodePayload(payload, encoding)
	if err != nil {
		return wireMessage{}, false, &Error{Code: ErrProtocolViolation, Message: fmt.Sprintf("decode frame payload: %v", err), Cause: err}
	}
	return message, true, nil
}

func (c *Client) consumeFragment(fragmentID uint32, message wireMessage, data []byte, last bool) ([]byte, bool, error) {
	c.fragmentMu.Lock()
	defer c.fragmentMu.Unlock()

	state, exists := c.fragments[fragmentID]
	if !exists {
		if activeID, channelBusy := c.fragmentChannels[message.channel]; channelBusy && activeID != fragmentID {
			return nil, false, NewError(ErrProtocolViolation, "fragment sequences are interleaved on one channel")
		}
		if len(c.fragments) >= defaultFragmentLimit {
			return nil, false, NewError(ErrProtocolViolation, "too many active fragment sequences")
		}
		state = &fragmentState{
			channel:       message.channel,
			correlated:    message.correlated,
			correlationID: message.correlationID,
		}
		c.fragments[fragmentID] = state
		c.fragmentChannels[message.channel] = fragmentID
	}
	if state.channel != message.channel || state.correlated != message.correlated || state.correlationID != message.correlationID {
		c.removeFragmentLocked(fragmentID, state.channel)
		return nil, false, NewError(ErrProtocolViolation, "fragment prefix changed during reassembly")
	}
	if len(state.data) > int(maxMessageSize)-len(data) {
		c.removeFragmentLocked(fragmentID, state.channel)
		return nil, false, NewError(ErrPayloadTooLarge, "reassembled message exceeds 16 MiB")
	}
	state.data = append(state.data, data...)
	state.updatedAt = time.Now()
	if !last {
		return nil, false, nil
	}

	assembled := append([]byte(nil), state.data...)
	c.removeFragmentLocked(fragmentID, state.channel)
	return assembled, true, nil
}

func (c *Client) removeFragmentLocked(fragmentID uint32, channel Channel) {
	delete(c.fragments, fragmentID)
	if activeID, ok := c.fragmentChannels[channel]; ok && activeID == fragmentID {
		delete(c.fragmentChannels, channel)
	}
}

func (c *Client) nextFragmentDeadline() (time.Time, bool) {
	c.fragmentMu.Lock()
	defer c.fragmentMu.Unlock()

	var earliest time.Time
	for _, state := range c.fragments {
		deadline := state.updatedAt.Add(defaultFragmentTimeout)
		if earliest.IsZero() || deadline.Before(earliest) {
			earliest = deadline
		}
	}
	return earliest, !earliest.IsZero()
}

func (c *Client) expireFragments(now time.Time) int {
	c.fragmentMu.Lock()
	defer c.fragmentMu.Unlock()

	expired := 0
	for fragmentID, state := range c.fragments {
		if !now.Before(state.updatedAt.Add(defaultFragmentTimeout)) {
			c.removeFragmentLocked(fragmentID, state.channel)
			expired++
		}
	}
	return expired
}

func (c *Client) clearFragments() {
	c.fragmentMu.Lock()
	c.fragments = make(map[uint32]*fragmentState)
	c.fragmentChannels = make(map[Channel]uint32)
	c.fragmentMu.Unlock()
}

func (c *Client) handleControl(data any) error {
	control, ok := data.(map[string]any)
	if !ok {
		return NewError(ErrProtocolViolation, "Control payload must be a JSON object")
	}
	controlType, ok := control["type"].(string)
	if !ok {
		return NewError(ErrProtocolViolation, "Control payload must contain a string type")
	}

	switch controlType {
	case "heartbeat":
		timestamp, ok := integerValue(control["ts"])
		if !ok {
			return NewError(ErrProtocolViolation, "heartbeat ts must be an integer")
		}
		c.reportHeartbeat(timestamp)
	case "ping":
		payload := map[string]any{"type": "pong"}
		if sequence, exists := control["seq"]; exists {
			payload["seq"] = sequence
		}
		return c.sendControl(payload)
	case "pong":
		return nil
	case "error":
		codeValue, validCode := integerValue(control["code"])
		message, _ := control["message"].(string)
		if !validCode || codeValue < 0 || codeValue > int64(^uint32(0)) || message == "" {
			return NewError(ErrProtocolViolation, "Control error requires a uint32 code and non-empty message")
		}
		c.closeCurrentConnection()
		return NewError(StatusCode(codeValue), message)
	case "session":
		return NewError(ErrProtocolViolation, "session assignment is valid only immediately after ACK")
	}
	return nil
}

func integerValue(value any) (int64, bool) {
	switch number := value.(type) {
	case int:
		return int64(number), true
	case int8:
		return int64(number), true
	case int16:
		return int64(number), true
	case int32:
		return int64(number), true
	case int64:
		return number, true
	case uint:
		return int64(number), true
	case uint8:
		return int64(number), true
	case uint16:
		return int64(number), true
	case uint32:
		return int64(number), true
	case uint64:
		if number > uint64(^uint64(0)>>1) {
			return 0, false
		}
		return int64(number), true
	case float64:
		converted := int64(number)
		return converted, float64(converted) == number
	default:
		return 0, false
	}
}

func (c *Client) writeApplication(data any, channel Channel, correlationID *uint32, expectedEpoch *uint64) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.stateMu.RLock()
	conn := c.conn
	encoding := c.encoding
	epoch := c.epoch
	connected := c.connected && !c.closed
	sessionID := c.sessionID
	c.stateMu.RUnlock()
	if !connected || conn == nil || expectedEpoch != nil && *expectedEpoch != epoch {
		return &SessionLostError{SessionID: sessionID}
	}

	payload, flags, err := encodeFramePayload(data, channel, encoding, correlationID)
	if err != nil {
		return err
	}
	if err := writeRawFrame(conn, payload, channel, flags); err != nil {
		_ = conn.Close()
		return &Error{Code: ErrWriteFailed, Message: "write application frame", Cause: err}
	}
	return nil
}

func (c *Client) sendControl(data any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.stateMu.RLock()
	conn := c.conn
	connected := c.connected && !c.closed
	c.stateMu.RUnlock()
	if !connected || conn == nil {
		return &SessionLostError{}
	}
	payload, err := encodePayload(data, EncodingJSON)
	if err != nil {
		return err
	}
	if err := writeRawFrame(conn, payload, ChannelControl, 0); err != nil {
		_ = conn.Close()
		return &Error{Code: ErrWriteFailed, Message: "write Control frame", Cause: err}
	}
	return nil
}

func (c *Client) sendProtocolError(protocolError *Error) error {
	return c.sendControl(map[string]any{
		"type":    "error",
		"code":    protocolError.Code,
		"message": protocolError.Message,
	})
}

func (c *Client) registerPending(epoch uint64) (uint32, <-chan requestResult, error) {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()

	start := c.nextCorrelation
	for {
		correlationID := c.nextCorrelation
		c.nextCorrelation++
		if _, exists := c.pending[correlationID]; !exists {
			result := make(chan requestResult, 1)
			c.pending[correlationID] = pendingRequest{epoch: epoch, result: result}
			return correlationID, result, nil
		}
		if c.nextCorrelation == start {
			return 0, nil, NewError(ErrInternal, "all correlation identifiers are in use")
		}
	}
}

func (c *Client) removePending(correlationID uint32, epoch uint64) {
	c.pendingMu.Lock()
	if pending, exists := c.pending[correlationID]; exists && pending.epoch == epoch {
		delete(c.pending, correlationID)
	}
	c.pendingMu.Unlock()
}

func (c *Client) resolvePending(message wireMessage) {
	c.pendingMu.Lock()
	pending, exists := c.pending[message.correlationID]
	if exists {
		delete(c.pending, message.correlationID)
	}
	c.pendingMu.Unlock()
	if exists {
		pending.result <- requestResult{data: message.data, channel: message.channel}
	}
}

func (c *Client) failPending(err error) {
	c.pendingMu.Lock()
	pending := c.pending
	c.pending = make(map[uint32]pendingRequest)
	c.pendingMu.Unlock()
	for _, request := range pending {
		request.result <- requestResult{err: err}
	}
}

func (c *Client) enqueueMessage(message Message) {
	select {
	case c.messages <- message:
	default:
		c.reportError(&MessageDroppedError{Channel: message.Channel})
	}
}

func (c *Client) detachSession(expected net.Conn) string {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	if c.conn != expected {
		return ""
	}
	sessionID := c.sessionID
	c.connected = false
	c.conn = nil
	c.encoding = 0
	c.capabilities = 0
	c.sessionID = ""
	_ = expected.Close()
	return sessionID
}

func (c *Client) closeCurrentConnection() {
	c.stateMu.Lock()
	conn := c.conn
	c.connected = false
	c.stateMu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *Client) reconnect() (*sessionConnection, error) {
	policy := c.options.Reconnect
	if policy.MaxAttempts == 0 {
		return nil, nil
	}

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	var lastErr error
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		delay := backoffDelay(attempt, policy, rng)
		timer := time.NewTimer(delay)
		select {
		case <-c.stopCh:
			timer.Stop()
			return nil, nil
		case <-timer.C:
		}

		session, err := establishSession(c.address)
		if err == nil {
			return session, nil
		}
		lastErr = err
		c.reportError(err)
	}
	return nil, &Error{Code: ErrConnectionLost, Message: "reconnection attempts exhausted", Cause: lastErr}
}

func (c *Client) installReplacement(session *sessionConnection) uint64 {
	c.writeMu.Lock()
	c.stateMu.Lock()
	c.conn = session.conn
	c.encoding = session.encoding
	c.capabilities = session.capabilities
	c.sessionID = session.sessionID
	c.epoch++
	c.connected = true
	epoch := c.epoch
	c.stateMu.Unlock()
	c.writeMu.Unlock()
	c.lastReceivedNS.Store(time.Now().UnixNano())
	c.clearFragments()
	return epoch
}

func (c *Client) heartbeatLoop() {
	ticker := time.NewTicker(c.options.Heartbeat.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.stateMu.RLock()
			conn := c.conn
			connected := c.connected && !c.closed
			c.stateMu.RUnlock()
			if !connected || conn == nil {
				continue
			}

			lastReceived := time.Unix(0, c.lastReceivedNS.Load())
			limit := c.options.Heartbeat.Interval * time.Duration(c.options.Heartbeat.MissThreshold)
			if time.Since(lastReceived) >= limit {
				c.reportError(NewError(ErrReadTimeout, "heartbeat miss threshold exceeded"))
				_ = conn.Close()
				continue
			}
			if err := c.sendControl(map[string]any{"type": "heartbeat", "ts": time.Now().UnixMilli()}); err != nil {
				c.reportError(err)
			}
		}
	}
}

func (c *Client) reportError(err error) {
	if err == nil {
		return
	}
	c.callbackMu.RLock()
	callback := c.onError
	c.callbackMu.RUnlock()
	if callback != nil {
		go callback(err)
	}
}

func (c *Client) reportReconnect(sessionID string, epoch uint64) {
	c.callbackMu.RLock()
	callback := c.onReconnect
	c.callbackMu.RUnlock()
	if callback != nil {
		go callback(sessionID, epoch)
	}
}

func (c *Client) reportHeartbeat(timestamp int64) {
	c.callbackMu.RLock()
	callback := c.onHeartbeat
	c.callbackMu.RUnlock()
	if callback != nil {
		go callback(timestamp)
	}
}

func (c *Client) stopping() bool {
	select {
	case <-c.stopCh:
		return true
	default:
		return false
	}
}

func (c *Client) finish() {
	c.initiateStop()
	c.failPending(&SessionLostError{})
	close(c.messages)
	close(c.doneCh)
}

/*
 * client.go: Concurrent Go shell client and its three non-overlapping inbound paths.
 * - Routes correlated responses only to Request, unsolicited traffic only to Messages, and Control to callbacks.
 * - Keeps Send fire-and-forget, fails pending work on session loss, and never retries application requests.
 * - Reconnects as a new session, resets negotiated and fragment state, increments epoch, and reports the event.
 * - Drops buffered-message overflow without blocking the reader and reports the loss through a typed error.
 */
