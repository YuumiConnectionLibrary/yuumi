package yuumi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

type clientState byte

const (
	stateNew clientState = iota
	stateOpening
	stateListening
	stateConnected
	stateDisconnecting
	stateClosing
	stateClosed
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

type writeRequest struct {
	payload []byte
	channel Channel
	flags   byte
	result  chan error
}

type activeSession struct {
	conn         net.Conn
	view         SessionView
	writeCh      chan writeRequest
	stopCh       chan struct{}
	stopOnce     sync.Once
	workers      sync.WaitGroup
	lastReceived atomic.Int64
	reasonMu     sync.Mutex
	reason       DisconnectReason
	err          error
}

func (s *activeSession) terminate(reason DisconnectReason, err error) {
	s.stopOnce.Do(func() {
		s.reasonMu.Lock()
		s.reason = reason
		s.err = err
		s.reasonMu.Unlock()
		close(s.stopCh)
		_ = s.conn.Close()
	})
}

func (s *activeSession) result() (DisconnectReason, error) {
	s.reasonMu.Lock()
	defer s.reasonMu.Unlock()
	return s.reason, s.err
}

type Client struct {
	cfg     normalizedConfig
	address string

	stateMu    sync.RWMutex
	state      clientState
	listener   net.Listener
	candidate  net.Conn
	session    *activeSession
	epoch      uint64
	statePulse chan struct{}

	submitMu sync.Mutex

	pendingMu       sync.Mutex
	pending         map[uint32]pendingRequest
	nextCorrelation uint32

	fragmentMu       sync.Mutex
	fragments        map[uint32]*fragmentState
	fragmentChannels map[Channel]uint32

	callbackMu     sync.RWMutex
	onConnected    func(SessionView)
	onDisconnected func(DisconnectEvent)
	onHeartbeat    func(HeartbeatEvent)
	onError        func(error)
	callbackQueue  *callbackQueue
	callbackActive atomic.Bool
	dispatchDone   chan struct{}
	discardEvents  atomic.Bool

	messages chan Message
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once
	doneOnce sync.Once
	workers  sync.WaitGroup
}

func NewClient(cfg Config) (*Client, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	address, err := resolveTransportAddress(normalized.EndpointName, normalized.Token)
	if err != nil {
		return nil, err
	}
	return &Client{
		cfg:              normalized,
		address:          address,
		state:            stateNew,
		statePulse:       make(chan struct{}),
		pending:          make(map[uint32]pendingRequest),
		fragments:        make(map[uint32]*fragmentState),
		fragmentChannels: make(map[Channel]uint32),
		callbackQueue:    newCallbackQueue(normalized.Listen.CallbackBuffer),
		dispatchDone:     make(chan struct{}),
		messages:         make(chan Message, normalized.Listen.MessageBuffer),
		stopCh:           make(chan struct{}),
		doneCh:           make(chan struct{}),
	}, nil
}

func (c *Client) Open() error {
	c.stateMu.Lock()
	if c.state != stateNew {
		state := c.state
		c.stateMu.Unlock()
		if state == stateClosing || state == stateClosed {
			return ErrClientClosed
		}
		return &ClientError{Kind: ErrorState, Phase: "open", Message: "Open is valid only for a new client"}
	}
	c.state = stateOpening
	c.signalStateLocked()
	c.stateMu.Unlock()

	listener, err := openTransportListener(c.address)
	if err != nil {
		c.stateMu.Lock()
		if c.state == stateOpening {
			c.state = stateNew
			c.signalStateLocked()
		}
		closed := c.state == stateClosing || c.state == stateClosed
		c.stateMu.Unlock()
		if closed {
			return ErrClientClosed
		}
		return err
	}

	c.stateMu.Lock()
	if c.state != stateOpening {
		c.stateMu.Unlock()
		_ = listener.Close()
		return ErrClientClosed
	}
	c.listener = listener
	c.state = stateListening
	c.signalStateLocked()
	c.stateMu.Unlock()

	go c.dispatchLoop()
	c.workers.Add(1)
	go c.acceptLoop()
	go c.finalizeLoop()
	return nil
}

func (c *Client) WaitConnected(ctx context.Context) (SessionView, error) {
	if ctx == nil {
		return SessionView{}, &ConfigurationError{Field: "WaitConnected context", Message: "must not be nil"}
	}
	for {
		c.stateMu.RLock()
		state := c.state
		pulse := c.statePulse
		var view SessionView
		if c.session != nil {
			view = c.session.view
		}
		c.stateMu.RUnlock()
		if state == stateConnected {
			return view, nil
		}
		if state == stateClosing || state == stateClosed {
			return SessionView{}, ErrClientClosed
		}
		select {
		case <-ctx.Done():
			return SessionView{}, ctx.Err()
		case <-pulse:
		}
	}
}

func (c *Client) Send(data any, channel Channel) error {
	session, err := c.currentSession()
	if err != nil {
		return err
	}
	payload, flags, err := encodeFramePayload(data, channel, session.view.Encoding, nil)
	if err != nil {
		return classifyApplicationEncodeError(session.view.Epoch, err)
	}
	return c.submitFrame(session, payload, channel, flags)
}

func (c *Client) Request(ctx context.Context, data any, channel Channel) (any, Channel, error) {
	if ctx == nil {
		return nil, 0, &ConfigurationError{Field: "Request context", Message: "must not be nil"}
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, requestContextError(err)
	}
	session, err := c.currentSession()
	if err != nil {
		return nil, 0, err
	}
	if session.view.Capabilities&CapabilityCorrelation == 0 {
		return nil, 0, &ClientError{Kind: ErrorCapability, Phase: "request", Epoch: session.view.Epoch, Message: "correlation was not negotiated", Cause: &CorrelationUnavailableError{}}
	}

	requestCtx := ctx
	cancel := func() {}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		requestCtx, cancel = context.WithTimeout(ctx, c.cfg.Listen.RequestTimeout)
	}
	defer cancel()

	correlationID, result, err := c.registerPending(session.view.Epoch)
	if err != nil {
		return nil, 0, err
	}
	payload, flags, err := encodeFramePayload(data, channel, session.view.Encoding, &correlationID)
	if err != nil {
		c.removePending(correlationID, session.view.Epoch)
		return nil, 0, classifyApplicationEncodeError(session.view.Epoch, err)
	}
	if err := c.submitFrame(session, payload, channel, flags); err != nil {
		c.removePending(correlationID, session.view.Epoch)
		return nil, 0, err
	}

	select {
	case response := <-result:
		return response.data, response.channel, response.err
	case <-requestCtx.Done():
		c.removePending(correlationID, session.view.Epoch)
		return nil, 0, requestContextError(requestCtx.Err())
	}
}

func requestContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return &RequestTimeoutError{Cause: err}
	}
	return err
}

func classifyApplicationEncodeError(epoch uint64, err error) error {
	var protocolError *Error
	if errors.As(err, &protocolError) && (protocolError.Code == ErrProtocolViolation || protocolError.Code == ErrPayloadTooLarge) {
		return err
	}
	return &ClientError{Kind: ErrorEncoding, Phase: "application_encode", Epoch: epoch, Message: "encode application payload", Cause: err}
}

func (c *Client) Messages() <-chan Message { return c.messages }

func (c *Client) Session() (SessionView, bool) {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	if c.state != stateConnected || c.session == nil {
		return SessionView{}, false
	}
	return c.session.view, true
}

func (c *Client) OnConnected(fn func(SessionView)) {
	c.callbackMu.Lock()
	c.onConnected = fn
	c.callbackMu.Unlock()
}

func (c *Client) OnDisconnected(fn func(DisconnectEvent)) {
	c.callbackMu.Lock()
	c.onDisconnected = fn
	c.callbackMu.Unlock()
}

func (c *Client) OnHeartbeat(fn func(HeartbeatEvent)) {
	c.callbackMu.Lock()
	c.onHeartbeat = fn
	c.callbackMu.Unlock()
}

func (c *Client) OnError(fn func(error)) {
	c.callbackMu.Lock()
	c.onError = fn
	c.callbackMu.Unlock()
}

func (c *Client) Close() error {
	c.beginClose(true)
	if c.callbackActive.Load() {
		return nil
	}
	<-c.doneCh
	return nil
}

func (c *Client) beginClose(discardCallbacks bool) {
	if discardCallbacks {
		c.discardEvents.Store(true)
	}
	c.stopOnce.Do(func() {
		close(c.stopCh)
		c.failPending(ErrClientClosed)
		c.stateMu.Lock()
		state := c.state
		c.state = stateClosing
		listener := c.listener
		candidate := c.candidate
		session := c.session
		c.signalStateLocked()
		c.stateMu.Unlock()
		if discardCallbacks {
			c.callbackQueue.close(true)
		}
		if listener != nil {
			wake := wakeTransportListener(c.address)
			_ = listener.Close()
			if wake != nil {
				_ = wake.Close()
			}
		}
		if candidate != nil {
			_ = candidate.Close()
		}
		if session != nil {
			session.terminate(DisconnectTransport, ErrClientClosed)
		}
		if state == stateNew || state == stateOpening {
			c.finishClosedWithoutWorkers()
		}
	})
}

func (c *Client) finishClosedWithoutWorkers() {
	c.doneOnce.Do(func() {
		c.callbackQueue.close(true)
		close(c.messages)
		c.stateMu.Lock()
		c.state = stateClosed
		c.signalStateLocked()
		c.stateMu.Unlock()
		close(c.doneCh)
	})
}

func (c *Client) acceptLoop() {
	defer c.workers.Done()
	for {
		conn, err := c.listener.Accept()
		if err != nil {
			if c.stopping() || errors.Is(err, net.ErrClosed) {
				return
			}
			acceptErr := &ClientError{Kind: ErrorAccept, Phase: "accept", Message: "listener accept failed", Cause: err}
			c.callbackQueue.push(callbackEvent{kind: callbackError, err: acceptErr, terminal: true})
			c.beginClose(false)
			return
		}

		c.stateMu.Lock()
		if c.state != stateListening || c.session != nil || c.candidate != nil {
			c.stateMu.Unlock()
			_ = conn.Close()
			continue
		}
		c.candidate = conn
		c.stateMu.Unlock()

		if err := c.admitCandidate(conn); err != nil {
			_ = conn.Close()
			c.clearCandidate(conn)
			if !c.stopping() && !c.callbackQueue.push(callbackEvent{kind: callbackError, err: err}) {
				fatal := &ClientError{Kind: ErrorBackpressure, Phase: "candidate_diagnostic", Message: "callback queue is full", Cause: err}
				c.callbackQueue.push(callbackEvent{kind: callbackError, err: fatal, terminal: true})
				c.beginClose(false)
				return
			}
			continue
		}
	}
}

func (c *Client) admitCandidate(conn net.Conn) error {
	if err := verifyExpectedEnginePID(conn, c.cfg.Listen.ExpectedEnginePID); err != nil {
		return err
	}
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return &ClientError{Kind: ErrorHandshake, Phase: "candidate_deadline", Message: "set candidate deadline", Cause: err}
	}
	negotiated, err := performClientHandshake(conn, c.cfg.encodingMask, c.cfg.capabilities)
	if err != nil {
		return err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return &ClientError{Kind: ErrorHandshake, Phase: "candidate_deadline", Message: "clear candidate deadline", Cause: err}
	}

	c.stateMu.Lock()
	if c.state != stateListening || c.candidate != conn || c.session != nil {
		c.stateMu.Unlock()
		return ErrClientClosed
	}
	c.epoch++
	view := SessionView{
		SessionID:    negotiated.sessionID,
		Epoch:        c.epoch,
		Encoding:     negotiated.encoding,
		Capabilities: negotiated.capabilities,
	}
	session := &activeSession{
		conn:    conn,
		view:    view,
		writeCh: make(chan writeRequest, defaultWriteBuffer),
		stopCh:  make(chan struct{}),
	}
	session.lastReceived.Store(time.Now().UnixNano())
	c.candidate = nil
	c.session = session
	c.state = stateConnected
	c.stateMu.Unlock()

	if !c.callbackQueue.push(callbackEvent{kind: callbackConnected, session: view}) {
		err := &ClientError{Kind: ErrorBackpressure, Phase: "connected_dispatch", Epoch: view.Epoch, Message: "callback queue is full", Cause: &BackpressureError{Queue: "callback", Epoch: view.Epoch}}
		c.finishUnstartedSession(session, err)
		return nil
	}
	c.stateMu.Lock()
	c.signalStateLocked()
	c.stateMu.Unlock()
	c.startSession(session)
	return nil
}

func (c *Client) finishUnstartedSession(session *activeSession, err error) {
	_ = session.conn.Close()
	c.stateMu.Lock()
	if c.session == session && c.state == stateConnected {
		c.session = nil
		c.state = stateDisconnecting
		c.signalStateLocked()
	}
	c.stateMu.Unlock()
	c.callbackQueue.push(callbackEvent{kind: callbackError, err: err, terminal: true})
	c.callbackQueue.push(callbackEvent{
		kind:       callbackDisconnected,
		disconnect: DisconnectEvent{Session: session.view, Reason: DisconnectBackpressure, Err: err},
		terminal:   true,
	})
	c.finishDisconnectingState()
}

func (c *Client) startSession(session *activeSession) {
	workerCount := 2
	if !c.cfg.Listen.Heartbeat.Disabled {
		workerCount++
	}
	session.workers.Add(workerCount)
	go c.sessionWriter(session)
	go c.sessionReader(session)
	if !c.cfg.Listen.Heartbeat.Disabled {
		go c.sessionHeartbeat(session)
	}
	c.workers.Add(1)
	go func() {
		defer c.workers.Done()
		session.workers.Wait()
		c.sessionEnded(session)
	}()
}

func (c *Client) sessionWriter(session *activeSession) {
	defer session.workers.Done()
	for {
		select {
		case request := <-session.writeCh:
			err := writeRawFrame(session.conn, request.payload, request.channel, request.flags)
			if err != nil {
				err = &ClientError{Kind: ErrorTransport, Phase: "write", Epoch: session.view.Epoch, Message: "write frame", Cause: err}
			}
			request.result <- err
			if err != nil {
				session.terminate(DisconnectTransport, err)
			}
		case <-session.stopCh:
			for {
				select {
				case request := <-session.writeCh:
					request.result <- &ClientError{Kind: ErrorSessionClosed, Phase: "write", Epoch: session.view.Epoch, Message: "session closed before write"}
				default:
					return
				}
			}
		}
	}
}

func (c *Client) sessionReader(session *activeSession) {
	defer session.workers.Done()
	for {
		message, complete, err := c.readSessionMessage(session)
		if err != nil {
			var protocolError *Error
			if errors.As(err, &protocolError) && protocolError.Code == ErrFragmentTimeout {
				if !c.callbackQueue.push(callbackEvent{kind: callbackError, err: err}) {
					backpressure := c.backpressureError(session, "callback")
					session.terminate(DisconnectBackpressure, backpressure)
					return
				}
				continue
			}
			if errors.As(err, &protocolError) && (protocolError.Code == ErrProtocolViolation || protocolError.Code == ErrPayloadTooLarge) {
				_ = c.sendControl(session, map[string]any{"type": "error", "code": protocolError.Code, "message": protocolError.Message})
				session.terminate(DisconnectProtocol, &ClientError{Kind: ErrorProtocol, Phase: "read", Epoch: session.view.Epoch, Message: protocolError.Message, Cause: err})
				return
			}
			reason := DisconnectTransport
			if errors.Is(err, io.EOF) {
				reason = DisconnectPeer
			}
			session.terminate(reason, err)
			return
		}
		if !complete {
			continue
		}
		if message.channel == ChannelControl {
			if err := c.handleControl(session, message.data); err != nil {
				reason := DisconnectProtocol
				var clientErr *ClientError
				if errors.As(err, &clientErr) && clientErr.Kind == ErrorBackpressure {
					reason = DisconnectBackpressure
				}
				session.terminate(reason, err)
				return
			}
			continue
		}
		if message.correlated {
			c.resolvePending(session.view.Epoch, message)
			continue
		}
		select {
		case c.messages <- Message{Data: message.data, Channel: message.channel, Epoch: session.view.Epoch}:
		default:
			err := c.backpressureError(session, "message")
			session.terminate(DisconnectBackpressure, err)
			return
		}
	}
}

func (c *Client) sessionHeartbeat(session *activeSession) {
	defer session.workers.Done()
	ticker := time.NewTicker(c.cfg.Listen.Heartbeat.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-session.stopCh:
			return
		case <-ticker.C:
			lastReceived := time.Unix(0, session.lastReceived.Load())
			limit := c.cfg.Listen.Heartbeat.Interval * time.Duration(c.cfg.Listen.Heartbeat.MissThreshold)
			if time.Since(lastReceived) >= limit {
				err := &ClientError{Kind: ErrorTimeout, Phase: "heartbeat", Epoch: session.view.Epoch, Message: "heartbeat miss threshold exceeded", Cause: NewError(ErrReadTimeout, "heartbeat miss threshold exceeded")}
				session.terminate(DisconnectTimeout, err)
				return
			}
			if err := c.sendControl(session, map[string]any{"type": "heartbeat", "ts": time.Now().UnixMilli()}); err != nil {
				session.terminate(DisconnectTransport, err)
				return
			}
		}
	}
}

func (c *Client) sessionEnded(session *activeSession) {
	reason, cause := session.result()
	if reason == "" {
		reason = DisconnectTransport
	}
	c.clearFragments()
	c.failPendingEpoch(session.view.Epoch, &SessionLostError{SessionID: session.view.SessionID, Epoch: session.view.Epoch, Cause: cause})

	c.stateMu.Lock()
	closing := c.state == stateClosing || c.state == stateClosed
	if c.session == session {
		c.session = nil
		if !closing {
			c.state = stateDisconnecting
		}
		c.signalStateLocked()
	}
	c.stateMu.Unlock()
	if closing {
		return
	}
	if cause != nil {
		c.callbackQueue.push(callbackEvent{kind: callbackError, err: cause, terminal: true})
	}
	c.callbackQueue.push(callbackEvent{
		kind:       callbackDisconnected,
		disconnect: DisconnectEvent{Session: session.view, Reason: reason, Err: cause},
		terminal:   true,
	})
	c.finishDisconnectingState()
}

func (c *Client) finishDisconnectingState() {
	c.stateMu.Lock()
	if c.state == stateDisconnecting {
		c.state = stateListening
		c.signalStateLocked()
	}
	c.stateMu.Unlock()
}

func (c *Client) currentSession() (*activeSession, error) {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	if c.state == stateClosing || c.state == stateClosed {
		return nil, ErrClientClosed
	}
	if c.state != stateConnected || c.session == nil {
		return nil, &ClientError{Kind: ErrorSessionClosed, Phase: "operation", Epoch: c.epoch, Message: "no established session"}
	}
	return c.session, nil
}

func (c *Client) submitFrame(session *activeSession, payload []byte, channel Channel, flags byte) error {
	c.submitMu.Lock()
	defer c.submitMu.Unlock()
	c.stateMu.RLock()
	current := c.session
	state := c.state
	c.stateMu.RUnlock()
	if state == stateClosing || state == stateClosed {
		return ErrClientClosed
	}
	if current != session {
		return &ClientError{Kind: ErrorStaleEpoch, Phase: "write", Epoch: session.view.Epoch, Message: "operation belongs to an old session"}
	}
	request := writeRequest{payload: payload, channel: channel, flags: flags, result: make(chan error, 1)}
	select {
	case session.writeCh <- request:
	default:
		err := c.backpressureError(session, "write")
		session.terminate(DisconnectBackpressure, err)
		return err
	}
	select {
	case err := <-request.result:
		return err
	case <-session.stopCh:
		select {
		case err := <-request.result:
			return err
		default:
			return &ClientError{Kind: ErrorSessionClosed, Phase: "write", Epoch: session.view.Epoch, Message: "session closed during write"}
		}
	}
}

func (c *Client) sendControl(session *activeSession, data any) error {
	payload, err := encodePayload(data, EncodingJSON)
	if err != nil {
		return &ClientError{Kind: ErrorInternal, Phase: "control_encode", Epoch: session.view.Epoch, Message: "encode Control frame", Cause: err}
	}
	return c.submitFrame(session, payload, ChannelControl, 0)
}

func (c *Client) backpressureError(session *activeSession, queue string) error {
	return &ClientError{
		Kind:    ErrorBackpressure,
		Phase:   "dispatch",
		Epoch:   session.view.Epoch,
		Message: queue + " queue is full",
		Cause:   &BackpressureError{Queue: queue, Epoch: session.view.Epoch},
	}
}

func (c *Client) readSessionMessage(session *activeSession) (wireMessage, bool, error) {
	if deadline, ok := c.nextFragmentDeadline(); ok {
		_ = session.conn.SetReadDeadline(deadline)
	} else {
		_ = session.conn.SetReadDeadline(time.Time{})
	}
	frame, err := readRawFrame(session.conn)
	if err != nil {
		var protocolError *Error
		if errors.As(err, &protocolError) {
			return wireMessage{}, false, err
		}
		var netError net.Error
		if errors.As(err, &netError) && netError.Timeout() {
			if c.expireFragments(time.Now()) > 0 {
				return wireMessage{}, false, NewError(ErrFragmentTimeout, "fragment reassembly timed out")
			}
			return wireMessage{}, false, &ClientError{Kind: ErrorTimeout, Phase: "read", Epoch: session.view.Epoch, Message: "frame read timed out", Cause: err}
		}
		if errors.Is(err, io.EOF) {
			return wireMessage{}, false, io.EOF
		}
		return wireMessage{}, false, &ClientError{Kind: ErrorTransport, Phase: "read", Epoch: session.view.Epoch, Message: "read frame", Cause: err}
	}

	message, fragmentID, payload, err := decodeFramePayload(frame, session.view.Encoding, session.view.Capabilities)
	if err != nil {
		return wireMessage{}, false, err
	}
	session.lastReceived.Store(time.Now().UnixNano())
	if frame.flags&flagFragment != 0 {
		assembled, complete, err := c.consumeFragment(fragmentID, message, payload, frame.flags&flagLastFragment != 0)
		if err != nil || !complete {
			return wireMessage{}, false, err
		}
		payload = assembled
	}
	encoding := session.view.Encoding
	if message.channel == ChannelControl {
		encoding = EncodingJSON
	}
	message.data, err = decodePayload(payload, encoding)
	if err != nil {
		return wireMessage{}, false, NewError(ErrProtocolViolation, fmt.Sprintf("decode frame payload: %v", err))
	}
	return message, true, nil
}

func (c *Client) handleControl(session *activeSession, data any) error {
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
		if !c.callbackQueue.push(callbackEvent{kind: callbackHeartbeat, heartbeat: HeartbeatEvent{Session: session.view, Timestamp: timestamp}}) {
			return c.backpressureError(session, "callback")
		}
	case "ping":
		sequence, ok := integerValue(control["seq"])
		if !ok || sequence < 0 || sequence > int64(^uint32(0)) {
			return NewError(ErrProtocolViolation, "ping seq must be a uint32")
		}
		return c.sendControl(session, map[string]any{"type": "pong", "seq": sequence})
	case "pong":
		return nil
	case "error":
		codeValue, validCode := integerValue(control["code"])
		message, _ := control["message"].(string)
		if !validCode || codeValue < 0 || codeValue > int64(^uint32(0)) || message == "" {
			return NewError(ErrProtocolViolation, "Control error requires a uint32 code and non-empty message")
		}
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

func (c *Client) consumeFragment(fragmentID uint32, message wireMessage, data []byte, last bool) ([]byte, bool, error) {
	c.fragmentMu.Lock()
	defer c.fragmentMu.Unlock()
	state, exists := c.fragments[fragmentID]
	if !exists {
		if activeID, busy := c.fragmentChannels[message.channel]; busy && activeID != fragmentID {
			return nil, false, NewError(ErrProtocolViolation, "fragment sequences are interleaved on one channel")
		}
		if len(c.fragments) >= defaultFragmentLimit {
			return nil, false, NewError(ErrProtocolViolation, "too many active fragment sequences")
		}
		state = &fragmentState{channel: message.channel, correlated: message.correlated, correlationID: message.correlationID}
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
			return 0, nil, &ClientError{Kind: ErrorInternal, Phase: "correlation", Epoch: epoch, Message: "all correlation identifiers are in use"}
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

func (c *Client) resolvePending(epoch uint64, message wireMessage) {
	c.pendingMu.Lock()
	pending, exists := c.pending[message.correlationID]
	if exists && pending.epoch == epoch {
		delete(c.pending, message.correlationID)
	} else {
		exists = false
	}
	c.pendingMu.Unlock()
	if exists {
		pending.result <- requestResult{data: message.data, channel: message.channel}
	}
}

func (c *Client) failPendingEpoch(epoch uint64, err error) {
	c.pendingMu.Lock()
	failed := make([]pendingRequest, 0)
	for id, pending := range c.pending {
		if pending.epoch == epoch {
			failed = append(failed, pending)
			delete(c.pending, id)
		}
	}
	c.nextCorrelation = 0
	c.pendingMu.Unlock()
	for _, pending := range failed {
		pending.result <- requestResult{err: err}
	}
}

func (c *Client) failPending(err error) {
	c.pendingMu.Lock()
	pending := c.pending
	c.pending = make(map[uint32]pendingRequest)
	c.nextCorrelation = 0
	c.pendingMu.Unlock()
	for _, request := range pending {
		request.result <- requestResult{err: err}
	}
}

func (c *Client) clearCandidate(expected net.Conn) {
	c.stateMu.Lock()
	if c.candidate == expected {
		c.candidate = nil
	}
	c.stateMu.Unlock()
}

func (c *Client) signalStateLocked() {
	close(c.statePulse)
	c.statePulse = make(chan struct{})
}

func (c *Client) stopping() bool {
	select {
	case <-c.stopCh:
		return true
	default:
		return false
	}
}

func (c *Client) finalizeLoop() {
	c.workers.Wait()
	c.callbackQueue.close(c.discardEvents.Load())
	<-c.dispatchDone
	c.doneOnce.Do(func() {
		close(c.messages)
		c.stateMu.Lock()
		c.listener = nil
		c.candidate = nil
		c.session = nil
		c.state = stateClosed
		c.signalStateLocked()
		c.stateMu.Unlock()
		close(c.doneCh)
	})
}

func (c *Client) dispatchLoop() {
	defer close(c.dispatchDone)
	for {
		event, ok := c.callbackQueue.pop()
		if !ok {
			return
		}
		c.callbackActive.Store(true)
		panicErr := c.invokeCallback(event)
		c.callbackActive.Store(false)
		if panicErr != nil {
			c.invokeErrorCallback(panicErr)
		}
	}
}

func (c *Client) invokeCallback(event callbackEvent) (panicErr error) {
	c.callbackMu.RLock()
	connected := c.onConnected
	disconnected := c.onDisconnected
	heartbeat := c.onHeartbeat
	onError := c.onError
	c.callbackMu.RUnlock()
	defer func() {
		if recovered := recover(); recovered != nil {
			if event.kind == callbackError {
				log.Printf("panic in yuumi OnError callback: %v\n%s", recovered, debug.Stack())
				panicErr = nil
				return
			}
			panicErr = &ClientError{Kind: ErrorApplication, Phase: "callback", Epoch: callbackEventEpoch(event), Message: fmt.Sprintf("application callback panicked: %v", recovered)}
		}
	}()
	switch event.kind {
	case callbackConnected:
		if connected != nil {
			connected(event.session)
		}
	case callbackDisconnected:
		if disconnected != nil {
			disconnected(event.disconnect)
		}
	case callbackHeartbeat:
		if heartbeat != nil {
			heartbeat(event.heartbeat)
		}
	case callbackError:
		if onError != nil {
			onError(event.err)
		}
	}
	return nil
}

func callbackEventEpoch(event callbackEvent) uint64 {
	switch event.kind {
	case callbackConnected:
		return event.session.Epoch
	case callbackDisconnected:
		return event.disconnect.Session.Epoch
	case callbackHeartbeat:
		return event.heartbeat.Session.Epoch
	default:
		var clientErr *ClientError
		if errors.As(event.err, &clientErr) {
			return clientErr.Epoch
		}
		return 0
	}
}

func (c *Client) invokeErrorCallback(err error) {
	c.callbackMu.RLock()
	callback := c.onError
	c.callbackMu.RUnlock()
	if callback == nil {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Printf("panic in yuumi OnError callback: %v\n%s", recovered, debug.Stack())
		}
	}()
	callback(err)
}

/*
 * client.go: The sole Go listener, admission state machine, and isolated session runtime.
 * - Accepts one candidate at a time while listening and immediately closes later candidates while connected.
 * - Separates reader, bounded writer, heartbeat, callback dispatch, and application message delivery.
 * - Replaces epoch and clears fragments/correlations after every disconnect without spawning or restarting engines.
 * - Makes Close permanent and idempotent while unblocking accept, candidate handshake, I/O, requests, and waiters.
 */
