package yuumi

import (
	"context"
	"errors"
	"fmt"
)

const ProtocolVersion = 1

type Encoding byte

const (
	EncodingJSON    Encoding = 0x01
	EncodingMsgPack Encoding = 0x02
)

type Capabilities uint32

const CapabilityCorrelation Capabilities = 0x000001

type StatusCode uint32

const (
	StatusHandshakeStart   StatusCode = 100
	StatusConnecting       StatusCode = 101
	StatusOK               StatusCode = 200
	StatusMessageReceived  StatusCode = 201
	StatusHeartbeat        StatusCode = 202
	ErrMagicMismatch       StatusCode = 400
	ErrVersionMismatch     StatusCode = 401
	ErrPidMismatch         StatusCode = 402
	ErrProtocolViolation   StatusCode = 403
	ErrFragmentTimeout     StatusCode = 404
	ErrPayloadTooLarge     StatusCode = 413
	ErrEncodingUnsupported StatusCode = 415
	ErrPipeFailed          StatusCode = 500
	ErrReadTimeout         StatusCode = 501
	ErrWriteFailed         StatusCode = 502
	ErrConnectionLost      StatusCode = 503
	ErrInternal            StatusCode = 599
)

type Channel byte

const (
	ChannelControl Channel = 0
	ChannelCommand Channel = 1
	ChannelLog     Channel = 2
	ChannelData    Channel = 3
)

type SessionView struct {
	SessionID    string
	Epoch        uint64
	Encoding     Encoding
	Capabilities Capabilities
}

type Message struct {
	Data    any
	Channel Channel
	Epoch   uint64
}

type HeartbeatEvent struct {
	Session   SessionView
	Timestamp int64
}

type DisconnectReason string

const (
	DisconnectPeer         DisconnectReason = "peer"
	DisconnectProtocol     DisconnectReason = "protocol"
	DisconnectTransport    DisconnectReason = "transport"
	DisconnectTimeout      DisconnectReason = "timeout"
	DisconnectBackpressure DisconnectReason = "backpressure"
)

type DisconnectEvent struct {
	Session SessionView
	Reason  DisconnectReason
	Err     error
}

type ErrorKind string

const (
	ErrorAddressDerivation ErrorKind = "address_derivation"
	ErrorEndpointLive      ErrorKind = "endpoint_live"
	ErrorSecurity          ErrorKind = "security"
	ErrorAccept            ErrorKind = "accept"
	ErrorHandshake         ErrorKind = "handshake"
	ErrorProtocol          ErrorKind = "protocol"
	ErrorEncoding          ErrorKind = "encoding"
	ErrorCapability        ErrorKind = "capability"
	ErrorTimeout           ErrorKind = "timeout"
	ErrorBackpressure      ErrorKind = "backpressure"
	ErrorSessionClosed     ErrorKind = "session_closed"
	ErrorStaleEpoch        ErrorKind = "stale_epoch"
	ErrorClosed            ErrorKind = "closed"
	ErrorApplication       ErrorKind = "application"
	ErrorTransport         ErrorKind = "transport"
	ErrorInternal          ErrorKind = "internal"
	ErrorState             ErrorKind = "state"
)

type ClientError struct {
	Kind    ErrorKind
	Phase   string
	Epoch   uint64
	Message string
	Cause   error
}

func (e *ClientError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("yuumi %s: %s", e.Kind, e.Message)
	}
	return "yuumi " + string(e.Kind)
}

func (e *ClientError) Unwrap() error { return e.Cause }

func (e *ClientError) Is(target error) bool {
	var other *ClientError
	return errors.As(target, &other) && e.Kind == other.Kind
}

var (
	ErrClientClosed   = &ClientError{Kind: ErrorClosed}
	ErrNoSession      = &ClientError{Kind: ErrorSessionClosed}
	ErrStaleOperation = &ClientError{Kind: ErrorStaleEpoch}
)

type Error struct {
	Code    StatusCode
	Message string
	Cause   error
}

func (e *Error) Error() string                    { return fmt.Sprintf("[YUUMI_ERR][%d] %s", e.Code, e.Message) }
func (e *Error) Unwrap() error                    { return e.Cause }
func NewError(code StatusCode, msg string) *Error { return &Error{Code: code, Message: msg} }

type ConfigurationError struct {
	Field   string
	Message string
}

func (e *ConfigurationError) Error() string { return fmt.Sprintf("invalid %s: %s", e.Field, e.Message) }

type CorrelationUnavailableError struct{}

func (*CorrelationUnavailableError) Error() string {
	return "request/response correlation was not negotiated"
}

type RequestTimeoutError struct{ Cause error }

func (*RequestTimeoutError) Error() string        { return "request timed out" }
func (e *RequestTimeoutError) Unwrap() error      { return e.Cause }
func (*RequestTimeoutError) Is(target error) bool { return target == context.DeadlineExceeded }

type SessionLostError struct {
	SessionID string
	Epoch     uint64
	Cause     error
}

func (e *SessionLostError) Error() string {
	return fmt.Sprintf("session %q at epoch %d closed", e.SessionID, e.Epoch)
}
func (e *SessionLostError) Unwrap() error { return e.Cause }

type BackpressureError struct {
	Queue string
	Epoch uint64
}

func (e *BackpressureError) Error() string {
	return fmt.Sprintf("%s queue is full at epoch %d", e.Queue, e.Epoch)
}

/*
 * types.go: Public Client API values plus distinct operational error categories.
 * - Session snapshots and application messages carry the local epoch needed to reject stale authority.
 * - Disconnect events preserve the immutable lost-session view and a stable reason.
 * - ClientError supplies errors.Is/errors.As classification while wire Error retains protocol status codes.
 */
