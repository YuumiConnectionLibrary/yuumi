package yuumi

import (
	"context"
	"fmt"
)

const ProtocolVersion = 1

type Encoding byte

const (
	EncodingJSON    Encoding = 0x01
	EncodingMsgPack Encoding = 0x02
)

type Capabilities uint32

const (
	CapabilityCorrelation Capabilities = 0x000001
)

type StatusCode uint32

const (
	StatusHandshakeStart StatusCode = 100
	StatusConnecting     StatusCode = 101

	StatusOK              StatusCode = 200
	StatusMessageReceived StatusCode = 201
	StatusHeartbeat       StatusCode = 202

	ErrMagicMismatch       StatusCode = 400
	ErrVersionMismatch     StatusCode = 401
	ErrPidMismatch         StatusCode = 402
	ErrProtocolViolation   StatusCode = 403
	ErrFragmentTimeout     StatusCode = 404
	ErrPayloadTooLarge     StatusCode = 413
	ErrEncodingUnsupported StatusCode = 415

	ErrPipeFailed     StatusCode = 500
	ErrReadTimeout    StatusCode = 501
	ErrWriteFailed    StatusCode = 502
	ErrConnectionLost StatusCode = 503
	ErrInternal       StatusCode = 599
)

type Channel byte

const (
	ChannelControl Channel = 0
	ChannelCommand Channel = 1
	ChannelLog     Channel = 2
	ChannelData    Channel = 3
)

type Message struct {
	Data    any
	Channel Channel
}

type Error struct {
	Code    StatusCode
	Message string
	Cause   error
}

func (e *Error) Error() string {
	return fmt.Sprintf("[YUUMI_ERR][%d] %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error {
	return e.Cause
}

func NewError(code StatusCode, msg string) *Error {
	return &Error{Code: code, Message: msg}
}

type ConfigurationError struct {
	Field   string
	Message string
}

func (e *ConfigurationError) Error() string {
	return fmt.Sprintf("invalid %s: %s", e.Field, e.Message)
}

type CorrelationUnavailableError struct{}

func (e *CorrelationUnavailableError) Error() string {
	return "request/response correlation was not negotiated"
}

type RequestTimeoutError struct {
	Cause error
}

func (e *RequestTimeoutError) Error() string {
	return "request timed out"
}

func (e *RequestTimeoutError) Unwrap() error {
	return e.Cause
}

func (e *RequestTimeoutError) Is(target error) bool {
	return target == context.DeadlineExceeded
}

type SessionLostError struct {
	SessionID string
}

func (e *SessionLostError) Error() string {
	if e.SessionID == "" {
		return "session lost"
	}
	return fmt.Sprintf("session %q lost", e.SessionID)
}

type MessageDroppedError struct {
	Channel Channel
}

func (e *MessageDroppedError) Error() string {
	return fmt.Sprintf("message dropped because the receive buffer is full (channel %d)", e.Channel)
}

/*
 * types.go: Protocol-level definitions for the Go client.
 * - Defines protocol version 1 encodings, capabilities, channels, status codes, and messages.
 * - Exposes distinct typed errors for configuration, correlation, timeout, session loss, and buffer overflow.
 * - Keeps protocol status errors compatible with errors.Is and errors.As through wrapped causes.
 */
