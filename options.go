package yuumi

import "time"

type HeartbeatOptions struct {
	Interval      time.Duration
	MissThreshold int
	Disabled      bool
}

type ConnectOptions struct {
	Reconnect      ReconnectPolicy
	Heartbeat      HeartbeatOptions
	RequestTimeout time.Duration
	MessageBuffer  int
}

const (
	defaultHeartbeatInterval      = 30 * time.Second
	defaultHeartbeatMissThreshold = 3
	defaultRequestTimeout         = 30 * time.Second
	defaultMessageBuffer          = 64
	defaultFragmentTimeout        = 15 * time.Second
	defaultFragmentLimit          = 16
)

func normalizeConnectOptions(options []ConnectOptions) (ConnectOptions, error) {
	if len(options) > 1 {
		return ConnectOptions{}, &ConfigurationError{Field: "options", Message: "at most one ConnectOptions value is allowed"}
	}

	var normalized ConnectOptions
	if len(options) == 1 {
		normalized = options[0]
	}

	if normalized.RequestTimeout < 0 {
		return ConnectOptions{}, &ConfigurationError{Field: "RequestTimeout", Message: "must be positive when set"}
	}
	if normalized.MessageBuffer < 0 {
		return ConnectOptions{}, &ConfigurationError{Field: "MessageBuffer", Message: "must be greater than zero when set"}
	}
	if normalized.Heartbeat.Interval < 0 {
		return ConnectOptions{}, &ConfigurationError{Field: "Heartbeat.Interval", Message: "must be positive when set"}
	}
	if normalized.Heartbeat.MissThreshold < 0 {
		return ConnectOptions{}, &ConfigurationError{Field: "Heartbeat.MissThreshold", Message: "must be greater than zero when set"}
	}

	reconnect, err := normalizeReconnectPolicy(normalized.Reconnect)
	if err != nil {
		return ConnectOptions{}, err
	}
	normalized.Reconnect = reconnect

	if normalized.RequestTimeout == 0 {
		normalized.RequestTimeout = defaultRequestTimeout
	}
	if normalized.MessageBuffer == 0 {
		normalized.MessageBuffer = defaultMessageBuffer
	}
	if normalized.Heartbeat.Interval == 0 {
		normalized.Heartbeat.Interval = defaultHeartbeatInterval
	}
	if normalized.Heartbeat.MissThreshold == 0 {
		normalized.Heartbeat.MissThreshold = defaultHeartbeatMissThreshold
	}

	return normalized, nil
}

/*
 * options.go: Go Client API configuration and zero-value normalization.
 * - Keeps heartbeat active by default through HeartbeatOptions.Disabled.
 * - Applies the contract defaults for request timeout and buffered unsolicited messages.
 * - Rejects invalid configuration before endpoint derivation or transport access.
 */
