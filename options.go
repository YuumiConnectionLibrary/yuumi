package yuumi

import "time"

type HeartbeatOptions struct {
	Interval      time.Duration
	MissThreshold int
	Disabled      bool
}

type Config struct {
	EndpointName string
	Token        Token
	Listen       ListenOptions
}

type ListenOptions struct {
	Heartbeat            HeartbeatOptions
	RequestTimeout       time.Duration
	MessageBuffer        int
	CallbackBuffer       int
	ExpectedEnginePID    *uint32
	SupportedEncodings   []Encoding
	DisabledCapabilities Capabilities
}

type normalizedConfig struct {
	Config
	encodingMask Encoding
	capabilities Capabilities
}

const (
	defaultHeartbeatInterval      = 30 * time.Second
	defaultHeartbeatMissThreshold = 3
	defaultRequestTimeout         = 30 * time.Second
	defaultMessageBuffer          = 64
	defaultCallbackBuffer         = 64
	defaultFragmentTimeout        = 15 * time.Second
	defaultFragmentLimit          = 16
	defaultWriteBuffer            = 64
)

func normalizeConfig(cfg Config) (normalizedConfig, error) {
	if cfg.Listen.RequestTimeout < 0 {
		return normalizedConfig{}, &ConfigurationError{Field: "Listen.RequestTimeout", Message: "must not be negative"}
	}
	if cfg.Listen.MessageBuffer < 0 {
		return normalizedConfig{}, &ConfigurationError{Field: "Listen.MessageBuffer", Message: "must not be negative"}
	}
	if cfg.Listen.CallbackBuffer < 0 {
		return normalizedConfig{}, &ConfigurationError{Field: "Listen.CallbackBuffer", Message: "must not be negative"}
	}
	if cfg.Listen.Heartbeat.Interval < 0 {
		return normalizedConfig{}, &ConfigurationError{Field: "Listen.Heartbeat.Interval", Message: "must not be negative"}
	}
	if cfg.Listen.Heartbeat.MissThreshold < 0 {
		return normalizedConfig{}, &ConfigurationError{Field: "Listen.Heartbeat.MissThreshold", Message: "must not be negative"}
	}
	if cfg.Listen.DisabledCapabilities&^CapabilityCorrelation != 0 {
		return normalizedConfig{}, &ConfigurationError{Field: "Listen.DisabledCapabilities", Message: "contains an unimplemented capability"}
	}

	encodings := cfg.Listen.SupportedEncodings
	encodingMask := Encoding(0)
	if encodings == nil {
		encodings = []Encoding{EncodingMsgPack, EncodingJSON}
	} else if len(encodings) == 0 {
		return normalizedConfig{}, &ConfigurationError{Field: "Listen.SupportedEncodings", Message: "must not be empty when provided"}
	}
	for _, encoding := range encodings {
		if encoding != EncodingJSON && encoding != EncodingMsgPack {
			return normalizedConfig{}, &ConfigurationError{Field: "Listen.SupportedEncodings", Message: "contains an unknown encoding"}
		}
		if encodingMask&encoding != 0 {
			return normalizedConfig{}, &ConfigurationError{Field: "Listen.SupportedEncodings", Message: "contains a duplicate encoding"}
		}
		encodingMask |= encoding
	}

	copyCfg := cfg
	copyCfg.Listen.SupportedEncodings = append([]Encoding(nil), encodings...)
	if cfg.Listen.ExpectedEnginePID != nil {
		pid := *cfg.Listen.ExpectedEnginePID
		copyCfg.Listen.ExpectedEnginePID = &pid
	}
	if copyCfg.Listen.RequestTimeout == 0 {
		copyCfg.Listen.RequestTimeout = defaultRequestTimeout
	}
	if copyCfg.Listen.MessageBuffer == 0 {
		copyCfg.Listen.MessageBuffer = defaultMessageBuffer
	}
	if copyCfg.Listen.CallbackBuffer == 0 {
		copyCfg.Listen.CallbackBuffer = defaultCallbackBuffer
	}
	if copyCfg.Listen.Heartbeat.Interval == 0 {
		copyCfg.Listen.Heartbeat.Interval = defaultHeartbeatInterval
	}
	if copyCfg.Listen.Heartbeat.MissThreshold == 0 {
		copyCfg.Listen.Heartbeat.MissThreshold = defaultHeartbeatMissThreshold
	}

	return normalizedConfig{
		Config:       copyCfg,
		encodingMask: encodingMask,
		capabilities: CapabilityCorrelation &^ copyCfg.Listen.DisabledCapabilities,
	}, nil
}

/*
 * options.go: Frozen Go listener configuration and zero-value normalization.
 * - Copies caller-owned slices and pointers so construction freezes the effective configuration.
 * - Defaults heartbeat, request timeout, and both bounded application queues without enabled booleans.
 * - Converts encoding and capability choices into the exact masks advertised by the handshake.
 */
