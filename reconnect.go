package yuumi

import (
	"math"
	"math/rand"
	"time"
)

type ReconnectPolicy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

const (
	defaultReconnectInitialDelay = 100 * time.Millisecond
	defaultReconnectMaxDelay     = 2 * time.Second
	reconnectJitterPercent       = 0.10
)

func normalizeReconnectPolicy(policy ReconnectPolicy) (ReconnectPolicy, error) {
	if policy.MaxAttempts < 0 {
		return ReconnectPolicy{}, &ConfigurationError{Field: "Reconnect.MaxAttempts", Message: "must not be negative"}
	}
	if policy.InitialDelay < 0 {
		return ReconnectPolicy{}, &ConfigurationError{Field: "Reconnect.InitialDelay", Message: "must not be negative"}
	}
	if policy.MaxDelay < 0 {
		return ReconnectPolicy{}, &ConfigurationError{Field: "Reconnect.MaxDelay", Message: "must not be negative"}
	}
	if policy.MaxAttempts == 0 {
		if policy.InitialDelay != 0 || policy.MaxDelay != 0 {
			return ReconnectPolicy{}, &ConfigurationError{Field: "Reconnect", Message: "delays require MaxAttempts greater than zero"}
		}
		return policy, nil
	}
	if policy.InitialDelay == 0 {
		policy.InitialDelay = defaultReconnectInitialDelay
	}
	if policy.MaxDelay == 0 {
		policy.MaxDelay = defaultReconnectMaxDelay
	}
	if policy.MaxDelay < policy.InitialDelay {
		return ReconnectPolicy{}, &ConfigurationError{Field: "Reconnect.MaxDelay", Message: "must be at least InitialDelay"}
	}
	return policy, nil
}

func backoffDelay(attempt int, policy ReconnectPolicy, rng *rand.Rand) time.Duration {
	exponent := math.Pow(2, float64(attempt-1))
	delay := time.Duration(float64(policy.InitialDelay) * exponent)
	if delay > policy.MaxDelay {
		delay = policy.MaxDelay
	}

	multiplier := 1 - reconnectJitterPercent + rng.Float64()*(2*reconnectJitterPercent)
	return time.Duration(float64(delay) * multiplier)
}

/*
 * reconnect.go: Replacement-session retry policy.
 * - Preserves a zero value that disables reconnection after session loss.
 * - Validates explicit delays before transport access and applies bounded exponential backoff.
 * - Adds small jitter so several clients do not retry a shared engine in lockstep.
 */
