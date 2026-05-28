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

func selectReconnectPolicy(policies []ReconnectPolicy) (ReconnectPolicy, bool) {
	if len(policies) == 0 {
		return ReconnectPolicy{}, false
	}

	p := policies[0]
	if p.InitialDelay <= 0 {
		p.InitialDelay = defaultReconnectInitialDelay
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = defaultReconnectMaxDelay
	}
	if p.MaxDelay < p.InitialDelay {
		p.MaxDelay = p.InitialDelay
	}

	return p, true
}

func connectWithPolicy(pipeName string, policy ReconnectPolicy) (*Client, error) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	var lastErr error

	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		client, err := connectOnce(pipeName)
		if err == nil {
			return client, nil
		}
		lastErr = err

		if attempt == policy.MaxAttempts {
			break
		}

		time.Sleep(backoffDelay(attempt, policy, rng))
	}

	return nil, lastErr
}

func backoffDelay(attempt int, policy ReconnectPolicy, rng *rand.Rand) time.Duration {
	expFactor := math.Pow(2, float64(attempt-1))
	baseDelay := time.Duration(float64(policy.InitialDelay) * expFactor)
	if baseDelay > policy.MaxDelay {
		baseDelay = policy.MaxDelay
	}

	jitterMin := 1.0 - reconnectJitterPercent
	jitterRange := reconnectJitterPercent * 2
	jitterMultiplier := jitterMin + rng.Float64()*jitterRange

	delay := time.Duration(float64(baseDelay) * jitterMultiplier)
	if delay < 0 {
		return 0
	}
	return delay
}

/* creato: 2026-05-28 | reconnect | Fase 3 */
