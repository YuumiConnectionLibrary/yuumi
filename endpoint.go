package yuumi

import (
	"crypto/rand"
	"encoding/hex"
	"regexp"
)

type Token string

var (
	endpointNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$`)
	tokenPattern        = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

func GenerateToken() (Token, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return Token(hex.EncodeToString(raw)), nil
}

func resolveTransportAddress(name string, token Token) (string, error) {
	if !endpointNamePattern.MatchString(name) {
		return "", &ConfigurationError{Field: "name", Message: "must match [A-Za-z0-9][A-Za-z0-9_-]{0,31}"}
	}
	if !tokenPattern.MatchString(string(token)) {
		return "", &ConfigurationError{Field: "token", Message: "must contain exactly 32 lowercase hexadecimal characters"}
	}
	return platformTransportAddress("yuumi-" + name + "-" + string(token))
}

/*
 * endpoint.go: Token generation, endpoint validation, and canonical stem derivation.
 * - Generates 128-bit access tokens from crypto/rand and encodes them as lowercase hexadecimal.
 * - Rejects invalid names and tokens before any transport operation.
 * - Delegates only the platform prefix and Unix path-size check to build-tagged files.
 */
