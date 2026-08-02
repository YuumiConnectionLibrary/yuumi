package yuumi

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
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
	if err := validateEndpoint(name, token); err != nil {
		return "", err
	}
	address, err := platformTransportAddress(name, token)
	if err != nil {
		return "", &ClientError{Kind: ErrorAddressDerivation, Phase: "construct", Message: "derive canonical endpoint address", Cause: err}
	}
	return address, nil
}

func validateEndpoint(name string, token Token) error {
	if !endpointNamePattern.MatchString(name) {
		return &ConfigurationError{Field: "EndpointName", Message: "must match [A-Za-z0-9][A-Za-z0-9_-]{0,31}"}
	}
	if !tokenPattern.MatchString(string(token)) {
		return &ConfigurationError{Field: "Token", Message: "must contain exactly 32 lowercase hexadecimal characters"}
	}
	return nil
}

func unixAddress(tempDir, name string, token Token, maxPathBytes int) (string, error) {
	digestInput := make([]byte, 0, len(name)+len(token)+7)
	digestInput = append(digestInput, "yuumi"...)
	digestInput = append(digestInput, 0)
	digestInput = append(digestInput, name...)
	digestInput = append(digestInput, 0)
	digestInput = append(digestInput, token...)
	digest := sha256.Sum256(digestInput)
	filename := "yuumi-" + hex.EncodeToString(digest[:])[:32] + ".sock"
	address := strings.TrimRight(tempDir, "/") + "/" + filename
	if len(address) > maxPathBytes {
		return "", &ConfigurationError{Field: "address", Message: "Unix socket pathname exceeds the platform byte limit"}
	}
	return address, nil
}

/*
 * endpoint.go: Token generation, validation, and canonical cross-SDK address input.
 * - Hashes the exact NUL-delimited endpoint name and token on Unix without rewriting either value.
 * - Counts Unix pathname bytes before transport access and composes exactly one slash after the OS temp path.
 * - Keeps the clear token only in the mandatory Windows Named Pipe address.
 */
