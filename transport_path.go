package yuumi

import (
	"os"
	"path/filepath"
)

const maxPipeNameLength = 64

func normalizePipeName(pipeName string) string {
	if len(pipeName) > maxPipeNameLength {
		return pipeName[:maxPipeNameLength]
	}
	return pipeName
}

func resolveTransportAddress(pipeName string) string {
	return filepath.Join(os.TempDir(), normalizePipeName(pipeName)+".sock")
}

/*
 * transport_path.go: Shared transport path normalization helpers.
 * - Caps pipe names to a safe maximum length.
 * - Resolves socket addresses using the OS temp directory for portability.
 */
