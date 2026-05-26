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
