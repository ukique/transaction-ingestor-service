package utils

import (
	"errors"
	"os"
	"path/filepath"
)

// FindProjectRoot walks up from the current working directory until it finds
// a go.mod file and returns that directory. It is used to locate .env and
// config.yaml regardless of where the code runs from (e.g. go test runs in
// the package directory).
func FindProjectRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}

	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("go.mod not found: cannot locate project root")
		}
		dir = parent
	}
}
