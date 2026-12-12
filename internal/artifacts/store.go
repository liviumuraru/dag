package artifacts

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// Store manages content-addressed blobs under <baseDir>/artifacts/sha256/<ab>/<hash>.
type Store struct {
	rootDir string
}

// NewStore creates a content-addressed artifact store rooted at <dataDir>/artifacts.
func NewStore(dataDir string) (*Store, error) {
	root := filepath.Join(dataDir, "artifacts", "sha256")
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("init artifact store: %w", err)
	}
	return &Store{rootDir: root}, nil
}

// BlobPath returns the filesystem path for a sha256 hash.
func (s *Store) BlobPath(hash string) (string, error) {
	h := strings.ToLower(strings.TrimSpace(hash))
	if len(h) != 64 || !isHex(h) {
		return "", fmt.Errorf("invalid sha256 artifact hash: %q", hash)
	}
	return filepath.Join(s.rootDir, h[:2], h), nil
}

// PutBytes stores bytes atomically and returns (sha256Hex, storageURI, size, error).
func (s *Store) PutBytes(data []byte) (string, string, int64, error) {
	sum := sha256.Sum256(data)
	hash := hex.EncodeToString(sum[:])
	dst, err := s.BlobPath(hash)
	if err != nil {
		return "", "", 0, err
	}
	if _, err := os.Stat(dst); err == nil {
		// Already exists (content-addressed deduplication)
		return hash, "file://" + filepath.ToSlash(dst), int64(len(data)), nil
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return "", "", 0, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-*")
	if err != nil {
		return "", "", 0, err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", "", 0, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", "", 0, err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(tmpPath)
		// Could be a benign race if another writer committed the identical blob
		if _, statErr := os.Stat(dst); statErr != nil {
			return "", "", 0, err
		}
	}
	return hash, "file://" + filepath.ToSlash(dst), int64(len(data)), nil
}

// PutFile reads a local file into the content-addressed store.
func (s *Store) PutFile(srcPath string) (string, string, int64, error) {
	data, err := os.ReadFile(srcPath)
	if err != nil {
		return "", "", 0, err
	}
	return s.PutBytes(data)
}

// GetBytes reads the raw bytes for a sha256 hash.
func (s *Store) GetBytes(hash string) ([]byte, error) {
	p, err := s.BlobPath(hash)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(p)
}

// Open returns a ReadCloser for streaming a stored artifact.
func (s *Store) Open(hash string) (io.ReadCloser, error) {
	p, err := s.BlobPath(hash)
	if err != nil {
		return nil, err
	}
	return os.Open(p)
}

// Exists checks whether a blob exists in the store.
func (s *Store) Exists(hash string) bool {
	p, err := s.BlobPath(hash)
	if err != nil {
		return false
	}
	_, err = os.Stat(p)
	return err == nil
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
