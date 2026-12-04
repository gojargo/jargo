// Package files resolves the file URLs in an LLM context into bytes the
// provider can consume, and stores the files clients upload to be referenced
// by URL later.
//
// A file reaches the context as a URL: jargo:<id> from an upload a Storage
// saved, gs:// or s3:// from cloud storage, or plain http(s). Whether that URL
// can be passed to the LLM provider as it is, or must first be fetched by this
// server and inlined as bytes, depends on the provider (each adapter declares
// what it can consume) and on who can reach the URL. A Resolver is the fetching
// half of that decision.
package files

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Storage is a storage backend for files uploaded by clients and referenced
// by URL later.
//
// It is the interface shared between whatever saves uploads and hands the
// resulting URL back to the client, and the Resolver of the LLM service, which
// loads the bytes back when the client references that URL. Passing the same
// storage to both means they agree on where uploads live, and a deployment can
// swap in a backend other than local disk by implementing it.
//
// The URL is the contract: Save returns one, callers pass it back unmodified,
// and each implementation mints whatever form it can later resolve: jargo:<id>
// for LocalStorage, or for example gs:// or s3:// for a cloud backend (which
// the LLM provider may then even fetch itself, without Load being involved at
// all).
type Storage interface {
	// Save stores a file and returns the URL later passed to Load or Delete.
	// filename is the original name, for backends that want to keep it (for
	// content-type sniffing, say); it should not be used to derive the URL.
	Save(ctx context.Context, filename string, contents []byte) (string, error)
	// Load returns the stored contents for fileURL, a URL Save returned. An
	// invalid URL, or one no longer stored, is reported with an error wrapping
	// fs.ErrNotExist.
	Load(ctx context.Context, fileURL string) ([]byte, error)
	// Delete removes the stored file for fileURL, if present.
	Delete(ctx context.Context, fileURL string) error
	// DeleteAfterLoad reports whether a file should be deleted once its bytes
	// have been consumed (loaded and inlined into the LLM context by a
	// Resolver, which then has no further use for the stored copy). It is safe
	// only when every URL the backend resolves is an upload it owns; a backend
	// whose URLs may point at shared data (arbitrary objects in a cloud bucket)
	// must report false, since reading a file into a conversation must not
	// destroy it.
	DeleteAfterLoad() bool
}

// DefaultMaxFiles is how many uploads a LocalStorage keeps unless told
// otherwise.
const DefaultMaxFiles = 10

// localURLPrefix is the scheme of the URLs LocalStorage mints.
const localURLPrefix = "jargo:"

// localURLSuffix is the random part of a LocalStorage URL, which is also the
// file's name on disk.
var localURLSuffix = regexp.MustCompile(`^[0-9a-f]{32}$`)

// LocalStorage is the default Storage: files on local disk, addressed as
// jargo:<hex>.
//
// It suits local development and single-process deployments. The jargo:
// scheme makes the URLs recognizable in logs and client payloads; the random
// hex suffix cannot be used for path traversal and does not leak the original
// filename.
type LocalStorage struct {
	folder   string
	maxFiles int
}

// NewLocalStorage stores files in folder, created on the first save if
// missing. It keeps the maxFiles most recent uploads, deleting the oldest (by
// modification time) beyond that; zero disables the trimming.
func NewLocalStorage(folder string, maxFiles int) *LocalStorage {
	return &LocalStorage{folder: folder, maxFiles: maxFiles}
}

// DeleteAfterLoad reports true: every jargo: URL is an upload this backend
// owns, so the file is removed once its bytes have been consumed into the LLM
// context.
func (s *LocalStorage) DeleteAfterLoad() bool { return true }

// Save writes contents to a new randomly named file and returns its jargo: URL.
func (s *LocalStorage) Save(_ context.Context, _ string, contents []byte) (string, error) {
	if err := os.MkdirAll(s.folder, 0o750); err != nil {
		return "", err
	}
	var id [16]byte
	_, _ = rand.Read(id[:])
	suffix := hex.EncodeToString(id[:])
	if err := os.WriteFile(filepath.Join(s.folder, suffix), contents, 0o600); err != nil {
		return "", err
	}
	s.trim()
	return localURLPrefix + suffix, nil
}

// Load reads and returns the contents stored under fileURL.
func (s *LocalStorage) Load(_ context.Context, fileURL string) ([]byte, error) {
	suffix, err := s.resolveSuffix(fileURL)
	if err != nil {
		return nil, err
	}
	// The suffix is validated as 32 hex digits, so it names a file in folder.
	return os.ReadFile(filepath.Join(s.folder, suffix)) //nolint:gosec // see above
}

// Delete deletes the file stored under fileURL, if it exists. A failure to
// remove it is logged.
func (s *LocalStorage) Delete(_ context.Context, fileURL string) error {
	suffix, err := s.resolveSuffix(fileURL)
	if err != nil {
		return nil //nolint:nilerr // an invalid URL names nothing stored, so there is nothing to delete
	}
	// A missing file is fine: a consumed upload (DeleteAfterLoad) may be
	// deleted again by session-end cleanup.
	if err := os.Remove(filepath.Join(s.folder, suffix)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Warn(fmt.Sprintf("Failed to remove uploaded file %s: %v", fileURL, err))
	}
	return nil
}

// resolveSuffix validates fileURL and returns the on-disk filename it maps to.
func (s *LocalStorage) resolveSuffix(fileURL string) (string, error) {
	suffix := strings.TrimPrefix(fileURL, localURLPrefix)
	if !localURLSuffix.MatchString(suffix) {
		return "", fmt.Errorf("%s: %w", fileURL, fs.ErrNotExist)
	}
	return suffix, nil
}

// trim keeps only the maxFiles most recent uploads, deleting the oldest by
// modification time. Only files named like uploads count, so other files in the
// folder are never trimmed.
func (s *LocalStorage) trim() {
	if s.maxFiles <= 0 {
		return
	}
	entries, err := os.ReadDir(s.folder)
	if err != nil {
		slog.Warn(fmt.Sprintf("Failed to list uploads folder %s: %v", s.folder, err))
		return
	}
	type upload struct {
		name    string
		modTime time.Time
	}
	var uploads []upload
	for _, e := range entries {
		if !e.Type().IsRegular() || !localURLSuffix.MatchString(e.Name()) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			slog.Warn(fmt.Sprintf("Failed to list uploads folder %s: %v", s.folder, err))
			return
		}
		uploads = append(uploads, upload{e.Name(), info.ModTime()})
	}
	if len(uploads) <= s.maxFiles {
		return
	}
	slices.SortStableFunc(uploads, func(a, b upload) int { return a.modTime.Compare(b.modTime) })
	for _, u := range uploads[:len(uploads)-s.maxFiles] {
		path := filepath.Join(s.folder, u.name)
		if err := os.Remove(path); err != nil {
			slog.Warn(fmt.Sprintf("Failed to trim upload %s: %v", path, err))
			continue
		}
		slog.Debug(fmt.Sprintf("Trimmed upload %s from %s", u.name, s.folder))
	}
}
