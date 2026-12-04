package files_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/gojargo/jargo/files"
)

// saveAged saves contents and dates the file age seconds in the past, so the
// trimming order does not hang on the clock's resolution.
func saveAged(t *testing.T, s *files.LocalStorage, dir, name string, contents []byte, age int) string {
	t.Helper()
	url, err := s.Save(t.Context(), name, contents)
	if err != nil {
		t.Fatal(err)
	}
	when := time.Now().Add(-time.Duration(age) * time.Second)
	if err := os.Chtimes(filepath.Join(dir, url[len("jargo:"):]), when, when); err != nil {
		t.Fatal(err)
	}
	return url
}

func entries(t *testing.T, dir string) int {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	return len(es)
}

func notFound(t *testing.T, s *files.LocalStorage, url string) {
	t.Helper()
	if _, err := s.Load(t.Context(), url); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Load(%q) error = %v, want not found", url, err)
	}
}

func TestSaveThenLoadRoundtripsContents(t *testing.T) {
	s := files.NewLocalStorage(t.TempDir(), files.DefaultMaxFiles)
	id, err := s.Save(t.Context(), "report.pdf", []byte("contents"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.Load(t.Context(), id); err != nil || string(got) != "contents" {
		t.Errorf("Load = %q, %v", got, err)
	}
}

func TestSaveDoesNotLeakFilenameIntoID(t *testing.T) {
	s := files.NewLocalStorage(t.TempDir(), files.DefaultMaxFiles)
	id, err := s.Save(t.Context(), "../../etc/passwd", []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^jargo:[0-9a-f]{32}$`).MatchString(id) {
		t.Errorf("id = %q", id)
	}
}

func TestLoadMissingIDRaisesFileNotFound(t *testing.T) {
	notFound(t, files.NewLocalStorage(t.TempDir(), files.DefaultMaxFiles), "jargo:"+repeat("a", 32))
}

func TestLoadRejectsPathTraversalID(t *testing.T) {
	root := t.TempDir()
	uploads := filepath.Join(root, "uploads")
	if err := os.Mkdir(uploads, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "secret.txt"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	notFound(t, files.NewLocalStorage(uploads, files.DefaultMaxFiles), "../secret.txt")
}

func TestLoadRejectsAbsolutePathID(t *testing.T) {
	notFound(t, files.NewLocalStorage(t.TempDir(), files.DefaultMaxFiles), "/etc/passwd")
}

func TestDeleteRemovesSavedFile(t *testing.T) {
	s := files.NewLocalStorage(t.TempDir(), files.DefaultMaxFiles)
	id, err := s.Save(t.Context(), "report.pdf", []byte("contents"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	notFound(t, s, id)
}

func TestDeleteMissingIDIsANoop(t *testing.T) {
	s := files.NewLocalStorage(t.TempDir(), files.DefaultMaxFiles)
	if err := s.Delete(t.Context(), repeat("a", 32)); err != nil {
		t.Error(err)
	}
}

func TestSaveTrimsOldestFileOnceOverMax(t *testing.T) {
	dir := t.TempDir()
	s := files.NewLocalStorage(dir, 2)
	first := saveAged(t, s, dir, "a.txt", []byte("1"), 30)
	saveAged(t, s, dir, "b.txt", []byte("2"), 20)
	saveAged(t, s, dir, "c.txt", []byte("3"), 10)

	notFound(t, s, first)
	if n := entries(t, dir); n != 2 {
		t.Errorf("files = %d, want 2", n)
	}
}

func TestTrimIgnoresFilesItDidNotSave(t *testing.T) {
	dir := t.TempDir()
	other := filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(other, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(other, time.Unix(0, 0), time.Unix(0, 0)); err != nil {
		t.Fatal(err)
	}
	s := files.NewLocalStorage(dir, 2)
	first := saveAged(t, s, dir, "a.txt", []byte("1"), 30)
	second := saveAged(t, s, dir, "b.txt", []byte("2"), 20)

	if _, err := os.Stat(other); err != nil {
		t.Fatal("the file the storage did not save was trimmed")
	}
	for url, want := range map[string]string{first: "1", second: "2"} {
		if got, err := s.Load(t.Context(), url); err != nil || string(got) != want {
			t.Errorf("Load(%q) = %q, %v", url, got, err)
		}
	}

	saveAged(t, s, dir, "c.txt", []byte("3"), 10)

	if _, err := os.Stat(other); err != nil {
		t.Error("the file the storage did not save was trimmed")
	}
	notFound(t, s, first)
}

func TestMaxFilesZeroDisablesTrimming(t *testing.T) {
	dir := t.TempDir()
	s := files.NewLocalStorage(dir, 0)
	for i := range 5 {
		if _, err := s.Save(t.Context(), strconv.Itoa(i)+".txt", []byte(strconv.Itoa(i))); err != nil {
			t.Fatal(err)
		}
	}
	if n := entries(t, dir); n != 5 {
		t.Errorf("files = %d, want 5", n)
	}
}

func repeat(s string, n int) string {
	out := ""
	for range n {
		out += s
	}
	return out
}
