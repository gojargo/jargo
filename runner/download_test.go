package runner

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// downloadsTree makes root/downloads and root/outside/secret.txt.
func downloadsTree(t *testing.T) (root, downloads string) {
	t.Helper()
	root = t.TempDir()
	downloads = filepath.Join(root, "downloads")
	if err := os.MkdirAll(filepath.Join(downloads, "nested"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "outside"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "outside", "secret.txt"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "secret.txt"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	return root, downloads
}

func TestResolveDownloadPathAllowsFilesInsideFolder(t *testing.T) {
	_, downloads := downloadsTree(t)
	file := filepath.Join(downloads, "nested", "recording.txt")
	if err := os.WriteFile(file, []byte("transcript"), 0o600); err != nil {
		t.Fatal(err)
	}
	want, _ := filepath.EvalSymlinks(file)
	if got, ok := resolveDownloadPath(downloads, "nested/recording.txt"); !ok || got != want {
		t.Fatalf("resolveDownloadPath = %q, %v, want %q", got, ok, want)
	}
}

func TestResolveDownloadPathBlocksParentTraversal(t *testing.T) {
	_, downloads := downloadsTree(t)
	if _, ok := resolveDownloadPath(downloads, "../secret.txt"); ok {
		t.Fatal("a path leaving the folder resolved")
	}
}

func TestResolveDownloadPathBlocksDecodedEncodedSlashes(t *testing.T) {
	_, downloads := downloadsTree(t)
	if _, ok := resolveDownloadPath(downloads, "../outside/secret.txt"); ok {
		t.Fatal("a path into a sibling folder resolved")
	}
}

func TestResolveDownloadPathBlocksAbsolutePaths(t *testing.T) {
	_, downloads := downloadsTree(t)
	if _, ok := resolveDownloadPath(downloads, "/etc/passwd"); ok {
		t.Fatal("an absolute path outside the folder resolved")
	}
}

func TestResolveDownloadPathBlocksSymlinkEscape(t *testing.T) {
	root, downloads := downloadsTree(t)
	if err := os.Symlink(filepath.Join(root, "outside"), filepath.Join(downloads, "linked")); err != nil {
		t.Skipf("unable to create symlink: %v", err)
	}
	if _, ok := resolveDownloadPath(downloads, "linked/secret.txt"); ok {
		t.Fatal("a symlink leaving the folder resolved")
	}
}

// An absolute path, or a symlink, that lands inside the folder is allowed.
func TestResolveDownloadPathAllowsAbsoluteAndLinkedPathsInsideFolder(t *testing.T) {
	_, downloads := downloadsTree(t)
	file := filepath.Join(downloads, "nested", "a.txt")
	if err := os.WriteFile(file, []byte("a"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("nested", filepath.Join(downloads, "inner")); err != nil {
		t.Skipf("unable to create symlink: %v", err)
	}
	want, _ := filepath.EvalSymlinks(file)
	for _, name := range []string{want, "inner/a.txt", "nested/../nested/./a.txt"} {
		if got, ok := resolveDownloadPath(downloads, name); !ok || got != want {
			t.Errorf("resolveDownloadPath(%q) = %q, %v, want %q", name, got, ok, want)
		}
	}
}

// A download is answered as a file response: its type with a charset for
// text, an attachment named plainly or percent-encoded, its size, and the
// validators.
func TestDownloadHeaders(t *testing.T) {
	_, downloads := downloadsTree(t)
	for name, content := range map[string]string{"a.txt": "hello", "data.unknownext": "x", "résumé.html": "<p>"} {
		if err := os.WriteFile(filepath.Join(downloads, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tr := newTestRunner(t, &Args{DownloadsFolder: downloads})
	for _, tc := range []struct{ path, contentType, disposition string }{
		{"a.txt", "text/plain; charset=utf-8", `attachment; filename="a.txt"`},
		{"data.unknownext", "application/octet-stream", `attachment; filename="data.unknownext"`},
		{"r%C3%A9sum%C3%A9.html", "text/html; charset=utf-8", "attachment; filename*=utf-8''r%C3%A9sum%C3%A9.html"},
	} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, tr.srv.URL+"/files/"+tc.path, nil)
		status, h, _ := send(t, req)
		if status != http.StatusOK || h.Get("Content-Type") != tc.contentType ||
			h.Get("Content-Disposition") != tc.disposition || h.Get("Accept-Ranges") != "bytes" ||
			!strings.HasPrefix(h.Get("ETag"), `"`) || h.Get("Last-Modified") == "" {
			t.Errorf("%s = %d %v", tc.path, status, h)
		}
	}
}

// A path that is not a regular file fails as the file response does, with a
// 500; a HEAD request is not routed.
func TestDownloadOfADirectoryIs500(t *testing.T) {
	_, downloads := downloadsTree(t)
	tr := newTestRunner(t, &Args{DownloadsFolder: downloads})
	if status, _ := tr.do(t, http.MethodGet, "/files/nested", nil); status != http.StatusInternalServerError {
		t.Fatalf("directory = %d, want 500", status)
	}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodHead, tr.srv.URL+"/files/nested", nil)
	if status, h, _ := send(t, req); status != http.StatusMethodNotAllowed || h.Get("Allow") != "GET" {
		t.Fatalf("HEAD = %d %v, want 405", status, h)
	}
}

// Byte ranges are served as single or multipart partial content, refused with
// 400 or 416 when malformed or out of range, and ignored when If-Range no
// longer matches.
func TestDownloadRanges(t *testing.T) {
	_, downloads := downloadsTree(t)
	if err := os.WriteFile(filepath.Join(downloads, "d.txt"), []byte("0123456789"), 0o600); err != nil {
		t.Fatal(err)
	}
	tr := newTestRunner(t, &Args{DownloadsFolder: downloads})
	get := func(header map[string]string) (int, http.Header, string) {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, tr.srv.URL+"/files/d.txt", nil)
		for k, v := range header {
			req.Header.Set(k, v)
		}
		status, h, body := send(t, req)
		return status, h, string(body)
	}

	status, h, body := get(map[string]string{"Range": "bytes=2-4"})
	if status != http.StatusPartialContent || body != "234" || h.Get("Content-Range") != "bytes 2-4/10" {
		t.Fatalf("single range = %d %v %q", status, h, body)
	}
	status, _, body = get(map[string]string{"Range": "bytes=-3"})
	if status != http.StatusPartialContent || body != "789" {
		t.Fatalf("suffix range = %d %q", status, body)
	}

	status, h, body = get(map[string]string{"Range": "bytes=6-8, 0-1, 1-2"})
	boundary, ok := strings.CutPrefix(h.Get("Content-Type"), "multipart/byteranges; boundary=")
	want := fmt.Sprintf("--%[1]s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Range: bytes 0-2/10\r\n\r\n012\r\n"+
		"--%[1]s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Range: bytes 6-8/10\r\n\r\n678\r\n--%[1]s--", boundary)
	if status != http.StatusPartialContent || !ok || len(boundary) != 26 || body != want ||
		h.Get("Content-Length") != fmt.Sprint(len(want)) {
		t.Fatalf("multiple ranges = %d %v %q", status, h, body)
	}

	for _, tc := range []struct {
		rng    string
		status int
		body   string
	}{
		{"bytes", http.StatusBadRequest, "Malformed range header."},
		{"items=0-1", http.StatusBadRequest, "Only support bytes range"},
		{"bytes=x-y", http.StatusBadRequest, "Range header: range must be requested"},
		{"bytes=5-2", http.StatusBadRequest, "Range header: start must be less than end"},
		{"bytes=10-", http.StatusRequestedRangeNotSatisfiable, ""},
	} {
		status, h, body := get(map[string]string{"Range": tc.rng})
		if status != tc.status || body != tc.body || h.Get("Content-Type") != "text/plain; charset=utf-8" {
			t.Errorf("Range %q = %d %q %v", tc.rng, status, body, h)
		}
		if tc.status == http.StatusRequestedRangeNotSatisfiable && h.Get("Content-Range") != "bytes */10" {
			t.Errorf("Range %q Content-Range = %q", tc.rng, h.Get("Content-Range"))
		}
	}

	_, whole, _ := get(nil)
	matching := map[string]string{"Range": "bytes=0-1", "If-Range": whole.Get("ETag")}
	if status, _, _ := get(matching); status != http.StatusPartialContent {
		t.Errorf("If-Range with the ETag = %d, want 206", status)
	}
	for _, ifRange := range []string{`"stale"`, "W/" + whole.Get("ETag")} {
		if status, _, body := get(map[string]string{"Range": "bytes=0-1", "If-Range": ifRange}); status != http.StatusOK ||
			body != "0123456789" {
			t.Errorf("If-Range %s = %d %q, want the whole file", ifRange, status, body)
		}
	}
	// No conditional request is answered with 304.
	if status, _, _ := get(map[string]string{"If-None-Match": whole.Get("ETag")}); status != http.StatusOK {
		t.Errorf("If-None-Match = %d, want 200", status)
	}
}
