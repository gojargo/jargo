package runner

import (
	"cmp"
	"crypto/md5" //nolint:gosec // an ETag, not a security digest
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gojargo/jargo/internal/pytext"
)

// maxRanges is the most ranges a request may ask for before it is served
// whole.
const maxRanges = 100

// octetStream is the type of a download whose type is not known.
const octetStream = "application/octet-stream"

// resolveDownloadPath resolves filename inside folder, both canonical with
// every symbolic link followed, and refuses a path that is not the folder or
// inside it. An absolute filename stands for itself, so it is refused unless
// it lies inside the folder.
func resolveDownloadPath(folder, filename string) (string, bool) {
	base, err := pyRealpath(folder)
	if err != nil {
		return "", false
	}
	joined := filename
	if !strings.HasPrefix(filename, "/") {
		joined = base + "/" + filename
	}
	path, err := pyRealpath(joined)
	if err != nil {
		return "", false
	}
	if base != "/" && path != base && !strings.HasPrefix(path, base+"/") {
		return "", false
	}
	return path, true
}

// downloadFile serves GET /files/{filename}, a file from the downloads
// folder. A path leaving the folder is a 403, a path that does not exist a
// 404, and one that is not a regular file a 500.
func (s *server) downloadFile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeDetail(w, http.StatusMethodNotAllowed, "Method Not Allowed")
		return
	}
	filename := r.PathValue("filename")
	if s.args.DownloadsFolder == "" {
		slog.Warn("runner: download requested, but no downloads folder is set up", "file", filename)
		writeDetail(w, http.StatusNotFound, "Not Found")
		return
	}
	if strings.ContainsRune(filename, 0) {
		// A path with a NUL byte cannot be examined at all.
		internalServerError(w)
		return
	}
	path, ok := resolveDownloadPath(s.args.DownloadsFolder, filename)
	if !ok {
		writeDetail(w, http.StatusForbidden, "Access denied")
		return
	}
	if _, err := os.Stat(path); err != nil { //nolint:gosec // resolved inside the downloads folder
		writeDetail(w, http.StatusNotFound, "Not Found")
		return
	}
	serveFile(w, r, path)
}

// serveFile answers with the file at path as an attachment: its guessed type
// (application/octet-stream when none is known, with a UTF-8 charset for a
// text type), its size, modification time and an ETag derived from them,
// and the byte ranges the request asks for, if any.
func serveFile(w http.ResponseWriter, r *http.Request, path string) {
	mediaType, err := downloadType(path)
	if err != nil {
		slog.Error("runner: guess the type of a download", "err", err)
		internalServerError(w)
		return
	}
	name := path[strings.LastIndex(path, "/")+1:]
	info, err := os.Stat(path) //nolint:gosec // resolved inside the downloads folder
	if err != nil || !info.Mode().IsRegular() || !utf8.ValidString(name) {
		slog.Error("runner: download is not a file", "path", path)
		internalServerError(w)
		return
	}
	size := info.Size()
	lastModified, etag := setFileHeaders(w.Header(), info, mediaType, name)

	httpRange, hasRange := r.Header["Range"]
	ifRange, hasIfRange := r.Header["If-Range"]
	useRange := hasRange && (!hasIfRange || usesRange(ifRange[0], lastModified, etag))
	var ranges [][2]int64
	if useRange {
		var status int
		var body string
		ranges, status, body = parseRangeHeader(httpRange[0], size)
		if status != 0 {
			writeRangeError(w, status, body, size)
			return
		}
	}

	f, err := os.Open(path) //nolint:gosec // resolved inside the downloads folder
	if err != nil {
		// The response has started: the connection is dropped.
		w.WriteHeader(http.StatusOK)
		panic(http.ErrAbortHandler) //nolint:forbidigo // how a handler drops a started response
	}
	defer func() { _ = f.Close() }()
	switch len(ranges) {
	case 0:
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, f)
	case 1:
		start, end := ranges[0][0], ranges[0][1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, size))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.Copy(w, io.NewSectionReader(f, start, end-start))
	default:
		writeMultipleRanges(w, f, ranges, size, mediaType)
	}
}

// downloadType is the Content-Type of the file at path: its guessed type, or
// application/octet-stream when none is known, with a UTF-8 charset for a
// text type that names none.
func downloadType(path string) (string, error) {
	mediaType, err := guessMIMEType(path)
	if err != nil {
		return "", err
	}
	if mediaType == "" {
		mediaType = octetStream
	}
	if strings.HasPrefix(mediaType, "text/") && !strings.Contains(strings.ToLower(mediaType), "charset=") {
		mediaType += "; charset=utf-8"
	}
	return mediaType, nil
}

// setFileHeaders sets the headers of a file response and returns its
// validators: the modification time to the second, and an ETag derived from
// the modification time as a float of seconds and the size.
func setFileHeaders(h http.Header, info os.FileInfo, mediaType, name string) (lastModified, etag string) {
	h.Set("Content-Type", mediaType)
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Disposition", contentDisposition(name))
	size := strconv.FormatInt(info.Size(), 10)
	mtime := float64(info.ModTime().Unix()) + float64(float64(info.ModTime().Nanosecond())*1e-9)
	lastModified = info.ModTime().UTC().Format(http.TimeFormat)
	sum := md5.Sum([]byte(pytext.Float(mtime) + "-" + size)) //nolint:gosec // an ETag
	etag = `"` + hex.EncodeToString(sum[:]) + `"`
	h.Set("Content-Length", size)
	h.Set("Last-Modified", lastModified)
	h.Set("ETag", etag)
	return lastModified, etag
}

// usesRange reports whether an If-Range validator still matches the file, so
// the range it guards applies. A weak validator never does.
func usesRange(ifRange, lastModified, etag string) bool {
	if strings.HasPrefix(ifRange, "W/") {
		return false
	}
	return ifRange == lastModified || ifRange == etag
}

// contentDisposition names the attachment: quoted as it is when it needs no
// escaping, else percent-encoded as UTF-8.
func contentDisposition(name string) string {
	quoted := pyQuote(name)
	if quoted != name {
		return "attachment; filename*=utf-8''" + quoted
	}
	return `attachment; filename="` + name + `"`
}

// pyQuote percent-encodes s as urllib.parse.quote does with "/" safe: every
// UTF-8 byte but letters, digits and "_.-~/".
func pyQuote(s string) string {
	var b strings.Builder
	for i := range len(s) {
		c := s[i]
		if 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || strings.IndexByte("_.-~/", c) >= 0 {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// errRangeNotNumeric marks a range part that is not a number, which is
// ignored.
var errRangeNotNumeric = errors.New("range is not numeric")

// parseRangeHeader reads a Range header for a file of size bytes. It returns
// the ranges to serve, merged when they overlap, or none to serve the whole
// file; or, for a header it refuses, the status and body to answer with.
func parseRangeHeader(httpRange string, size int64) (ranges [][2]int64, status int, body string) {
	units, spec, ok := strings.Cut(httpRange, "=")
	if !ok {
		return nil, http.StatusBadRequest, "Malformed range header."
	}
	if pytext.Lower(pytext.Strip(units)) != "bytes" {
		return nil, http.StatusBadRequest, "Only support bytes range"
	}
	if strings.Count(spec, ",")+1 > maxRanges {
		return nil, 0, ""
	}
	bigSize := big.NewInt(size)
	spans := parseRanges(spec, bigSize)
	if len(spans) == 0 {
		return nil, http.StatusBadRequest, "Range header: range must be requested"
	}
	for _, sp := range spans {
		if sp.start.Sign() < 0 || sp.start.Cmp(bigSize) >= 0 {
			return nil, http.StatusRequestedRangeNotSatisfiable, ""
		}
	}
	for _, sp := range spans {
		if sp.start.Cmp(sp.end) >= 0 {
			return nil, http.StatusBadRequest, "Range header: start must be less than end"
		}
	}
	// Every start is now within the file and below its end, and every end at
	// most the size, so the bounds fit an int64.
	for _, sp := range spans {
		ranges = append(ranges, [2]int64{sp.start.Int64(), sp.end.Int64()})
	}
	if len(ranges) == 1 {
		return ranges, 0, ""
	}
	return mergeRanges(ranges), 0, ""
}

// span is a half-open byte range as a range part names it, not yet checked
// against the file.
type span struct{ start, end *big.Int }

// parseRanges reads the comma-separated parts of a byte range set, skipping
// a part that is empty, a lone "-", has no "-", or is not numeric.
func parseRanges(spec string, size *big.Int) []span {
	var spans []span
	for part := range strings.SplitSeq(spec, ",") {
		part = pytext.Strip(part)
		if part == "" || part == "-" || !strings.Contains(part, "-") {
			continue
		}
		startText, endText, _ := strings.Cut(part, "-")
		start, end, err := rangeBounds(pytext.Strip(startText), pytext.Strip(endText), size)
		if err != nil {
			continue
		}
		spans = append(spans, span{start, end})
	}
	return spans
}

// mergeRanges sorts ranges and merges those that overlap or touch.
func mergeRanges(ranges [][2]int64) [][2]int64 {
	slices.SortFunc(ranges, func(a, b [2]int64) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	})
	merged := [][2]int64{ranges[0]}
	for _, rg := range ranges[1:] {
		last := &merged[len(merged)-1]
		if rg[0] <= last[1] {
			last[1] = max(last[1], rg[1])
		} else {
			merged = append(merged, rg)
		}
	}
	return merged
}

// rangeBounds is the half-open span one range part names: "start-end",
// "start-" to the end, or "-suffix" for the last bytes. An end at or past the
// size is the size.
func rangeBounds(startText, endText string, size *big.Int) (start, end *big.Int, err error) {
	if startText != "" {
		s, ok := pytext.ParseInt(startText)
		if !ok {
			return nil, nil, errRangeNotNumeric
		}
		start = s
	} else {
		e, ok := pytext.ParseInt(endText)
		if !ok {
			return nil, nil, errRangeNotNumeric
		}
		start = new(big.Int).Sub(size, e)
		if start.Sign() < 0 {
			start.SetInt64(0)
		}
	}
	end = new(big.Int).Set(size)
	if startText != "" && endText != "" {
		e, ok := pytext.ParseInt(endText)
		if !ok {
			return nil, nil, errRangeNotNumeric
		}
		if e.Cmp(size) < 0 {
			end = e.Add(e, big.NewInt(1))
		}
	}
	return start, end, nil
}

// writeRangeError answers a refused Range header in plain text: 400 with
// the reason, or 416 naming the size.
func writeRangeError(w http.ResponseWriter, status int, body string, size int64) {
	h := w.Header()
	for _, k := range []string{"Accept-Ranges", "Content-Disposition", "Last-Modified", "ETag"} {
		h.Del(k)
	}
	if status == http.StatusRequestedRangeNotSatisfiable {
		h.Set("Content-Range", fmt.Sprintf("bytes */%d", size))
	}
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// writeMultipleRanges answers several ranges as multipart/byteranges, each
// part headed by the file's type and its range.
func writeMultipleRanges(w http.ResponseWriter, f *os.File, ranges [][2]int64, size int64, mediaType string) {
	var token [13]byte
	_, _ = rand.Read(token[:])
	boundary := hex.EncodeToString(token[:])
	header := func(start, end int64) string {
		return fmt.Sprintf("--%s\r\nContent-Type: %s\r\nContent-Range: bytes %d-%d/%d\r\n\r\n",
			boundary, mediaType, start, end-1, size)
	}
	length := int64(4 + len(boundary))
	for _, rg := range ranges {
		length += int64(len(header(rg[0], rg[1]))) + rg[1] - rg[0] + 2
	}
	w.Header().Set("Content-Type", "multipart/byteranges; boundary="+boundary)
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	w.WriteHeader(http.StatusPartialContent)
	for _, rg := range ranges {
		_, _ = io.WriteString(w, header(rg[0], rg[1]))
		if n, _ := io.Copy(w, io.NewSectionReader(f, rg[0], rg[1]-rg[0])); n < rg[1]-rg[0] {
			// The file is shorter than it was: the response cannot be finished.
			panic(http.ErrAbortHandler) //nolint:forbidigo // how a handler drops a started response
		}
		_, _ = io.WriteString(w, "\r\n")
	}
	_, _ = io.WriteString(w, "--"+boundary+"--")
}
