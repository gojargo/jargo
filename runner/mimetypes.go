package runner

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/gojargo/jargo/internal/pytext"
)

// The MIME type of a file served for download is guessed as Python's
// mimetypes.guess_type guesses it: from a table of standard types, which the
// mime.types files found on the host extend or override.

// mimeTypesFiles are the mime.types files read, in order, when they are
// regular files.
//
//nolint:gochecknoglobals // a fixed list
var mimeTypesFiles = []string{
	"/etc/mime.types",
	"/etc/httpd/mime.types",
	"/etc/httpd/conf/mime.types",
	"/etc/apache/mime.types",
	"/etc/apache2/mime.types",
	"/usr/local/etc/httpd/conf/mime.types",
	"/usr/local/lib/netscape/mime.types",
	"/usr/local/etc/httpd/conf/mime.types",
	"/usr/local/etc/mime.types",
}

// pySuffixMap maps the suffixes that stand for two to those two.
//
//nolint:gochecknoglobals,goconst // a fixed table
var pySuffixMap = map[string]string{
	".svgz": ".svg.gz",
	".tgz":  ".tar.gz",
	".taz":  ".tar.gz",
	".tz":   ".tar.gz",
	".tbz2": ".tar.bz2",
	".txz":  ".tar.xz",
}

// pyEncodingsMap maps compression suffixes, matched case-sensitively, to the
// encoding they name.
//
//nolint:gochecknoglobals // a fixed table
var pyEncodingsMap = map[string]string{
	".gz":  "gzip",
	".Z":   "compress",
	".bz2": "bzip2",
	".xz":  "xz",
	".br":  "br",
}

// mimeTypes is the table of standard types, once it has been read: the
// defaults, then each mime.types file in turn. A table that failed to read is
// read again at the next guess.
//
//nolint:gochecknoglobals // a process-wide table, read once
var mimeTypes struct {
	mu    sync.Mutex
	types map[string]string
}

// errMimeTypesNotUTF8 reports a mime.types file that is not UTF-8.
var errMimeTypesNotUTF8 = errors.New("runner: mime.types file is not UTF-8")

// guessMIMEType is the MIME type of the file at path, as
// mimetypes.guess_type(path) gives it, or "" when none is known. It fails
// when a mime.types file on the host cannot be read.
func guessMIMEType(path string) (string, error) {
	types, err := loadMIMETypes()
	if err != nil {
		return "", err
	}
	base, ext := pySplitext(path)
	for {
		double, ok := pySuffixMap[pytext.Lower(ext)]
		if !ok {
			break
		}
		base, ext = pySplitext(base + double)
	}
	if _, ok := pyEncodingsMap[ext]; ok {
		_, ext = pySplitext(base)
	}
	return types[pytext.Lower(ext)], nil
}

func loadMIMETypes() (map[string]string, error) {
	mimeTypes.mu.Lock()
	defer mimeTypes.mu.Unlock()
	if mimeTypes.types != nil {
		return mimeTypes.types, nil
	}
	types := maps.Clone(pyTypesMap)
	for _, name := range mimeTypesFiles {
		info, err := os.Stat(name)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if err := readMIMETypes(name, types); err != nil {
			return nil, err
		}
	}
	mimeTypes.types = types
	return types, nil
}

// readMIMETypes adds the types a mime.types file lists: on each line a type
// and the extensions it has, words separated by white space, with a word
// starting with "#" commenting out the rest of the line.
func readMIMETypes(name string, types map[string]string) error {
	data, err := os.ReadFile(name) //nolint:gosec // one of the fixed mime.types files
	if err != nil {
		return fmt.Errorf("runner: read %s: %w", name, err)
	}
	if !utf8.Valid(data) {
		return fmt.Errorf("%w: %s", errMimeTypesNotUTF8, name)
	}
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	text = strings.ReplaceAll(text, "\r", "\n")
	for line := range strings.SplitSeq(text, "\n") {
		words := pytext.Fields(line)
		for i, w := range words {
			if strings.HasPrefix(w, "#") {
				words = words[:i]
				break
			}
		}
		if len(words) == 0 {
			continue
		}
		for _, suffix := range words[1:] {
			types["."+suffix] = words[0]
		}
	}
	return nil
}

// pySplitext splits path into a root and an extension as os.path.splitext
// does: the extension is from the last dot of the last component, unless that
// component is all dots up to it, as in ".bashrc".
func pySplitext(path string) (root, ext string) {
	sep := strings.LastIndex(path, "/")
	dot := strings.LastIndex(path, ".")
	if dot > sep {
		for i := sep + 1; i < dot; i++ {
			if path[i] != '.' {
				return path[:dot], path[dot:]
			}
		}
	}
	return path, ""
}

// pyRealpath is the canonical form of path, as os.path.realpath(path)
// gives it: absolute, with "." and ".." resolved and every symbolic link that
// can be read replaced by its target. A part that cannot be examined, such as
// one that does not exist, is kept as it is written, and a symbolic link loop
// is left unresolved.
//
//nolint:cyclop // one loop over the parts of the path, as realpath walks them
func pyRealpath(path string) (string, error) {
	resolved := "/"
	if !strings.HasPrefix(path, "/") {
		cwd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		resolved = cwd
	}
	// rest is the stack of parts still to resolve, last part first. A link
	// marker records, once its target is resolved, what a link resolved to.
	type part struct {
		name string
		link string
	}
	var rest []part
	push := func(p string) {
		for _, name := range slices.Backward(strings.Split(p, "/")) {
			rest = append(rest, part{name: name})
		}
	}
	push(path)
	seen := map[string]*string{}
	for len(rest) > 0 {
		p := rest[len(rest)-1]
		rest = rest[:len(rest)-1]
		if p.link != "" {
			target := resolved
			seen[p.link] = &target
			continue
		}
		switch p.name {
		case "", ".":
			continue
		case "..":
			resolved = resolved[:strings.LastIndex(resolved, "/")]
			if resolved == "" {
				resolved = "/"
			}
			continue
		}
		next := resolved + "/" + p.name
		if resolved == "/" {
			next = "/" + p.name
		}
		info, err := os.Lstat(next)
		if err != nil || info.Mode()&fs.ModeSymlink == 0 {
			resolved = next
			continue
		}
		if target, ok := seen[next]; ok {
			if target != nil {
				resolved = *target
			} else {
				// A link loop: the link is kept as it is.
				resolved = next
			}
			continue
		}
		target, err := os.Readlink(next)
		if err != nil {
			resolved = next
			continue
		}
		if strings.HasPrefix(target, "/") {
			resolved = "/"
		}
		seen[next] = nil
		rest = append(rest, part{link: next})
		push(target)
	}
	return resolved, nil
}
