package hfhub

import (
	"slices"
	"testing"
)

// The patterns match the files fnmatch matches.
func TestAPatternMatchesTheFilesFnmatchMatches(t *testing.T) {
	paths := []string{
		"tagger/17m/config.json", "tagger/17m/model.onnx", "tagger/32m/model.onnx", "tagger/17m/sub/x.bin",
		"reader/config.json", "a[.json", "tagger/17m/]x", "config.json", "tagger/17m",
	}
	for pattern, want := range map[string][]string{
		"tagger/17m/*": {"tagger/17m/config.json", "tagger/17m/model.onnx", "tagger/17m/sub/x.bin", "tagger/17m/]x"},
		"tagger/*": {
			"tagger/17m/config.json", "tagger/17m/model.onnx", "tagger/32m/model.onnx",
			"tagger/17m/sub/x.bin", "tagger/17m/]x", "tagger/17m",
		},
		"*.json":                  {"tagger/17m/config.json", "reader/config.json", "a[.json", "config.json"},
		"tagger/1?m/config.json":  {"tagger/17m/config.json"},
		"tagger/[13]*/model.onnx": {"tagger/17m/model.onnx", "tagger/32m/model.onnx"},
		"tagger/[!3]*/model.onnx": {"tagger/17m/model.onnx"},
		"a[.json":                 {"a[.json"},
		"tagger/17m/[]]x":         {"tagger/17m/]x"},
		"*/config.json":           {"tagger/17m/config.json", "reader/config.json"},
		"tagger/17m/":             {"tagger/17m/config.json", "tagger/17m/model.onnx", "tagger/17m/sub/x.bin", "tagger/17m/]x"},
	} {
		got, err := withMatching(nil, paths, []string{pattern})
		if err != nil {
			t.Fatalf("%q: %v", pattern, err)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%q matches %q, want %q", pattern, got, want)
		}
	}
}
