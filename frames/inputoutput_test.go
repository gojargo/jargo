package frames_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
)

// notTransportFrames are named after a transport side without being a frame
// that crosses it.
//
//nolint:gochecknoglobals // test table
var notTransportFrames = []string{
	"InputTransportStartAudioStreamingFrame",
	"OutputTransportReadyFrame",
}

// transportFrames holds one frame of every Input* and Output* frame type the
// package declares.
func transportFrames(t *testing.T) map[string]any {
	t.Helper()
	dtmf, err := frames.NewOutputDTMFFrame(frames.KeypadOne)
	if err != nil {
		t.Fatal(err)
	}
	dtmfUrgent, err := frames.NewOutputDTMFUrgentFrame(frames.KeypadOne)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]any{
		"InputAudioRawFrame":                frames.NewInputAudioRawFrame(nil, 16000, 1),
		"InputImageRawFrame":                frames.NewInputImageRawFrame(nil, 1, 1, "RGB"),
		"InputFileRawFrame":                 frames.NewInputFileRawFrame("", frames.FileSourceBytes, "", ""),
		"InputTextRawFrame":                 frames.NewInputTextRawFrame("hi"),
		"InputDTMFFrame":                    frames.NewInputDTMFFrame(frames.KeypadOne),
		"InputTransportMessageFrame":        frames.NewInputTransportMessageFrame(nil),
		"OutputAudioRawFrame":               frames.NewOutputAudioRawFrame(nil, 16000, 1),
		"OutputImageRawFrame":               frames.NewOutputImageRawFrame(nil, 1, 1, "RGB"),
		"OutputTransportMessageFrame":       frames.NewOutputTransportMessageFrame(nil),
		"OutputTransportMessageUrgentFrame": frames.NewOutputTransportMessageUrgentFrame(nil),
		"OutputDTMFFrame":                   dtmf,
		"OutputDTMFUrgentFrame":             dtmfUrgent,
	}
}

// declaredFrameTypes lists the struct types named *Frame the package declares.
func declaredFrameTypes(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var names []string
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.TYPE {
				continue
			}
			for _, spec := range gen.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok {
					continue
				}
				if _, isStruct := ts.Type.(*ast.StructType); isStruct && strings.HasSuffix(ts.Name.Name, "Frame") {
					names = append(names, ts.Name.Name)
				}
			}
		}
	}
	return names
}

// sideFrames returns the frame types whose name starts with prefix, each as a
// frame, failing for a declared type the table does not cover.
func sideFrames(t *testing.T, prefix string) map[string]any {
	t.Helper()
	table := transportFrames(t)
	side := map[string]any{}
	for _, name := range declaredFrameTypes(t) {
		if !strings.HasPrefix(name, prefix) || slices.Contains(notTransportFrames, name) {
			continue
		}
		f, ok := table[name]
		if !ok {
			t.Fatalf("%s is not in transportFrames", name)
		}
		side[name] = f
	}
	return side
}

func TestInputFramesAreMarkedAsInput(t *testing.T) {
	t.Parallel()
	var unmarked []string
	for name, f := range sideFrames(t, "Input") {
		if _, ok := f.(frames.InputFrame); !ok {
			unmarked = append(unmarked, name)
		}
	}
	if len(unmarked) > 0 {
		t.Errorf("not marked as InputFrame: %v", unmarked)
	}
}

func TestOutputFramesAreMarkedAsOutput(t *testing.T) {
	t.Parallel()
	var unmarked []string
	for name, f := range sideFrames(t, "Output") {
		if _, ok := f.(frames.OutputFrame); !ok {
			unmarked = append(unmarked, name)
		}
	}
	if len(unmarked) > 0 {
		t.Errorf("not marked as OutputFrame: %v", unmarked)
	}
}

func TestNoFrameIsBothInputAndOutput(t *testing.T) {
	t.Parallel()
	var both []string
	for name, f := range transportFrames(t) {
		_, in := f.(frames.InputFrame)
		_, out := f.(frames.OutputFrame)
		if in && out {
			both = append(both, name)
		}
	}
	if len(both) > 0 {
		t.Errorf("marked as both InputFrame and OutputFrame: %v", both)
	}
}
