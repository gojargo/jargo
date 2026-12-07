package voice

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gojargo/jargo/internal/hfhub"
	"github.com/gojargo/jargo/internal/logmel"
	"github.com/gojargo/jargo/internal/onnxrt"
)

const (
	// Repo is the Hugging Face repository the voice reader model is released
	// in.
	Repo = "pipecat-ai/voice-reader"
	// Revision is the release downloaded by default.
	Revision = "rc6"

	// SampleRate is the rate of the audio the model hears: 16-bit mono PCM.
	SampleRate = logmel.SampleRate
	// Window is the most of a clip the model hears: its last 8 seconds.
	Window = 8 * time.Second

	windowSecs = 8.0
	// framesPerSec is the frames of the model's features a second.
	framesPerSec = SampleRate / logmel.Hop
)

// Variant is the model's size.
type Variant string

const (
	// Base reads tone and sadness best.
	Base Variant = "base"
	// Tiny costs about half the CPU.
	Tiny Variant = "tiny"
)

// Precision is the weights a model is loaded with.
type Precision string

const (
	// Int8 is the quantized weights, which read the same at a quarter of the
	// size.
	Int8 Precision = "int8"
	// FP32 is the weights in 32 bits.
	FP32 Precision = "fp32"
)

//nolint:gochecknoglobals // the file each precision is released as
var modelFiles = map[Precision]string{Int8: "model.int8.onnx", FP32: "model.onnx"}

var (
	// ErrPrecision is returned for a precision the model is not released in.
	ErrPrecision = errors.New("voice: unknown precision")
	// ErrModel is returned for a model folder this package does not read.
	ErrModel = errors.New("voice: a model this package doesn't read")
	// ErrVariant is returned for a variant the release does not have.
	ErrVariant = errors.New("voice: no such variant")

	errNotPCM    = errors.New("voice: not 16-bit PCM")
	errNotObject = errors.New("not a JSON object")
)

// Probability is one tone with how likely it is.
type Probability struct {
	Label       string
	Probability float64
}

// Reading is the model's values for one clip.
type Reading struct {
	// Tone is the probability of each tone, in the model's order of tones.
	Tone []Probability
	// Values is every other output, by its name.
	Values map[string]float64
}

// session runs the model on a clip's features. *onnxrt.Session implements it.
type session interface {
	Run(inputs []onnxrt.Tensor) ([]onnxrt.Tensor, error)
}

// openSession opens the ONNX file at path, whose outputs are named outputs. A
// variable so tests can stand a session in.
//
//nolint:gochecknoglobals // a seam for tests
var openSession = func(path string, outputs []string, threads int) (session, error) {
	weights, err := os.ReadFile(path) //nolint:gosec // the model's own folder
	if err != nil {
		return nil, err
	}
	return onnxrt.NewWithOptions(weights, []string{"input_features"}, outputs,
		onnxrt.Options{IntraOpThreads: threads})
}

// Model is the voice reader model, on the CPU.
//
// The model hears a clip of speech and gives one value for each of its
// outputs, which its config.json names. Each value leaves the model final,
// with its calibration applied.
type Model struct {
	outputs          []string
	tones            []string
	sarcasmThreshold float64
	// readFrames is the lengths the model reads, in frames of its features,
	// shortest first.
	readFrames []int
	session    session
}

// LoadModel loads the model from a folder holding its config.json and ONNX
// file, using threads CPU threads for one read. It fails with ErrModel on a
// folder that holds a model this package does not read.
func LoadModel(dir string, precision Precision, threads int) (*Model, error) {
	file, ok := modelFiles[precision]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrPrecision, precision)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "config.json")) //nolint:gosec // the model's own folder
	if err != nil {
		return nil, fmt.Errorf("voice: %w", err)
	}
	var config struct {
		WindowSecs *float64        `json:"window_secs"`
		ReadSecs   []float64       `json:"read_secs"`
		Tones      []string        `json:"tones"`
		Outputs    json.RawMessage `json:"outputs"`
	}
	if err = json.Unmarshal(raw, &config); err != nil {
		return nil, fmt.Errorf("voice: config.json: %w", err)
	}
	var outputs map[string]json.RawMessage
	if err = json.Unmarshal(config.Outputs, &outputs); err != nil || outputs == nil {
		return nil, fmt.Errorf("%w: %s: a release before rc4, whose values need calibrating", ErrModel, dir)
	}
	window := windowSecs
	if config.WindowSecs != nil {
		window = *config.WindowSecs
	}
	if window != windowSecs {
		return nil, fmt.Errorf("%w: %s: the model reads %ss windows, and its features are computed over %ss",
			ErrModel, dir, formatG(window), formatG(windowSecs))
	}
	m := &Model{tones: config.Tones, sarcasmThreshold: 0.5}
	if m.outputs, err = objectKeys(config.Outputs); err != nil {
		return nil, fmt.Errorf("voice: config.json: %w", err)
	}
	sarcasm, ok := outputs["sarcasm"]
	if !ok {
		return nil, fmt.Errorf("%w: %s: no sarcasm output", ErrModel, dir)
	}
	var calibration struct {
		Threshold *float64 `json:"threshold"`
	}
	if err = json.Unmarshal(sarcasm, &calibration); err != nil {
		return nil, fmt.Errorf("voice: config.json: %w", err)
	}
	if calibration.Threshold != nil {
		m.sarcasmThreshold = *calibration.Threshold
	}
	readSecs := config.ReadSecs
	if len(readSecs) == 0 {
		readSecs = []float64{windowSecs}
	}
	for _, secs := range readSecs {
		m.readFrames = append(m.readFrames, int(math.RoundToEven(secs*framesPerSec)))
	}
	slices.Sort(m.readFrames)
	if m.session, err = openSession(filepath.Join(dir, file), m.outputs, threads); err != nil {
		return nil, fmt.Errorf("voice: %w", err)
	}
	return m, nil
}

// DownloadModel loads a variant of the model's release from Hugging Face,
// downloading its files into cacheDir the first time. An empty cacheDir is
// Hugging Face's own cache. It fails with ErrVariant when the release has no
// such variant.
func DownloadModel(
	ctx context.Context, revision string, variant Variant, precision Precision, threads int, cacheDir string,
) (*Model, error) {
	file, ok := modelFiles[precision]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrPrecision, precision)
	}
	// The release's index names each variant's folder.
	root, err := download(ctx, hfhub.Config{
		Repo: Repo, Revision: revision, Files: []string{"config.json"}, CacheDir: cacheDir,
	})
	if err != nil {
		return nil, fmt.Errorf("voice: %w", err)
	}
	raw, err := os.ReadFile(filepath.Join(root, "config.json")) //nolint:gosec // the cache
	if err != nil {
		return nil, fmt.Errorf("voice: %w", err)
	}
	var index struct {
		Variants json.RawMessage `json:"variants"`
	}
	if err = json.Unmarshal(raw, &index); err != nil {
		return nil, fmt.Errorf("voice: config.json: %w", err)
	}
	var variants map[string]struct {
		Folder string `json:"folder"`
	}
	if err = json.Unmarshal(index.Variants, &variants); err != nil {
		return nil, fmt.Errorf("voice: config.json: %w", err)
	}
	v, ok := variants[string(variant)]
	if !ok {
		names, _ := objectKeys(index.Variants)
		return nil, fmt.Errorf("%w: %s@%s has no '%s' variant: one of %s",
			ErrVariant, Repo, revision, variant, strings.Join(names, ", "))
	}
	root, err = download(ctx, hfhub.Config{
		Repo: Repo, Revision: revision, CacheDir: cacheDir,
		AllowPatterns: []string{v.Folder + "/config.json", v.Folder + "/" + file},
	})
	if err != nil {
		return nil, fmt.Errorf("voice: %w", err)
	}
	return loadFolder(filepath.Join(root, filepath.FromSlash(v.Folder)), precision, threads)
}

//nolint:gochecknoglobals // seams for tests
var (
	// download fetches a release's files, and loadFolder opens a downloaded
	// folder. Variables so tests can see what is asked for.
	download   = hfhub.Download
	loadFolder = LoadModel
)

// Tones is the tones of voice the model tells apart.
func (m *Model) Tones() []string { return slices.Clone(m.tones) }

// Outputs is the names of the values the model gives for a clip.
func (m *Model) Outputs() []string { return slices.Clone(m.outputs) }

// SarcasmThreshold is the "sarcasm" value from which the model's release
// counts a turn as sarcastic.
func (m *Model) SarcasmThreshold() float64 { return m.sarcasmThreshold }

// Read reads one clip of speech, 16-bit mono PCM at 16 kHz, of which only the
// last 8 seconds are read. It gives one value per output: the probability of
// each tone, and every other output as a number.
func (m *Model) Read(audio []byte) (Reading, error) {
	if len(audio)%2 != 0 {
		return Reading{}, fmt.Errorf("%w: a clip of %d bytes", errNotPCM, len(audio))
	}
	window, heard := windowOf(audio)
	features := logmel.Features(window)
	frames := m.framesFor(heard)
	read := make([]float32, 0, logmel.Mels*frames)
	for mel := range logmel.Mels {
		read = append(read, features[mel*logmel.Frames:mel*logmel.Frames+frames]...)
	}
	results, err := m.session.Run([]onnxrt.Tensor{onnxrt.Float32([]int64{1, logmel.Mels, int64(frames)}, read)})
	if err != nil {
		return Reading{}, fmt.Errorf("voice: %w", err)
	}
	if len(results) != len(m.outputs) {
		return Reading{}, fmt.Errorf("%w: it gave %d values, want %d", ErrModel, len(results), len(m.outputs))
	}
	reading := Reading{Values: make(map[string]float64, len(m.outputs))}
	hasTone := false
	for i, name := range m.outputs {
		values := results[i].F32
		if name == "tone" {
			hasTone = true
			for j, tone := range m.tones {
				if j < len(values) {
					reading.Tone = append(reading.Tone, Probability{tone, float64(values[j])})
				}
			}
			continue
		}
		if len(values) == 0 {
			return Reading{}, fmt.Errorf("%w: it gave no %s value", ErrModel, name)
		}
		reading.Values[name] = float64(values[0])
	}
	if !hasTone {
		return Reading{}, fmt.Errorf("%w: no tone output", ErrModel)
	}
	return reading, nil
}

// windowOf is the window the model hears a clip in, and the samples of the
// clip it holds: the clip's last 8 seconds, followed by silence.
func windowOf(audio []byte) (window []float32, heard int) {
	samples := make([]float32, len(audio)/2)
	for i := range samples {
		samples[i] = float32(int16(binary.LittleEndian.Uint16(audio[2*i:]))) / 32768
	}
	window = make([]float32, logmel.Samples)
	samples = samples[max(len(samples)-len(window), 0):]
	if len(samples) > 0 {
		// The model was trained on speech followed by silence, so the clip goes
		// first. It goes without its own mean, so a microphone's DC offset
		// doesn't lift the silence after it off zero.
		mean := float32(meanOf(samples))
		for i, v := range samples {
			window[i] = v - mean
		}
	}
	return window, len(samples)
}

// framesFor is the frames of the features the model reads for a clip of
// samples: the shortest of its lengths that holds the clip, so a short clip
// costs a short read.
func (m *Model) framesFor(samples int) int {
	clipFrames := max((samples+logmel.Hop-1)/logmel.Hop, 1)
	for _, n := range m.readFrames {
		if clipFrames <= n {
			return n
		}
	}
	return m.readFrames[len(m.readFrames)-1]
}

// meanOf is the mean of the samples.
func meanOf(samples []float32) float64 {
	var sum float64
	for _, v := range samples {
		sum += float64(v)
	}
	return sum / float64(len(samples))
}

// formatG writes a number as %g writes it.
func formatG(v float64) string { return strconv.FormatFloat(v, 'g', 6, 64) }

// objectKeys is the keys of a JSON object, in the order they are written, each
// once.
func objectKeys(raw json.RawMessage) ([]string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, fmt.Errorf("%w: %s", errNotObject, raw)
	}
	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, _ := tok.(string)
		if !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return nil, err
		}
	}
	return keys, nil
}
