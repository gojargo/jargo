package voice

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/internal/hfhub"
	"github.com/gojargo/jargo/internal/modelcache"
	"github.com/gojargo/jargo/internal/onnxrt"
)

const testRate = 16000

var (
	errNoSession = errors.New("no session")
	errNoNetwork = errors.New("no network")
	errStop      = errors.New("stop after the download")
)

func tones() []string { return []string{"positive", "neutral", "sad", "frustrated"} }

// testReading is what the fake model reads every clip as.
func testReading() Reading {
	return Reading{
		Tone: []Probability{{"positive", 0.1}, {"neutral", 0.2}, {"sad", 0.05}, {"frustrated", 0.65}},
		Values: map[string]float64{
			"sarcasm": 0.3, "laughter": 0.05, "sad": 0.02, "upset": 0.7, "arousal": 0.4321, "speech_rate": 3.14,
		},
	}
}

func outputs() []string {
	return []string{"tone", "sarcasm", "laughter", "sad", "upset", "arousal", "speech_rate"}
}

// fakeModel answers every clip with testReading, and remembers the clips it
// was given.
type fakeModel struct {
	tones   []string
	outputs []string
	err     error

	mu    sync.Mutex
	clips [][]byte
}

func newFakeModel() *fakeModel { return &fakeModel{tones: tones(), outputs: outputs()} }

func (m *fakeModel) Tones() []string           { return m.tones }
func (m *fakeModel) Outputs() []string         { return m.outputs }
func (m *fakeModel) SarcasmThreshold() float64 { return 0.066 }

func (m *fakeModel) Read(audio []byte) (Reading, error) {
	m.mu.Lock()
	m.clips = append(m.clips, audio)
	m.mu.Unlock()
	if m.err != nil {
		return Reading{}, m.err
	}
	return testReading(), nil
}

func (m *fakeModel) read() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.clips)
}

// pcm is secs seconds of a tone as 16-bit mono PCM, lifted off zero by offset.
func pcm(secs float64, rate int, hz, offset float64) []byte {
	n := int(secs * float64(rate))
	out := make([]byte, 2*n)
	for i := range n {
		wave := 0.3*math.Sin(2*math.Pi*hz*float64(i)/float64(rate)) + offset
		binary.LittleEndian.PutUint16(out[2*i:], uint16(int16(wave*32767)))
	}
	return out
}

func clip(secs float64, rate int) classifier.Audio {
	return classifier.Audio{Audio: pcm(secs, rate, 220, 0), SampleRate: rate}
}

// unshared makes each test load its own model, and opens models with download
// in place of the real one.
func unshared(t *testing.T, download func(revision string, variant Variant) (model, error)) {
	t.Helper()
	oldModels, oldDownload := models, downloadRelease
	t.Cleanup(func() { models, downloadRelease = oldModels, oldDownload })
	models = &modelcache.Cache[modelKey, model]{}
	downloadRelease = func(
		_ context.Context, revision string, variant Variant, _ Precision, _ int, _ string,
	) (model, error) {
		return download(revision, variant)
	}
}

// setUp is a classifier set up with m as its download.
func setUp(t *testing.T, m model) *Classifier {
	t.Helper()
	unshared(t, func(string, Variant) (model, error) { return m, nil })
	c, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func question(name string) classifier.Question { return questionOf(name) }

func TestTheQuestionsAreKnownBeforeTheModelLoads(t *testing.T) {
	c, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	questions := c.Questions()

	var names []string
	for _, q := range questions {
		names = append(names, q.Name)
	}
	want := []string{"tone", "sarcasm", "laughter", "sad", "arousal", "upset", "speech_rate"}
	if !slices.Equal(names, want) {
		t.Errorf("questions %q, want %q", names, want)
	}
	if got := toneQuestion().OptionNames(); !slices.Equal(got, tones()) {
		t.Errorf("tone options %q, want %q", got, tones())
	}
	if _, ok := question("sarcasm").(classifier.YesNoQuestion); !ok {
		t.Errorf("sarcasm is a %T, want a yes/no question", question("sarcasm"))
	}
	if _, ok := question("speech_rate").(classifier.ScoreQuestion); !ok {
		t.Errorf("speech_rate is a %T, want a score question", question("speech_rate"))
	}
}

func TestNothingIsAnsweredBeforeTheModelLoads(t *testing.T) {
	c, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := c.SarcasmThreshold(); !errors.Is(err, classifier.ErrClassifier) {
		t.Errorf("threshold err = %v, want a classifier error", err)
	}
	if _, err := c.Ask(t.Context(), nil, c.Questions(), clip(2, testRate)); !errors.Is(err, classifier.ErrClassifier) {
		t.Errorf("ask err = %v, want a classifier error", err)
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestEachQuestionIsAnsweredFromOneReadOfTheClip(t *testing.T) {
	m := newFakeModel()
	c := setUp(t, m)

	results, err := c.Ask(t.Context(), nil, c.Questions(), clip(2, testRate))
	if err != nil {
		t.Fatal(err)
	}

	if got := m.read(); len(got) != 1 || !slices.Equal(got[0], pcm(2, testRate, 220, 0)) {
		t.Errorf("read %d clips, want the one clip once", len(got))
	}
	wantTone := classifier.ChoiceResult{
		Choice: "frustrated", Confidence: 0.65,
		Probabilities: map[string]float64{"positive": 0.1, "neutral": 0.2, "sad": 0.05, "frustrated": 0.65},
	}
	if !reflect.DeepEqual(results["tone"], wantTone) {
		t.Errorf("tone = %+v, want %+v", results["tone"], wantTone)
	}
	for name, want := range map[string]float64{"sarcasm": 0.3, "laughter": 0.05, "sad": 0.02} {
		if got := results[name]; got != (classifier.YesNoResult{Probability: want}) {
			t.Errorf("%s = %+v, want a probability of %v", name, got, want)
		}
	}
	arousal, _ := results["arousal"].(classifier.ScoreResult)
	upset, _ := results["upset"].(classifier.ScoreResult)
	if !near(arousal.Score, 0.4321) || !near(upset.Score, 0.7) {
		t.Errorf("arousal %v and upset %v, want 0.4321 and 0.7", arousal.Score, upset.Score)
	}
	if p, err := upset.Probability("unmistakably"); err != nil || !near(p, 0.7) {
		t.Errorf("upset unmistakably = %v (%v), want 0.7", p, err)
	}
}

func TestASpeechRateSitsBetweenTheLevelsAroundIt(t *testing.T) {
	c := setUp(t, newFakeModel())
	rate, _ := question("speech_rate").(classifier.ScoreQuestion)

	results, err := c.Score(t.Context(), nil, []classifier.Named[classifier.ScoreQuestion]{{Name: "rate", Question: rate}},
		clip(2, testRate))
	if err != nil {
		t.Fatal(err)
	}

	r := results["rate"]
	if !near(r.Score, 3.14) {
		t.Errorf("score = %v, want 3.14", r.Score)
	}
	for level, want := range map[string]float64{"3 syllables per second": 0.86, "4 syllables per second": 0.14} {
		if p, err := r.Probability(level); err != nil || !near(p, want) {
			t.Errorf("%s = %v (%v), want %v", level, p, err, want)
		}
	}
	if !near(r.Confidence, 0.86) {
		t.Errorf("confidence = %v, want 0.86", r.Confidence)
	}
}

func TestAQuestionGoesByWhatItAsksNotItsName(t *testing.T) {
	c := setUp(t, newFakeModel())

	results, err := c.Ask(t.Context(), nil,
		[]classifier.Named[classifier.Question]{{Name: "sarcasm_voice", Question: question("sarcasm")}}, clip(2, testRate))
	if err != nil {
		t.Fatal(err)
	}

	want := map[string]classifier.Result{"sarcasm_voice": classifier.YesNoResult{Probability: 0.3}}
	if !reflect.DeepEqual(results, want) {
		t.Errorf("results %+v, want %+v", results, want)
	}
}

func TestAClipAtAnotherRateIsResampledForTheModel(t *testing.T) {
	m := newFakeModel()
	c := setUp(t, m)

	if _, err := c.Ask(t.Context(), nil, c.Questions(), clip(2, 48000)); err != nil {
		t.Fatal(err)
	}

	if got, want := len(m.read()[0]), 2*testRate*2; math.Abs(float64(got-want)) > testRate/50 {
		t.Errorf("the model heard %d bytes, want about %d", got, want)
	}
}

func TestAClipShorterOrLongerThanTheModelHearsIsRefused(t *testing.T) {
	for _, secs := range []float64{0.5, 9.0} {
		m := newFakeModel()
		c := setUp(t, m)

		if _, err := c.Ask(t.Context(), nil, c.Questions(), clip(secs, testRate)); !errors.Is(err, classifier.ErrClassifier) {
			t.Errorf("%v s: err = %v, want a classifier error", secs, err)
		}
		if len(m.read()) != 0 {
			t.Errorf("%v s: the clip was read", secs)
		}
	}
}

func TestItAnswersAboutExactlyOneClip(t *testing.T) {
	for _, n := range []int{0, 2} {
		m := newFakeModel()
		c := setUp(t, m)
		inputs := make([]classifier.Input, n)
		for i := range inputs {
			inputs[i] = clip(2, testRate)
		}

		if _, err := c.Ask(t.Context(), nil, c.Questions(), inputs...); !errors.Is(err, classifier.ErrClassifier) {
			t.Errorf("%d clips: err = %v, want a classifier error", n, err)
		}
		if len(m.read()) != 0 {
			t.Errorf("%d clips: a clip was read", n)
		}
	}
}

func TestAQuestionOfItsOwnMakingIsRefusedBeforeReading(t *testing.T) {
	m := newFakeModel()
	c := setUp(t, m)

	_, err := c.Ask(t.Context(), nil, []classifier.Named[classifier.Question]{
		{Name: "hurry", Question: classifier.YesNoQuestion{Instructions: "Is the user in a hurry?"}},
	}, clip(2, testRate))

	if !errors.Is(err, classifier.ErrClassifier) {
		t.Errorf("err = %v, want a classifier error", err)
	}
	if len(m.read()) != 0 {
		t.Error("the clip was read")
	}
}

func TestAQuestionTheModelHasNoOutputForIsRefusedBeforeReading(t *testing.T) {
	m := newFakeModel()
	m.outputs = slices.DeleteFunc(m.outputs, func(o string) bool { return o == "sad" })
	c := setUp(t, m)

	_, err := c.Ask(t.Context(), nil, []classifier.Named[classifier.Question]{{Name: "sad", Question: question("sad")}},
		clip(2, testRate))

	if !errors.Is(err, classifier.ErrClassifier) || !strings.Contains(err.Error(), "sad") {
		t.Errorf("err = %v, want a classifier error naming sad", err)
	}
	if len(m.read()) != 0 {
		t.Error("the clip was read")
	}
}

func TestAFailedReadIsAClassifierError(t *testing.T) {
	m := newFakeModel()
	m.err = errNoSession
	c := setUp(t, m)

	if _, err := c.Ask(t.Context(), nil, c.Questions(), clip(2, testRate)); !errors.Is(err, classifier.ErrClassifier) {
		t.Errorf("err = %v, want a classifier error", err)
	}
}

func TestAModelWithOtherTonesIsntSetUp(t *testing.T) {
	m := newFakeModel()
	m.tones = []string{"calm", "tense"}
	unshared(t, func(string, Variant) (model, error) { return m, nil })
	c, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}

	if err := c.Setup(t.Context()); !errors.Is(err, classifier.ErrClassifier) {
		t.Errorf("err = %v, want a classifier error", err)
	}
}

func TestAModelThatCantLoadFailsSetup(t *testing.T) {
	unshared(t, func(string, Variant) (model, error) { return nil, errNoNetwork })
	c, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}

	if err := c.Setup(t.Context()); !errors.Is(err, classifier.ErrClassifier) {
		t.Errorf("err = %v, want a classifier error", err)
	}
}

func TestTheSarcasmThresholdIsTheLoadedModels(t *testing.T) {
	c := setUp(t, newFakeModel())

	if got, err := c.SarcasmThreshold(); err != nil || got != 0.066 {
		t.Errorf("threshold = %v (%v), want 0.066", got, err)
	}
}

func TestClassifiersShareTheLoadedModelOfTheirVariant(t *testing.T) {
	var loads []Variant
	unshared(t, func(_ string, variant Variant) (model, error) {
		loads = append(loads, variant)
		return newFakeModel(), nil
	})
	for _, variant := range []Variant{Base, Base, Tiny} {
		c, err := New(Config{Variant: variant})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Setup(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	if want := []Variant{Base, Tiny}; !slices.Equal(loads, want) {
		t.Errorf("loads = %q, want %q", loads, want)
	}
}

func TestTheModelIsNamedByItsReleaseAndVariantOrItsFolder(t *testing.T) {
	dir := t.TempDir()
	for cfg, want := range map[Config]string{
		{Variant: Tiny, Revision: "rc9"}: "pipecat-ai/voice-reader@rc9/tiny",
		{ModelDir: dir}:                  dir,
	} {
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if got := c.Model(); got != want {
			t.Errorf("model = %q, want %q", got, want)
		}
	}
}

// testConfig is a release's config.json, changed by changes.
func testConfig(changes map[string]any) map[string]any {
	config := map[string]any{
		"window_secs": 8.0,
		"read_secs":   []float64{4.0, 6.0, 8.0},
		"sample_rate": testRate,
		"tones":       tones(),
		"outputs": json.RawMessage(`{
			"tone": {"kind": "distribution"},
			"sarcasm": {"kind": "chance", "threshold": 0.066},
			"laughter": {"kind": "chance"},
			"sad": {"kind": "chance"},
			"upset": {"kind": "level"},
			"arousal": {"kind": "level"},
			"speech_rate": {"kind": "rate"}
		}`),
	}
	maps.Copy(config, changes)
	return config
}

// fakeSession stands in for the ONNX session: it gives testReading in the
// order of outputs, and remembers the features it was run on.
type fakeSession struct {
	path     string
	features []onnxrt.Tensor
}

func (s *fakeSession) Run(inputs []onnxrt.Tensor) ([]onnxrt.Tensor, error) {
	s.features = append(s.features, inputs[0])
	r := testReading()
	tone := make([]float32, 0, len(r.Tone))
	for _, p := range r.Tone {
		tone = append(tone, float32(p.Probability))
	}
	out := []onnxrt.Tensor{onnxrt.Float32([]int64{1, int64(len(tone))}, tone)}
	for _, name := range outputs()[1:] {
		out = append(out, onnxrt.Float32([]int64{1}, []float32{float32(r.Values[name])}))
	}
	return out, nil
}

// testModel is a model loaded from a folder with testConfig changed by
// changes, and its session.
func testModel(t *testing.T, changes map[string]any) (*Model, *fakeSession, error) {
	t.Helper()
	dir := t.TempDir()
	raw, err := json.Marshal(testConfig(changes))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	fake := &fakeSession{}
	old := openSession
	t.Cleanup(func() { openSession = old })
	openSession = func(path string, _ []string, _ int) (session, error) {
		fake.path = path
		return fake, nil
	}
	m, err := LoadModel(dir, Int8, 2)
	return m, fake, err
}

func loaded(t *testing.T, changes map[string]any) (*Model, *fakeSession) {
	t.Helper()
	m, s, err := testModel(t, changes)
	if err != nil {
		t.Fatal(err)
	}
	return m, s
}

func TestTheModelNamesEachValueByItsOutput(t *testing.T) {
	m, s := loaded(t, nil)

	reading, err := m.Read(pcm(2, testRate, 220, 0))
	if err != nil {
		t.Fatal(err)
	}

	if filepath.Base(s.path) != "model.int8.onnx" {
		t.Errorf("opened %s, want model.int8.onnx", s.path)
	}
	if !slices.Equal(m.Tones(), tones()) || !slices.Equal(m.Outputs(), outputs()) {
		t.Errorf("tones %q and outputs %q", m.Tones(), m.Outputs())
	}
	want := testReading()
	for i, p := range reading.Tone {
		if p.Label != want.Tone[i].Label || math.Abs(p.Probability-want.Tone[i].Probability) > 1e-6 {
			t.Errorf("tone %d = %+v, want %+v", i, p, want.Tone[i])
		}
	}
	for name, v := range want.Values {
		if math.Abs(reading.Values[name]-v) > 1e-6 {
			t.Errorf("%s = %v, want %v", name, reading.Values[name], v)
		}
	}
}

func TestAClipIsReadInTheShortestLengthThatHoldsIt(t *testing.T) {
	for _, tt := range []struct {
		secs   float64
		frames int64
	}{{1.0, 400}, {4.0, 400}, {4.5, 600}, {6.5, 800}} {
		m, s := loaded(t, nil)

		if _, err := m.Read(pcm(tt.secs, testRate, 220, 0)); err != nil {
			t.Fatal(err)
		}

		if want := []int64{1, 80, tt.frames}; !slices.Equal(s.features[0].Shape, want) {
			t.Errorf("%v s is read as %v, want %v", tt.secs, s.features[0].Shape, want)
		}
	}
}

func TestAModelThatNamesNoLengthsReadsItsWholeWindow(t *testing.T) {
	m, s := loaded(t, map[string]any{"read_secs": nil})

	if _, err := m.Read(pcm(1, testRate, 220, 0)); err != nil {
		t.Fatal(err)
	}

	if want := []int64{1, 80, 800}; !slices.Equal(s.features[0].Shape, want) {
		t.Errorf("read as %v, want %v", s.features[0].Shape, want)
	}
}

func TestOnlyTheLast8SecondsOfAClipAreRead(t *testing.T) {
	m, s := loaded(t, nil)

	if _, err := m.Read(append(pcm(3, testRate, 660, 0), pcm(8, testRate, 220, 0)...)); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Read(pcm(8, testRate, 220, 0)); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(s.features[0].F32, s.features[1].F32) {
		t.Error("the start of a clip longer than 8 seconds was read")
	}
}

func TestAClipIsReadWithoutItsDCOffset(t *testing.T) {
	m, s := loaded(t, nil)

	if _, err := m.Read(pcm(2, testRate, 220, 0.05)); err != nil {
		t.Fatal(err)
	}

	// The silence after the clip's 200 frames stays at the features' floor.
	features := s.features[0]
	frames := int(features.Shape[2])
	floor := slices.Min(features.F32)
	for mel := range 80 {
		for f := 210; f < frames; f++ {
			if v := features.F32[mel*frames+f]; v != floor {
				t.Fatalf("feature [%d, %d] = %v, want the floor %v", mel, f, v, floor)
			}
		}
	}
}

func TestTheSarcasmThresholdComesFromTheModelsConfig(t *testing.T) {
	m, _ := loaded(t, nil)

	if got := m.SarcasmThreshold(); got != 0.066 {
		t.Errorf("threshold = %v, want 0.066", got)
	}
}

func TestAModelThePackageDoesntReadIsRefused(t *testing.T) {
	for _, changes := range []map[string]any{
		{"window_secs": 10.0},
		{"outputs": []string{"tone", "sarcasm", "laughter"}},
	} {
		if _, _, err := testModel(t, changes); !errors.Is(err, ErrModel) {
			t.Errorf("%v: err = %v, want ErrModel", changes, err)
		}
	}
}

// release stands in a release whose index names a folder for each variant,
// and returns what is asked of the Hub.
func release(t *testing.T) (asked *[]hfhub.Config, dir *string, root string) {
	t.Helper()
	root = t.TempDir()
	index := `{"variants": {"base": {"folder": "big"}, "tiny": {"folder": "small"}}}`
	if err := os.WriteFile(filepath.Join(root, "config.json"), []byte(index), 0o600); err != nil {
		t.Fatal(err)
	}
	asked, dir = &[]hfhub.Config{}, new(string)
	oldDownload, oldLoad := download, loadFolder
	t.Cleanup(func() { download, loadFolder = oldDownload, oldLoad })
	download = func(_ context.Context, cfg hfhub.Config) (string, error) {
		*asked = append(*asked, cfg)
		return root, nil
	}
	loadFolder = func(d string, _ Precision, _ int) (*Model, error) {
		*dir = d
		return nil, errStop
	}
	return asked, dir, root
}

func TestTheModelDownloadsItsFilesFromTheFolderTheReleaseNames(t *testing.T) {
	asked, dir, root := release(t)

	if _, err := DownloadModel(t.Context(), "rc9", Tiny, Int8, 2, ""); !errors.Is(err, errStop) {
		t.Fatalf("err = %v", err)
	}

	if len(*asked) != 2 {
		t.Fatalf("asked %+v, want the index then the folder", *asked)
	}
	index, files := (*asked)[0], (*asked)[1]
	if index.Repo != "pipecat-ai/voice-reader" || index.Revision != "rc9" ||
		!slices.Equal(index.Files, []string{"config.json"}) {
		t.Errorf("index asked as %+v", index)
	}
	if files.Repo != "pipecat-ai/voice-reader" || files.Revision != "rc9" || files.Files != nil ||
		!slices.Equal(files.AllowPatterns, []string{"small/config.json", "small/model.int8.onnx"}) {
		t.Errorf("files asked as %+v", files)
	}
	if want := filepath.Join(root, "small"); *dir != want {
		t.Errorf("loaded %q, want %q", *dir, want)
	}
}

func TestAVariantTheReleaseDoesntHaveIsRefused(t *testing.T) {
	release(t)

	_, err := DownloadModel(t.Context(), Revision, "huge", Int8, 2, "")

	if !errors.Is(err, ErrVariant) || !strings.Contains(err.Error(), "huge") {
		t.Errorf("err = %v, want ErrVariant naming huge", err)
	}
}

func TestAFolderOfYourOwnLoadsInPlaceOfADownload(t *testing.T) {
	unshared(t, func(string, Variant) (model, error) {
		t.Error("downloaded")
		return nil, errNoNetwork
	})
	dir := t.TempDir()
	raw, err := json.Marshal(testConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	old := openSession
	t.Cleanup(func() { openSession = old })
	openSession = func(string, []string, int) (session, error) { return &fakeSession{}, nil }
	c, err := New(Config{ModelDir: dir, Precision: FP32})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}

	results, err := c.Ask(t.Context(), nil,
		[]classifier.Named[classifier.Question]{{Name: "tone", Question: question("tone")}}, clip(2, testRate))
	if err != nil {
		t.Fatal(err)
	}

	if got, _ := results["tone"].(classifier.ChoiceResult); got.Choice != "frustrated" {
		t.Errorf("tone = %q, want frustrated", got.Choice)
	}
}
