package nvidia

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"google.golang.org/grpc"
)

// word is a word tagged with a speaker; 0 is a word the server did not tag.
func word(text string, speaker int32) *rivapb.WordInfo {
	return &rivapb.WordInfo{Word: text, SpeakerTag: speaker}
}

// result is a streaming result for transcript, with words.
func result(transcript string, final bool, words ...*rivapb.WordInfo) *rivapb.StreamingRecognitionResult {
	return &rivapb.StreamingRecognitionResult{
		Alternatives: []*rivapb.SpeechRecognitionAlternative{{Transcript: transcript, Words: words}},
		IsFinal:      final,
	}
}

// scriptedASR is a streaming Riva server that, on the first audio chunk,
// replies with each of its responses.
type scriptedASR struct {
	rivapb.UnimplementedRivaSpeechRecognitionServer
	responses []*rivapb.StreamingRecognizeResponse
}

func (f *scriptedASR) StreamingRecognize(stream rivapb.RivaSpeechRecognition_StreamingRecognizeServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	sent := false
	for {
		m, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if m.GetAudioContent() == nil || sent {
			continue
		}
		sent = true
		for _, r := range f.responses {
			if err := stream.Send(r); err != nil {
				return err
			}
		}
	}
}

// streamResults opens a stream against a server replying with responses, sends
// it audio, and reads n results.
func streamResults(t *testing.T, cfg STTConfig, n int, responses ...*rivapb.StreamingRecognizeResponse) []stt.Result {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	rivapb.RegisterRivaSpeechRecognitionServer(srv, &scriptedASR{responses: responses})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	no := false
	cfg.Server, cfg.UseSSL = lis.Addr().String(), &no
	s, err := newSTTConnector(cfg.withDefaults()).Connect(t.Context(), 16000)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Send([]byte{1, 2}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	var got []stt.Result
	for len(got) < n {
		rs, err := s.Recv()
		if err != nil {
			t.Fatalf("Recv after %d results: %v", len(got), err)
		}
		got = append(got, rs...)
	}
	return got
}

func response(results ...*rivapb.StreamingRecognitionResult) *rivapb.StreamingRecognizeResponse {
	return &rivapb.StreamingRecognizeResponse{Results: results}
}

// checkResults compares the results, each of which carries the recognition
// result it came from (every speaker run of a result, the same one).
func checkResults(t *testing.T, got, want []stt.Result) {
	t.Helper()
	got = slices.Clone(got)
	for i := range got {
		raw, ok := got[i].Raw.(*rivapb.StreamingRecognitionResult)
		if !ok || !strings.Contains(raw.GetAlternatives()[0].GetTranscript(), got[i].Text) {
			t.Errorf("result %d raw = %v, want the recognition result it came from", i, got[i].Raw)
		}
		got[i].Raw = nil
	}
	if !slices.Equal(got, want) {
		t.Errorf("results = %+v, want %+v", got, want)
	}
}

func TestDiarizationOffEmitsOneUnlabeledResult(t *testing.T) {
	got := streamResults(t, STTConfig{}, 1, response(result("Hi there", true, word("Hi", 1), word("there", 2))))

	checkResults(t, got, []stt.Result{{Text: "Hi there", Final: true, EndOfTurn: true}})
}

func TestTaggedFinalResultCarriesTheSpeaker(t *testing.T) {
	got := streamResults(t, STTConfig{SpeakerDiarization: true}, 1,
		response(result("Hi there", true, word("Hi", 2), word("there", 2))))

	checkResults(t, got, []stt.Result{{Text: "Hi there", Final: true, EndOfTurn: true, Speaker: "2"}})
}

// NVIDIA sends word information, and so speaker tags, only on final results.
func TestInterimResultsAreNotSplitBySpeaker(t *testing.T) {
	got := streamResults(t, STTConfig{SpeakerDiarization: true}, 1,
		response(result("Hi there", false, word("Hi", 1), word("there", 2))))

	checkResults(t, got, []stt.Result{{Text: "Hi there"}})
}

func TestMixedSpeakersEmitContiguousRuns(t *testing.T) {
	got := streamResults(t, STTConfig{SpeakerDiarization: true}, 3,
		response(result("Hi there hello again", true,
			word("Hi", 1), word("there", 1), word("hello", 2), word("again", 1))))

	checkResults(t, got, []stt.Result{
		{Text: "Hi there", Final: true, Speaker: "1", MoreRuns: true},
		{Text: "hello", Final: true, Speaker: "2", MoreRuns: true},
		{Text: "again", Final: true, EndOfTurn: true, Speaker: "1"},
	})
}

// Every final result in one response finalizes its own last run.
func TestEachResultInAResponseIsSplitAndFinalized(t *testing.T) {
	got := streamResults(t, STTConfig{SpeakerDiarization: true}, 3, response(
		result("Hi there", true, word("Hi", 1), word("there", 2)),
		result("Bye", true, word("Bye", 2)),
	))

	checkResults(t, got, []stt.Result{
		{Text: "Hi", Final: true, Speaker: "1", MoreRuns: true},
		{Text: "there", Final: true, EndOfTurn: true, Speaker: "2"},
		{Text: "Bye", Final: true, EndOfTurn: true, Speaker: "2"},
	})
}

// Splitting speaker runs keeps the punctuation and CJK text of each run.
func TestSpeakerRunsPreserveProviderText(t *testing.T) {
	for transcript, want := range map[string][]string{
		"Hi, hello!": {"Hi,", "hello!"},
		"你好世界":       {"你好", "世界"},
	} {
		words := []*rivapb.WordInfo{word("Hi", 1), word("hello", 2)}
		if transcript == "你好世界" {
			words = []*rivapb.WordInfo{word("你好", 1), word("世界", 2)}
		}
		got := streamResults(t, STTConfig{SpeakerDiarization: true}, 2, response(result(transcript, true, words...)))

		texts := []string{got[0].Text, got[1].Text}
		if !slices.Equal(texts, want) {
			t.Errorf("%q: runs = %q, want %q", transcript, texts, want)
		}
	}
}

// A result with an untagged word, no words, or words not found in its
// transcript is emitted whole, with no label.
func TestUnsplittableResultsAreEmittedWhole(t *testing.T) {
	for name, words := range map[string][]*rivapb.WordInfo{
		"an untagged word": {word("Hi", 1), word("there", 0)},
		"no words":         nil,
		"a word not found": {word("Hi", 1), word("missing", 2)},
	} {
		got := streamResults(t, STTConfig{SpeakerDiarization: true}, 1, response(result("Hi there", true, words...)))

		checkResults(t, got, []stt.Result{{Text: "Hi there", Final: true, EndOfTurn: true}})
		if t.Failed() {
			t.Logf("case: %s", name)
		}
	}
}

func TestRecognitionOptionsReachTheStreamConfiguration(t *testing.T) {
	score := 6.0
	live := newSTTSettings(STTConfig{
		BoostedLMWords: []string{"latte", "macchiato"}, BoostedLMScore: &score,
		SpeakerDiarization: true, MaxSpeakers: 3,
	}.withDefaults())

	rc := STTConfig{}.withDefaults()
	cfg := rc.streamingConfig(16000, live).GetStreamingConfig().GetConfig()

	contexts := cfg.GetSpeechContexts()
	if len(contexts) != 1 || !slices.Equal(contexts[0].GetPhrases(), []string{"latte", "macchiato"}) ||
		contexts[0].GetBoost() != 6 {
		t.Errorf("speech contexts = %v, want the boosted words at 6", contexts)
	}
	d := cfg.GetDiarizationConfig()
	if !d.GetEnableSpeakerDiarization() || d.GetMaxSpeakerCount() != 3 {
		t.Errorf("diarization = %v, want it on with 3 speakers", d)
	}
	// Diarization leaves the word time offsets as they were asked for.
	if cfg.GetEnableWordTimeOffsets() {
		t.Error("diarization turned the word time offsets on")
	}
}

func TestBoostedWordsDefaultToAScoreOf4(t *testing.T) {
	live := newSTTSettings(STTConfig{BoostedLMWords: []string{"latte"}}.withDefaults())
	rc := STTConfig{}.withDefaults()
	contexts := rc.streamingConfig(16000, live).GetStreamingConfig().GetConfig().GetSpeechContexts()
	if got := contexts[0].GetBoost(); got != 4 {
		t.Errorf("boost = %v, want 4", got)
	}
	none := newSTTSettings(STTConfig{}.withDefaults())
	if got := rc.streamingConfig(16000, none).GetStreamingConfig().GetConfig().GetSpeechContexts(); len(got) != 0 {
		t.Errorf("speech contexts = %v, want none without boosted words", got)
	}
}

// The stream reads its configuration once, so a change reopens it, once the
// user has stopped speaking; the speaker format is applied locally and needs
// none, unless a server setting changes with it.
func TestSettingsUpdateReopensTheStream(t *testing.T) {
	c := newSTTConnector(STTConfig{}.withDefaults())
	for name, tc := range map[string]struct {
		update *STTSettings
		reopen bool
	}{
		"server setting": {&STTSettings{ProfanityFilter: settings.Set(true)}, true},
		"speaker format": {&STTSettings{SpeakerFormat: settings.Set("{speaker}: {text}")}, false},
		"both": {&STTSettings{
			SpeakerFormat: settings.Set("[{speaker}] {text}"), WordTimeOffsets: settings.Set(true),
		}, true},
	} {
		changed, err := settings.Apply(c.live, tc.update)
		if err != nil {
			t.Fatal(err)
		}
		if reopen, _ := c.UpdateSettings(context.Background(), changed); reopen != tc.reopen {
			t.Errorf("%s: reopen = %v, want %v", name, reopen, tc.reopen)
		}
	}
}

func TestFormerMaxSpeakersNameSetsMaxSpeakers(t *testing.T) {
	for name, tc := range map[string]struct {
		values map[string]any
		want   int
	}{
		"former name alone":   {map[string]any{"diarization_max_speakers": 4}, 4},
		"max_speakers wins":   {map[string]any{"diarization_max_speakers": 4, "max_speakers": 2}, 2},
		"segmented former":    {map[string]any{"diarization_max_speakers": 5}, 5},
		"segmented max first": {map[string]any{"max_speakers": 6, "diarization_max_speakers": 1}, 6},
	} {
		if name[:9] == "segmented" {
			delta := &SegmentedSTTSettings{}
			if err := settings.FromMap(delta, tc.values); err != nil {
				t.Fatal(err)
			}
			if got := delta.MaxSpeakers.Or(0); got != tc.want {
				t.Errorf("%s: max_speakers = %d, want %d", name, got, tc.want)
			}
			continue
		}
		delta := &STTSettings{}
		if err := settings.FromMap(delta, tc.values); err != nil {
			t.Fatal(err)
		}
		if got := delta.MaxSpeakers.Or(0); got != tc.want {
			t.Errorf("%s: max_speakers = %d, want %d", name, got, tc.want)
		}
	}
}

// diarizedBatchASR answers every request with a diarized result.
type diarizedBatchASR struct {
	rivapb.UnimplementedRivaSpeechRecognitionServer
	requests chan *rivapb.RecognizeRequest
	words    []*rivapb.WordInfo
}

func (f *diarizedBatchASR) Recognize(
	_ context.Context, req *rivapb.RecognizeRequest,
) (*rivapb.RecognizeResponse, error) {
	f.requests <- req
	return &rivapb.RecognizeResponse{Results: []*rivapb.SpeechRecognitionResult{{
		Alternatives: []*rivapb.SpeechRecognitionAlternative{{Transcript: "Hi there hello", Words: f.words}},
	}}}, nil
}

func segmentedRun(t *testing.T, cfg SegmentedSTTConfig, words []*rivapb.WordInfo) (
	[]*frames.TranscriptionFrame, *rivapb.RecognitionConfig,
) {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	fake := &diarizedBatchASR{requests: make(chan *rivapb.RecognizeRequest, 1), words: words}
	rivapb.RegisterRivaSpeechRecognitionServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	no := false
	cfg.Server, cfg.UseSSL = lis.Addr().String(), &no
	svc := NewSegmentedSTT(cfg)
	var out []*frames.TranscriptionFrame
	for f := range svc.RunSTT()(t.Context(), []byte{1, 2}, 16000) {
		switch f := f.(type) {
		case *frames.TranscriptionFrame:
			out = append(out, f)
		case *frames.ErrorFrame:
			t.Fatalf("the utterance failed: %v", f.Err)
		}
	}
	return out, (<-fake.requests).GetConfig()
}

func TestSegmentedDiarizationReachesTheRecognitionConfig(t *testing.T) {
	_, cfg := segmentedRun(t, SegmentedSTTConfig{SpeakerDiarization: true, MaxSpeakers: 2}, nil)

	if d := cfg.GetDiarizationConfig(); !d.GetEnableSpeakerDiarization() || d.GetMaxSpeakerCount() != 2 {
		t.Errorf("diarization = %v, want it on with 2 speakers", d)
	}
}

func TestSegmentedDiarizedResultYieldsOneFramePerSpeakerRun(t *testing.T) {
	got, _ := segmentedRun(t, SegmentedSTTConfig{SpeakerDiarization: true, SpeakerFormat: "{speaker}: {text}"},
		[]*rivapb.WordInfo{word("Hi", 1), word("there", 1), word("hello", 2)})

	type row struct {
		label string
		text  string
	}
	var rows []row
	for _, f := range got {
		if f.Speaker == nil {
			t.Fatalf("%q carries no speaker", f.Text)
		}
		rows = append(rows, row{f.Speaker.Label, f.Text})
	}
	if want := []row{{"1", "1: Hi there"}, {"2", "2: hello"}}; !slices.Equal(rows, want) {
		t.Errorf("transcripts = %+v, want %+v", rows, want)
	}
}

func TestSegmentedResultWithoutWordsIsNotSplit(t *testing.T) {
	got, _ := segmentedRun(t, SegmentedSTTConfig{SpeakerDiarization: true}, nil)

	if len(got) != 1 || got[0].Text != "Hi there hello" || got[0].Speaker != nil {
		t.Errorf("transcripts = %+v, want the whole result unlabeled", got)
	}
}
