package nvidia

import (
	"context"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/service/stt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestSegmentedWithDefaults(t *testing.T) {
	got := SegmentedSTTConfig{}.withSegmentedDefaults()
	if got.Server != defaultSTTServer {
		t.Errorf("Server = %q, want %q", got.Server, defaultSTTServer)
	}
	if got.Language != language.EnglishUS {
		t.Errorf("Language = %q, want %q", got.Language, language.EnglishUS)
	}
	if got.MaxAlternatives != 1 || got.AudioChannelCount != 1 {
		t.Errorf("alternatives/channels = %d/%d, want 1/1", got.MaxAlternatives, got.AudioChannelCount)
	}
	if got.Model != "parakeet-1.1b-rnnt-multilingual" || got.FunctionID != "71203149-d3b7-4460-8231-1be2543a1fca" {
		t.Errorf("model/function = %q/%q, want the hosted multilingual Parakeet", got.Model, got.FunctionID)
	}
}

// TestSegmentedDeploymentIsDefaultedAsAPair checks naming either half of the
// deployment keeps the other from being defaulted, as passing a model and
// function map of one's own does.
func TestSegmentedDeploymentIsDefaultedAsAPair(t *testing.T) {
	if got := (SegmentedSTTConfig{Model: "local"}).withSegmentedDefaults(); got.FunctionID != "" {
		t.Errorf("FunctionID = %q, want none beside a model of one's own", got.FunctionID)
	}
	if got := (SegmentedSTTConfig{FunctionID: "f"}).withSegmentedDefaults(); got.Model != "" {
		t.Errorf("Model = %q, want none beside a function of one's own", got.Model)
	}
}

func TestNewSegmentedSTTName(t *testing.T) {
	// processor.New appends a per-instance counter.
	if name := NewSegmentedSTT(SegmentedSTTConfig{}).Name(); !strings.HasPrefix(name, "NvidiaSegmentedSTT") {
		t.Errorf("service name = %q, want the NvidiaSegmentedSTT label", name)
	}
}

// fakeBatchASR is an in-process Riva server answering the batch RPC. It records
// the request and returns a transcript split across two results, as Riva does
// for longer audio.
type fakeBatchASR struct {
	rivapb.UnimplementedRivaSpeechRecognitionServer
	requests chan *rivapb.RecognizeRequest
	md       chan metadata.MD
}

func (f *fakeBatchASR) Recognize(
	ctx context.Context, req *rivapb.RecognizeRequest,
) (*rivapb.RecognizeResponse, error) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		select {
		case f.md <- md:
		default:
		}
	}
	f.requests <- req
	return &rivapb.RecognizeResponse{Results: []*rivapb.SpeechRecognitionResult{
		{Alternatives: []*rivapb.SpeechRecognitionAlternative{{Transcript: "hello"}}},
		{Alternatives: []*rivapb.SpeechRecognitionAlternative{{Transcript: "there"}}},
		{}, // a result with no alternatives is skipped
	}}, nil
}

// startFakeBatchASR serves fakeBatchASR on a loopback port.
func startFakeBatchASR(t *testing.T) (*fakeBatchASR, string) {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	fake := &fakeBatchASR{
		requests: make(chan *rivapb.RecognizeRequest, 4),
		md:       make(chan metadata.MD, 1),
	}
	rivapb.RegisterRivaSpeechRecognitionServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return fake, lis.Addr().String()
}

// segmentTranscripts runs one utterance through tr, as the service does, and
// returns the text of the transcripts it yielded.
func segmentTranscripts(t *testing.T, tr *segmentedTranscriber, audio []byte) []string {
	t.Helper()
	svc := stt.NewSegmentRunner("NvidiaSegmentedSTT", tr, 16000)
	tr.svc = svc
	var texts []string
	for f := range svc.RunSTT()(context.Background(), audio, 16000) {
		switch f := f.(type) {
		case *frames.TranscriptionFrame:
			texts = append(texts, f.Text)
		case *frames.ErrorFrame:
			t.Fatalf("the utterance failed: %v", f.Err)
		}
	}
	return texts
}

// transcriptOf is the first transcript of a response, or "".
func transcriptOf(resp *rivapb.RecognizeResponse) string {
	for _, r := range resp.GetResults() {
		if alts := r.GetAlternatives(); len(alts) > 0 {
			return alts[0].GetTranscript()
		}
	}
	return ""
}

// TestSegmentedTranscribe checks one utterance goes out as a single batch
// request, and each result the server splits it into is a transcript.
func TestSegmentedTranscribe(t *testing.T) {
	fake, addr := startFakeBatchASR(t)
	no := false
	tr := newSegmentedTranscriber(SegmentedSTTConfig{
		Server:   addr,
		UseSSL:   &no,
		APIKey:   "test-key",
		Language: language.German,
		Model:    "canary",
	}.withSegmentedDefaults())
	t.Cleanup(func() { _ = tr.Close() })

	if texts := segmentTranscripts(t, tr, []byte{1, 2, 3, 4}); !slices.Equal(texts, []string{"hello", "there"}) {
		t.Errorf("transcripts = %q, want one per result", texts)
	}

	req := <-fake.requests
	if string(req.GetAudio()) != "\x01\x02\x03\x04" {
		t.Errorf("audio = %q, want the whole segment", req.GetAudio())
	}
	cfg := req.GetConfig()
	if cfg.GetEncoding() != rivapb.AudioEncoding_LINEAR_PCM {
		t.Errorf("encoding = %v, want LINEAR_PCM", cfg.GetEncoding())
	}
	if cfg.GetSampleRateHertz() != 16000 {
		t.Errorf("sample rate = %d, want 16000", cfg.GetSampleRateHertz())
	}
	if cfg.GetLanguageCode() != "de-DE" {
		t.Errorf("language = %q, want de-DE", cfg.GetLanguageCode())
	}
	if cfg.GetModel() != "canary" {
		t.Errorf("model = %q, want canary", cfg.GetModel())
	}
	// Punctuation is on and verbatim transcripts off unless asked for, so
	// numbers and dates come back normalized.
	if !cfg.GetEnableAutomaticPunctuation() || cfg.GetVerbatimTranscripts() {
		t.Errorf("punctuation/verbatim defaults not applied: %+v", cfg)
	}

	md := <-fake.md
	if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer test-key" {
		t.Errorf("authorization = %v, want the Bearer key", got)
	}
}

// TestSegmentedLocalNIMOmitsCredentials checks an unauthenticated local
// deployment sends neither credential header.
func TestSegmentedLocalNIMOmitsCredentials(t *testing.T) {
	fake, addr := startFakeBatchASR(t)
	no := false
	tr := newSegmentedTranscriber(SegmentedSTTConfig{
		Server: addr,
		UseSSL: &no,
		Model:  "parakeet-ctc-1.1b-asr",
	}.withSegmentedDefaults())
	t.Cleanup(func() { _ = tr.Close() })

	if _, err := tr.recognize(context.Background(), []byte{1}, 16000); err != nil {
		t.Fatalf("recognize: %v", err)
	}
	<-fake.requests

	md := <-fake.md
	if got := md.Get("function-id"); len(got) != 0 {
		t.Errorf("function-id = %v, want it omitted for a local NIM", got)
	}
	if got := md.Get("authorization"); len(got) != 0 {
		t.Errorf("authorization = %v, want it omitted with no API key", got)
	}
}

// TestSegmentedCloseIsIdempotent checks tearing down twice is safe, since
// cleanup can run after an explicit close.
func TestSegmentedCloseIsIdempotent(t *testing.T) {
	_, addr := startFakeBatchASR(t)
	no := false
	tr := newSegmentedTranscriber(SegmentedSTTConfig{Server: addr, UseSSL: &no}.withSegmentedDefaults())

	if _, err := tr.client(); err != nil {
		t.Fatalf("client: %v", err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
