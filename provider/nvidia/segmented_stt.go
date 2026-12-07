package nvidia

import (
	"context"
	"crypto/tls"
	"fmt"
	"iter"
	"strings"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// The hosted deployment the segmented service uses unless told otherwise:
// NVIDIA's multilingual Parakeet ASR. The function id identifies NVIDIA's
// hosted deployment of the model and changes when NVIDIA redeploys it. The
// current id is on
// https://build.nvidia.com/nvidia/parakeet-1_1b-rnnt-multilingual-asr/api
const (
	defaultSegmentedFunctionID = "71203149-d3b7-4460-8231-1be2543a1fca"
	defaultSegmentedModel      = "parakeet-1.1b-rnnt-multilingual"
)

// SegmentedSTTConfig configures the NVIDIA Riva batch speech-to-text service.
// It transcribes one complete utterance per call against Riva's offline models,
// so it needs a turn detector upstream to delimit each segment.
type SegmentedSTTConfig struct {
	// Server is the Riva gRPC endpoint; empty uses NVIDIA's hosted endpoint. For
	// a local NIM this is typically "localhost:50051".
	Server string
	// APIKey is the NVIDIA API key, sent as an "authorization: Bearer" header.
	// Required by the hosted endpoint; omit for an unauthenticated local NIM.
	APIKey string
	// FunctionID is the NVIDIA Cloud Function id, sent as a "function-id" header.
	// The hosted endpoint selects the model by it; a local NIM needs none. It
	// identifies one deployment of a model rather than the model itself, so it
	// changes whenever NVIDIA redeploys; the current one is on the model's page
	// under build.nvidia.com.
	//
	// FunctionID and Model name the deployment together. With both empty, the
	// service uses NVIDIA's hosted multilingual Parakeet ASR
	// (parakeet-1.1b-rnnt-multilingual); set either to use another model, such
	// as Model alone for a local NIM.
	FunctionID string
	// Model selects a served model by name (see FunctionID).
	Model string
	// Language of the audio, mapped to a Riva BCP-47 code; the zero value uses US
	// English.
	Language language.Language
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// UseSSL wraps the gRPC connection in TLS; nil defaults to true. Set to a
	// pointer to false for a plaintext local NIM.
	UseSSL *bool
	// AutomaticPunctuation adds punctuation to results; nil defaults to true.
	AutomaticPunctuation *bool
	// VerbatimTranscripts disables inverse text normalization; nil defaults to
	// false, so numbers and dates come back written the usual way.
	VerbatimTranscripts *bool
	// ProfanityFilter masks profanities in the transcript.
	ProfanityFilter bool
	// MaxAlternatives caps the hypotheses returned per result; 0 uses 1.
	MaxAlternatives int
	// AudioChannelCount is the input channel count; 0 uses 1 (mono).
	AudioChannelCount int
	// CustomConfiguration passes request-level options to the model pipeline,
	// keyed by option name.
	CustomConfiguration map[string]string
	// BoostedLMWords are words boosted in the language model; empty boosts
	// none.
	BoostedLMWords []string
	// BoostedLMScore is how much BoostedLMWords are boosted; nil uses 4.
	BoostedLMScore *float64
	// WordTimeOffsets includes word-level time offsets in the results.
	WordTimeOffsets bool
	// SpeakerDiarization tags each word with its speaker, pushing each
	// contiguous speaker run of a result as a transcript of its own (see
	// STTSettings.SpeakerDiarization).
	SpeakerDiarization bool
	// MaxSpeakers caps the speakers diarization tells apart; 0 lets the server
	// decide.
	MaxSpeakers int
	// SpeakerFormat formats each diarized speaker run (see
	// STTSettings.SpeakerFormat); empty leaves the text as it is.
	SpeakerFormat string

	// The model, the language and the recognition options above but for
	// AudioChannelCount and CustomConfiguration may also be changed while the
	// pipeline runs (see SegmentedSTTSettings).

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.NvidiaTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
}

// Validate reports whether the configuration is usable.
func (c SegmentedSTTConfig) Validate() error { return validate.Struct(c) }

// withSegmentedDefaults fills unset fields with their defaults.
func (c SegmentedSTTConfig) withSegmentedDefaults() SegmentedSTTConfig {
	if c.Server == "" {
		c.Server = defaultSTTServer
	}
	if c.FunctionID == "" && c.Model == "" {
		c.FunctionID, c.Model = defaultSegmentedFunctionID, defaultSegmentedModel
	}
	if c.Language == "" {
		c.Language = language.EnglishUS
	}
	if c.MaxAlternatives == 0 {
		c.MaxAlternatives = 1
	}
	if c.AudioChannelCount == 0 {
		c.AudioChannelCount = 1
	}
	return c
}

// SegmentedSTTService is the NVIDIA Riva speech-to-text service NewSegmentedSTT builds.
type SegmentedSTTService struct {
	*stt.SegmentService
}

// NewSegmentedSTT builds an NVIDIA Riva batch speech-to-text service. It
// transcribes each utterance in one call once a turn detector upstream has
// delimited it, unlike NewSTT which streams continuously. Use it with Riva's
// offline models, which are more accurate but produce no interim transcripts.
// By default it uses NVIDIA's hosted multilingual Parakeet ASR.
//
// Speaker diarization needs a model that both returns word-level results and
// tags them with a speaker. A model that returns no words, or returns them
// untagged, has every segment emitted whole, with no speaker. To use a
// different model, set its Model and FunctionID (from the model's page on
// https://build.nvidia.com).
func NewSegmentedSTT(cfg SegmentedSTTConfig) *SegmentedSTTService {
	s := &SegmentedSTTService{}
	s.SegmentService = buildSegmentedSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSegmentedSTT builds the service NewSegmentedSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSegmentedSTT(cfg SegmentedSTTConfig, opts ...stt.Option) *stt.SegmentService {
	t := newSegmentedTranscriber(cfg.withSegmentedDefaults())
	svc := stt.NewSegmentRunner("NvidiaSegmentedSTT", t, t.cfg.SampleRate, opts...)
	t.svc = svc
	return svc
}

// newSegmentedTranscriber builds the transcriber, with its settings taken from
// cfg once its defaults are applied.
func newSegmentedTranscriber(cfg SegmentedSTTConfig) *segmentedTranscriber {
	return &segmentedTranscriber{cfg: cfg, live: newSegmentedSTTSettings(cfg)}
}

// segmentService is the part of the segmented service the transcriber builds
// its frames with. stt.SegmentService implements it.
type segmentService interface {
	UserID() string
	StartProcessingMetrics(start time.Time)
	StopProcessingMetrics(ctx context.Context, end time.Time)
	DiarizedRuns(transcript string, words []stt.SpeakerWord) []stt.DiarizedRun
}

// segmentedTranscriber runs on the session's loop (see AwaitsIO), and lets go
// of it for the one call that waits: the recognition request.
type segmentedTranscriber struct {
	cfg SegmentedSTTConfig
	// live is the settings store, which the service updates.
	live *SegmentedSTTSettings
	svc  segmentService

	// conn is the lazily dialed connection, reused across utterances so a
	// segment does not pay for a fresh TLS handshake. It is only touched on
	// the loop.
	conn *grpc.ClientConn
}

// AwaitsIO reports that every wait of the transcriber lets go of the session's
// loop, so the service calls it on the loop (see stt.IOAwaiter).
func (t *segmentedTranscriber) AwaitsIO() bool { return true }

// Metadata reports the Riva batch latency to downstream processors.
func (t *segmentedTranscriber) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(t.cfg.TTFSP99, stt.NvidiaTTFSP99),
		Model:   t.cfg.Model,
	}
}

// client returns the shared gRPC connection, dialing it on first use.
func (t *segmentedTranscriber) client() (*grpc.ClientConn, error) {
	if t.conn != nil {
		return t.conn, nil
	}
	creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if !boolOrTrue(t.cfg.UseSSL) {
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(t.cfg.Server, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, err
	}
	t.conn = conn
	return conn, nil
}

// Close releases the shared connection, letting go of the loop while it shuts
// down.
func (t *segmentedTranscriber) Close() error {
	conn := t.conn
	t.conn = nil
	if conn == nil {
		return nil
	}
	var err error
	tasks.Await(func() { err = conn.Close() })
	return err
}

// recognitionConfig builds the configuration for one batch request.
func (t *segmentedTranscriber) recognitionConfig(sampleRate int) *rivapb.RecognitionConfig {
	rc := &rivapb.RecognitionConfig{
		Encoding:            rivapb.AudioEncoding_LINEAR_PCM,
		SampleRateHertz:     int32(sampleRate),              //nolint:gosec // a sample rate is small and positive
		AudioChannelCount:   int32(t.cfg.AudioChannelCount), //nolint:gosec // a small bounded count
		CustomConfiguration: t.cfg.CustomConfiguration,
	}
	t.live.recognition().apply(rc)
	return rc
}

// RunSTT transcribes one utterance, implementing stt.SegmentRunner. It yields
// a TranscriptionFrame per result the server splits the audio into (one per
// speaker run when diarization is on), labeled with the language the settings
// name, and an ErrorFrame on failure.
func (t *segmentedTranscriber) RunSTT(ctx context.Context, audio []byte, sampleRate int) iter.Seq[frames.Frame] {
	return func(yield func(frames.Frame) bool) {
		t.svc.StartProcessingMetrics(time.Time{})
		resp, err := t.recognize(ctx, audio, sampleRate)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			ef := frames.NewErrorFrame(fmt.Sprintf("NvidiaSegmentedSTT error: %v", err))
			ef.Err = err
			yield(ef)
			return
		}
		t.svc.StopProcessingMetrics(ctx, time.Time{})
		lang := t.live.Language.Or("")
		diarize := t.live.SpeakerDiarization.Or(false)
		for _, r := range resp.GetResults() {
			alts := r.GetAlternatives()
			if len(alts) == 0 {
				continue
			}
			text := strings.TrimSpace(alts[0].GetTranscript())
			if text == "" {
				continue
			}
			var words []stt.SpeakerWord
			if diarize {
				words = speakerWords(alts[0])
			}
			timestamp := frames.NowTimestamp()
			for _, run := range t.svc.DiarizedRuns(text, words) {
				f := frames.NewTranscriptionFrame(run.Text, t.svc.UserID(), timestamp)
				f.Language = lang
				f.Speaker = run.Speaker
				if !yield(f) {
					return
				}
			}
		}
	}
}

// recognize sends one complete utterance and returns the server's response.
func (t *segmentedTranscriber) recognize(
	ctx context.Context, audio []byte, sampleRate int,
) (*rivapb.RecognizeResponse, error) {
	conn, err := t.client()
	if err != nil {
		return nil, err
	}

	md := metadata.MD{}
	if t.cfg.FunctionID != "" {
		md.Set("function-id", t.cfg.FunctionID)
	}
	if t.cfg.APIKey != "" {
		md.Set("authorization", "Bearer "+t.cfg.APIKey)
	}

	req := &rivapb.RecognizeRequest{Config: t.recognitionConfig(sampleRate), Audio: audio}
	var resp *rivapb.RecognizeResponse
	tasks.Await(func() {
		resp, err = rivapb.NewRivaSpeechRecognitionClient(conn).Recognize(metadata.NewOutgoingContext(ctx, md), req)
	})
	return resp, err
}
