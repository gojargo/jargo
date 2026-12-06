package nvidia

import (
	"context"
	"crypto/tls"
	"sync"
	"time"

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

const (
	// defaultSTTServer is NVIDIA's hosted Cloud Function ASR endpoint. Point at a
	// locally deployed Riva/NIM (for example a parakeet model) with its address
	// and UseSSL set to false.
	defaultSTTServer = "grpc.nvcf.nvidia.com:443"
	// defaultSTTFunctionID and defaultSTTModel are the hosted deployment the
	// streaming service uses unless told otherwise: NVIDIA's Nemotron streaming
	// ASR. The function id identifies NVIDIA's hosted deployment of the model
	// and changes when NVIDIA redeploys it. The current id is on
	// https://build.nvidia.com/nvidia/nemotron-asr-streaming/api
	defaultSTTFunctionID = "bb0837de-8c7b-481f-9ec8-ef5663e9c1fa"
	defaultSTTModel      = "nemotron-asr-streaming"
)

// Endpointing tunes Riva's server-side start/end-of-utterance detector. Every
// field is optional; a nil field keeps the server's built-in default. The
// history fields are window sizes in milliseconds and the threshold fields are
// fractions in [0, 1].
type Endpointing struct {
	StartHistory     *int32
	StartThreshold   *float32
	StopHistory      *int32
	StopThreshold    *float32
	StopHistoryEOU   *int32
	StopThresholdEOU *float32
}

// STTConfig configures the NVIDIA Riva streaming speech-to-text service. The
// same service talks to NVIDIA's hosted ASR endpoint and to a locally deployed
// Riva/NIM model (such as parakeet); the deployment is selected entirely through
// Server, UseSSL, and the auth fields.
type STTConfig struct {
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
	// service uses NVIDIA's hosted Nemotron streaming ASR
	// (nemotron-asr-streaming); set either to use another model, such as Model
	// alone for a local NIM.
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
	// InterimResults requests tentative partial transcripts; nil defaults to true.
	InterimResults *bool
	// AutomaticPunctuation adds punctuation to results; nil defaults to true.
	AutomaticPunctuation *bool
	// VerbatimTranscripts disables inverse text normalization; nil defaults to
	// true.
	VerbatimTranscripts *bool
	// ProfanityFilter masks profanities in the transcript.
	ProfanityFilter bool
	// MaxAlternatives caps the hypotheses returned per result; 0 uses 1.
	MaxAlternatives int
	// AudioChannelCount is the input channel count; 0 uses 1 (mono).
	AudioChannelCount int
	// CustomConfiguration passes request-level options to the model pipeline
	// (for example "enable_vad_endpointing:true"), keyed by option name.
	CustomConfiguration map[string]string
	// Endpointing tunes the server-side utterance detector; nil uses the server
	// defaults.
	Endpointing *Endpointing
	// BoostedLMWords are words boosted in the language model; empty boosts
	// none.
	BoostedLMWords []string
	// BoostedLMScore is how much BoostedLMWords are boosted; nil uses 4.
	BoostedLMScore *float64
	// WordTimeOffsets includes word-level time offsets in the results.
	WordTimeOffsets bool
	// SpeakerDiarization tags each word with its speaker, pushing each
	// contiguous speaker run of a final result as a transcript of its own
	// (see STTSettings.SpeakerDiarization).
	SpeakerDiarization bool
	// MaxSpeakers caps the speakers diarization tells apart; 0 lets the server
	// decide.
	MaxSpeakers int
	// SpeakerFormat formats each diarized speaker run (see
	// STTSettings.SpeakerFormat); empty leaves the text as it is.
	SpeakerFormat string

	// The model, the language and the recognition options above, from
	// InterimResults on but for AudioChannelCount, CustomConfiguration and
	// Endpointing, may also be changed while the pipeline runs (see
	// STTSettings).

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.NvidiaTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTService is the NVIDIA Riva speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds an NVIDIA Riva streaming speech-to-text service. A finalized
// result (Riva's is_final, driven by server-side endpointing) marks the end of
// the user's turn.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.StreamService {
	cfg = cfg.withDefaults()
	return stt.NewStream("NvidiaSTT", newSTTConnector(cfg), cfg.SampleRate, opts...)
}

// newSTTConnector builds the connector, with its settings taken from cfg once
// its defaults are applied.
func newSTTConnector(cfg STTConfig) *sttConnector {
	return &sttConnector{cfg: cfg, live: newSTTSettings(cfg)}
}

// withDefaults fills unset fields with their defaults.
func (c STTConfig) withDefaults() STTConfig {
	if c.Server == "" {
		c.Server = defaultSTTServer
	}
	if c.FunctionID == "" && c.Model == "" {
		c.FunctionID, c.Model = defaultSTTFunctionID, defaultSTTModel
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

// nvidiaBaseLangs promotes the common base language codes to the region-qualified
// codes Riva expects. Already-qualified or unmapped codes pass through unchanged.
//
//nolint:gochecknoglobals // static lookup table
var nvidiaBaseLangs = map[language.Language]string{
	language.English:    "en-US",
	language.French:     "fr-FR",
	language.German:     "de-DE",
	language.Spanish:    "es-ES",
	language.Italian:    "it-IT",
	language.Portuguese: "pt-PT",
	language.Dutch:      "nl-NL",
	language.Russian:    "ru-RU",
}

// nvidiaLanguage maps a Language to a Riva ASR BCP-47 code.
func nvidiaLanguage(l language.Language) string {
	if code, ok := nvidiaBaseLangs[l]; ok {
		return code
	}
	return l.Code()
}

// boolOrTrue returns *p, or true when p is nil.
func boolOrTrue(p *bool) bool { return p == nil || *p }

// sttConnector opens the sessions, which run on the session's loop (see
// AwaitsIO) and let go of it at each call on the gRPC stream that waits:
// opening it, sending a message, receiving the next response and closing it.
type sttConnector struct {
	cfg STTConfig
	// live is the settings store, which the service updates.
	live *STTSettings
}

// AwaitsIO reports that every wait of the sessions lets go of the session's
// loop, so the service calls them on the loop (see stt.IOAwaiter).
func (c *sttConnector) AwaitsIO() bool { return true }

// Metadata reports the Riva ASR time-to-final-segment latency to downstream
// processors.
func (c *sttConnector) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.NvidiaTTFSP99),
		Model:   c.cfg.Model,
	}
}

// Connect dials the Riva gRPC endpoint, opens a StreamingRecognize stream, and
// sends the opening configuration message.
func (c *sttConnector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if !boolOrTrue(c.cfg.UseSSL) {
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(c.cfg.Server, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, err
	}

	md := metadata.MD{}
	if c.cfg.FunctionID != "" {
		md.Set("function-id", c.cfg.FunctionID)
	}
	if c.cfg.APIKey != "" {
		md.Set("authorization", "Bearer "+c.cfg.APIKey)
	}
	streamCtx := metadata.NewOutgoingContext(ctx, md)

	config := c.cfg.streamingConfig(sampleRate, c.live)
	var rs rivapb.RivaSpeechRecognition_StreamingRecognizeClient
	tasks.Await(func() {
		rs, err = rivapb.NewRivaSpeechRecognitionClient(conn).StreamingRecognize(streamCtx)
		if err == nil {
			err = rs.Send(config)
		}
		if err != nil {
			_ = conn.Close()
		}
	})
	if err != nil {
		return nil, err
	}
	// The stream reads its configuration once, so whether it splits results
	// by speaker is decided by the configuration it was opened with.
	return &sttStream{conn: conn, rs: rs, diarize: c.live.SpeakerDiarization.Or(false)}, nil
}

// streamingConfig builds the opening StreamingRecognize request for sampleRate,
// with the recognition options live holds.
func (c *STTConfig) streamingConfig(sampleRate int, live *STTSettings) *rivapb.StreamingRecognizeRequest {
	rc := &rivapb.RecognitionConfig{
		Encoding:            rivapb.AudioEncoding_LINEAR_PCM,
		SampleRateHertz:     int32(sampleRate),
		AudioChannelCount:   int32(c.AudioChannelCount),
		CustomConfiguration: c.CustomConfiguration,
	}
	live.recognition().apply(rc)
	if e := c.Endpointing; e != nil {
		rc.EndpointingConfig = &rivapb.EndpointingConfig{
			StartHistory:     e.StartHistory,
			StartThreshold:   e.StartThreshold,
			StopHistory:      e.StopHistory,
			StopThreshold:    e.StopThreshold,
			StopHistoryEou:   e.StopHistoryEOU,
			StopThresholdEou: e.StopThresholdEOU,
		}
	}
	return &rivapb.StreamingRecognizeRequest{
		StreamingRequest: &rivapb.StreamingRecognizeRequest_StreamingConfig{
			StreamingConfig: &rivapb.StreamingRecognitionConfig{
				Config:         rc,
				InterimResults: live.InterimResults.Or(true),
			},
		},
	}
}

type sttStream struct {
	conn *grpc.ClientConn
	rs   rivapb.RivaSpeechRecognition_StreamingRecognizeClient
	// diarize is whether the stream splits final results by speaker.
	diarize bool
	// writeMu keeps a send and the half-close apart: each waits off the loop,
	// so two tasks can be in them at once, and gRPC takes one at a time. It is
	// taken only once the loop is let go, so a task waiting for it holds no
	// other task up.
	writeMu sync.Mutex
}

// Send writes a chunk of PCM audio as an audio_content message, letting go of
// the loop until the stream has taken it.
func (s *sttStream) Send(audio []byte) error {
	req := &rivapb.StreamingRecognizeRequest{
		StreamingRequest: &rivapb.StreamingRecognizeRequest_AudioContent{AudioContent: audio},
	}
	var err error
	tasks.Await(func() {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		err = s.rs.Send(req)
	})
	return err
}

// Recv reads the next batch of results, skipping empty responses. A finalized
// result carries Riva's is_final as the end-of-turn signal. It lets go of the
// loop while it waits for a response, and reads the response on it.
func (s *sttStream) Recv() ([]stt.Result, error) {
	for {
		var (
			resp *rivapb.StreamingRecognizeResponse
			err  error
		)
		tasks.Await(func() { resp, err = s.rs.Recv() })
		if err != nil {
			return nil, err
		}
		var out []stt.Result
		for _, r := range resp.GetResults() {
			alts := r.GetAlternatives()
			if len(alts) == 0 {
				continue
			}
			text := alts[0].GetTranscript()
			if text == "" {
				continue
			}
			lang := ""
			if codes := alts[0].GetLanguageCode(); len(codes) > 0 {
				lang = codes[0]
			}
			// NVIDIA sends word information, and so speaker tags, only on
			// final results.
			if !r.GetIsFinal() {
				out = append(out, stt.Result{Text: text, Language: lang, Raw: r})
				continue
			}
			var words []stt.SpeakerWord
			if s.diarize {
				words = speakerWords(alts[0])
			}
			// Every speaker run carries the result it was split from.
			for _, res := range finalResults(text, lang, words) {
				res.Raw = r
				out = append(out, res)
			}
		}
		if len(out) > 0 {
			return out, nil
		}
	}
}

// Close half-closes the send direction and tears down the gRPC connection,
// letting go of the loop while it does.
func (s *sttStream) Close() error {
	var err error
	tasks.Await(func() {
		s.writeMu.Lock()
		_ = s.rs.CloseSend()
		s.writeMu.Unlock()
		err = s.conn.Close()
	})
	return err
}
