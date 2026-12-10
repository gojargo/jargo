package nvidia

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	// defaultTTSServer is NVIDIA's hosted Cloud Function TTS endpoint. Point at a
	// locally deployed Riva/NIM with its address and UseSSL set to false.
	defaultTTSServer = "grpc.nvcf.nvidia.com:443"
	// defaultTTSFunctionID selects NVIDIA's hosted multilingual Magpie model.
	defaultTTSFunctionID = "877104f7-e885-42b9-8de8-f6e4c6303969"
	// defaultTTSModel names the model the hosted function serves. It labels the
	// metrics and traces; the function id is what actually selects it.
	defaultTTSModel = "magpie-tts-multilingual"
	// defaultTTSVoice is a multilingual Magpie voice.
	defaultTTSVoice = "Magpie-Multilingual.EN-US.Aria"
	// defaultZeroShotQuality is how many decoder passes a zero-shot prompt gets
	// when unset.
	defaultZeroShotQuality = 20
	// maxTTSChunkLen bounds one synthesis request's text. Models cap the request
	// length, so a long sentence is split across several requests on the same
	// stream.
	maxTTSChunkLen = 200
)

// ZeroShot supplies the audio prompt a zero-shot model clones its voice from.
// Access to NVIDIA's hosted zero-shot models needs approval.
type ZeroShot struct {
	// AudioPrompt is the prompt audio. NVIDIA recommends 16-bit mono, 22.05 kHz
	// or higher, and 3 to 10 seconds long. Required.
	AudioPrompt []byte `validate:"required,min=1"`
	// Encoding of the prompt, either "pcm" (the default) or "oggopus".
	Encoding string `validate:"omitempty,oneof=pcm oggopus"`
	// SampleRate of the prompt; 0 lets the server assume 22050.
	SampleRate int
	// Quality is how many times the prompt passes through the decoder, 1 to 40;
	// 0 uses 20.
	Quality int `validate:"omitempty,min=1,max=40"`
	// Transcript of the prompt audio; empty sends none.
	Transcript string
}

// TTSConfig configures the NVIDIA Riva streaming text-to-speech service. The
// same service talks to NVIDIA's hosted TTS endpoint and to a locally deployed
// Riva/NIM model; the deployment is selected entirely through Server, UseSSL,
// and the auth fields. The voice, the language, the zero-shot quality and the
// custom configuration may also be changed while the pipeline runs (see
// TTSSettings).
type TTSConfig struct {
	// Server is the Riva gRPC endpoint; empty uses NVIDIA's hosted endpoint. For
	// a local NIM this is typically "localhost:50051".
	Server string
	// APIKey is the NVIDIA API key, sent as an "authorization: Bearer" header.
	// Required by the hosted endpoint; omit for an unauthenticated local NIM.
	APIKey string
	// FunctionID is the NVIDIA Cloud Function id, sent as a "function-id" header.
	// It selects the model on the hosted endpoint; empty uses the multilingual
	// Magpie function. Set it to "-" to send no function id, as a local NIM
	// expects.
	FunctionID string
	// Model names the served model. It labels the metrics and traces and is what
	// a cost-tracking backend prices against; empty uses the hosted default. It
	// does not select the model, FunctionID does.
	Model string
	// Voice is the voice name; empty uses a multilingual Magpie voice.
	Voice string
	// Language for synthesis, mapped to a Riva BCP-47 code; the zero value uses
	// US English.
	Language language.Language
	// SampleRate is the PCM rate requested from the server and emitted
	// downstream; 0 uses the pipeline's output rate. Rates below 8 kHz do not
	// produce usable audio.
	SampleRate int
	// UseSSL wraps the gRPC connection in TLS; nil defaults to true. Set to a
	// pointer to false for a plaintext local NIM.
	UseSSL *bool
	// CustomDictionary maps a written form to its IPA pronunciation, for example
	// {"NVIDIA": "ɛn.vɪ.diː.ʌ"}; empty sends none.
	CustomDictionary map[string]string
	// CustomConfiguration passes model-specific options the schema does not name
	// (for example "exaggeration_factor"), keyed by option name.
	CustomConfiguration map[string]string
	// ZeroShot supplies the voice-cloning prompt a zero-shot model needs; nil
	// omits it, which is what every other model expects.
	ZeroShot *ZeroShot `validate:"omitempty"`
	// SynthesisMode is how the text is sent; empty uses
	// SynthesisModePerSentence, which every model takes.
	SynthesisMode SynthesisMode `validate:"omitempty,oneof=per_sentence stitched"`
}

// SynthesisMode is how text is sent to the synthesizer.
type SynthesisMode string

const (
	// SynthesisModePerSentence opens a SynthesizeOnline call for each request
	// a sentence is split into. Every model takes it.
	SynthesisModePerSentence SynthesisMode = "per_sentence"
	// SynthesisModeStitched sends every sentence of a reply on one
	// SynthesizeOnline stream, which the models that stitch across sentences
	// (Magpie multilingual and Magpie zero-shot 1.7.0 and later) speak as one
	// utterance. Use it only with such a model.
	SynthesisModeStitched SynthesisMode = "stitched"
)

// Validate reports whether the configuration is usable.
func (c TTSConfig) Validate() error { return validate.Struct(c) }

// TTSService is the NVIDIA Riva text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds an NVIDIA Riva streaming text-to-speech service. The text of a
// sentence is split when the model's request-length limit requires it. With
// SynthesisModePerSentence each piece is its own SynthesizeOnline call, whose
// audio is streamed downstream; with SynthesisModeStitched every sentence of a
// reply goes on one SynthesizeOnline stream, which ends with the reply.
func NewTTS(cfg TTSConfig) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg TTSConfig, opts ...tts.Option) *tts.Base {
	cfg = cfg.withTTSDefaults()
	syn := &ttsSynthesizer{OutputRate: tts.NewOutputRate(cfg.SampleRate), cfg: cfg, live: newTTSSettings(cfg)}
	opts = append([]tts.Option{tts.WithPushStopFrames(true)}, opts...)
	b := tts.New("NvidiaTTS", syn, opts...)
	syn.tasks = b
	return b
}

// withTTSDefaults fills unset fields with their defaults.
func (c TTSConfig) withTTSDefaults() TTSConfig {
	if c.Server == "" {
		c.Server = defaultTTSServer
	}
	if c.FunctionID == "" {
		c.FunctionID = defaultTTSFunctionID
	}
	if c.Model == "" {
		c.Model = defaultTTSModel
	}
	if c.Voice == "" {
		c.Voice = defaultTTSVoice
	}
	if c.Language == "" {
		c.Language = language.EnglishUS
	}
	if c.SynthesisMode == "" {
		c.SynthesisMode = SynthesisModePerSentence
	}
	return c
}

// customDictionary renders the pronunciation dictionary as Riva's
// comma-separated list of grapheme/phoneme pairs, each pair separated by two
// spaces. Entries are sorted so the request is stable across runs.
func (c TTSConfig) customDictionary() string {
	if len(c.CustomDictionary) == 0 {
		return ""
	}
	graphemes := make([]string, 0, len(c.CustomDictionary))
	for g := range c.CustomDictionary {
		graphemes = append(graphemes, g)
	}
	sort.Strings(graphemes)
	entries := make([]string, 0, len(graphemes))
	for _, g := range graphemes {
		entries = append(entries, g+"  "+c.CustomDictionary[g])
	}
	return strings.Join(entries, ",")
}

// zeroShotData renders the voice-cloning prompt, or nil when there is none, at
// quality, or the prompt's own when quality is 0. Validate constrains the
// encoding, so an unrecognized one falls back to PCM rather than failing a
// synthesis that is already under way.
func (c TTSConfig) zeroShotData(quality int) *rivapb.ZeroShotData {
	z := c.ZeroShot
	if z == nil {
		return nil
	}
	encoding := rivapb.AudioEncoding_LINEAR_PCM
	if z.Encoding == "oggopus" {
		encoding = rivapb.AudioEncoding_OGGOPUS
	}
	if quality == 0 {
		quality = z.Quality
	}
	if quality == 0 {
		quality = defaultZeroShotQuality
	}
	return &rivapb.ZeroShotData{
		AudioPrompt:  z.AudioPrompt,
		SampleRateHz: int32(z.SampleRate),
		Encoding:     encoding,
		Quality:      int32(quality),
		Transcript:   z.Transcript,
	}
}

// ttsSynthesizer runs on the session's loop (see AwaitsIO), and lets go of it
// at each call on the gRPC stream that waits: opening it, sending a request,
// half-closing it and receiving the next response.
type ttsSynthesizer struct {
	// OutputRate is the rate asked of the provider and stamped on the audio:
	// the configured one, or the pipeline's.
	tts.OutputRate
	cfg TTSConfig
	// live is the settings store, which the base updates.
	live *TTSSettings
	// host is the base the stitched stream appends its audio to, and tasks
	// what starts the stream's tasks. Both are nil for a synthesizer built
	// outside NewTTS, which can only synthesize per sentence.
	host  tts.AudioContextHost
	tasks taskRunner

	// conn is the lazily dialed connection, reused across syntheses so a
	// sentence does not pay for a fresh TLS handshake. It is only touched on
	// the loop.
	conn *grpc.ClientConn
	// stream is the stitched stream of the reply being spoken, nil when none
	// is open. It is only touched on the loop.
	stream *synthesisStream
}

// taskRunner starts and stops the tasks of the stitched stream: the service.
type taskRunner interface {
	CreateTask(ctx context.Context, name string, fn func(ctx context.Context)) *tasks.Task
	CancelTask(ctx context.Context, task *tasks.Task, timeout time.Duration) error
}

// SetAudioContextHost records the base the stitched stream appends its audio
// to, implementing tts.ContextSynthesizer.
func (s *ttsSynthesizer) SetAudioContextHost(h tts.AudioContextHost) { s.host = h }

// mode is the synthesis mode the settings ask for.
func (s *ttsSynthesizer) mode() SynthesisMode {
	return s.current().SynthesisMode.Or(SynthesisModePerSentence)
}

// SupportsProcessingMetrics reports that the processing time means something
// per sentence only, implementing tts.ProcessingMetricsSupporter: a stitched
// sentence is handed to the stream and its audio arrives later.
func (s *ttsSynthesizer) SupportsProcessingMetrics() bool {
	return s.mode() != SynthesisModeStitched
}

// AwaitsIO reports that every wait of the synthesizer lets go of the session's
// loop, so the base calls it on the loop (see tts.IOAwaiter).
func (s *ttsSynthesizer) AwaitsIO() bool { return true }

// Metadata reports the Riva model and voice synthesis is billed against.
func (s *ttsSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.cfg.Model, VoiceID: s.cfg.Voice}
}

// client returns the shared gRPC connection, dialing it on first use.
// grpc.NewClient does no I/O, so the connection is established by the first RPC.
func (s *ttsSynthesizer) client() (*grpc.ClientConn, error) {
	if s.conn != nil {
		return s.conn, nil
	}
	creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if !boolOrTrue(s.cfg.UseSSL) {
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(s.cfg.Server, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, err
	}
	s.conn = conn
	return conn, nil
}

// Close aborts the stitched stream and releases the shared connection,
// implementing tts.Closer. It lets go of the loop while the connection shuts
// down.
func (s *ttsSynthesizer) Close() error {
	s.abortStream()
	conn := s.conn
	s.conn = nil
	if conn == nil {
		return nil
	}
	var err error
	tasks.Await(func() { err = conn.Close() })
	return err
}

// outgoingContext attaches the credentials the hosted endpoint expects. A local
// NIM needs neither, so both headers are omitted when unset.
func (s *ttsSynthesizer) outgoingContext(ctx context.Context) context.Context {
	md := metadata.MD{}
	if s.cfg.FunctionID != "" && s.cfg.FunctionID != "-" {
		md.Set("function-id", s.cfg.FunctionID)
	}
	if s.cfg.APIKey != "" {
		md.Set("authorization", "Bearer "+s.cfg.APIKey)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

// request builds the synthesis request for one span of text, with the settings
// as they stand.
func (s *ttsSynthesizer) request(text string) *rivapb.SynthesizeSpeechRequest {
	live := s.current()
	zeroShot := s.cfg.zeroShotData(live.Quality.Or(0))
	return &rivapb.SynthesizeSpeechRequest{
		Text:         text,
		LanguageCode: live.Language.Or(nvidiaLanguage(s.cfg.Language)),
		// The pipeline carries linear PCM, so the output encoding is fixed.
		Encoding:            rivapb.AudioEncoding_LINEAR_PCM,
		SampleRateHz:        int32(s.Rate()),
		VoiceName:           live.Voice.Or(s.cfg.Voice),
		ZeroShotData:        zeroShot,
		CustomDictionary:    s.cfg.customDictionary(),
		CustomConfiguration: live.CustomConfiguration.Or(nil),
	}
}

// RunTTS speaks one sentence. Text with nothing to pronounce is skipped. Per
// sentence, each piece of the text is a SynthesizeOnline call of its own whose
// audio is yielded as it arrives. Stitched, the reply's first sentence opens
// the stream and every sentence is queued on it; the audio arrives on the
// stream's own task.
func (s *ttsSynthesizer) RunTTS(ctx context.Context, text, contextID string, yield func(f frames.Frame) error) error {
	text = strings.TrimSpace(text)
	if !pronounceable(text) {
		return nil
	}
	if s.mode() == SynthesisModeStitched {
		return s.runStitched(ctx, text, contextID, yield)
	}
	return s.runPerSentence(ctx, text, contextID, yield)
}

// openContext opens the audio context, with its started frame, the first time
// it is used.
func (s *ttsSynthesizer) openContext(contextID string, yield func(f frames.Frame) error) bool {
	if s.host == nil || s.host.AudioContextAvailable(contextID) {
		return false
	}
	s.host.CreateAudioContext(contextID)
	s.host.StartTTFBMetrics(time.Time{})
	started := frames.NewTTSStartedFrame()
	started.ContextID = contextID
	_ = yield(started)
	return true
}

// runPerSentence opens one SynthesizeOnline call per piece of the text, and
// yields the audio of each as it arrives.
func (s *ttsSynthesizer) runPerSentence(
	ctx context.Context, text, contextID string, yield func(f frames.Frame) error,
) error {
	s.openContext(contextID, yield)
	chunks := pronounceableChunks(text)
	if len(chunks) == 0 {
		return nil
	}
	conn, err := s.client()
	if err != nil {
		return err
	}
	tts.StartUsageMetrics(ctx, text)
	emit := ttsstream.PCMYielder(yield, s.Rate())
	for _, chunk := range chunks {
		if err := s.synthesizeChunk(ctx, conn, chunk, emit); err != nil {
			return err
		}
	}
	return nil
}

// synthesizeChunk sends one piece of text on a SynthesizeOnline call of its
// own and emits its audio until the server ends the call.
func (s *ttsSynthesizer) synthesizeChunk(
	ctx context.Context, conn *grpc.ClientConn, chunk string, emit func([]byte) error,
) error {
	// The call is canceled however the synthesis ends, which releases a
	// stream left before the server ended it.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		stream rivapb.RivaSpeechSynthesis_SynthesizeOnlineClient
		err    error
	)
	tasks.Await(func() {
		stream, err = rivapb.NewRivaSpeechSynthesisClient(conn).SynthesizeOnline(s.outgoingContext(ctx))
	})
	if err != nil {
		return err
	}
	req := s.request(chunk)
	tasks.Await(func() { err = stream.Send(req) })
	if err != nil {
		return err
	}
	// Half-close so the server knows the text is complete and finishes.
	tasks.Await(func() { err = stream.CloseSend() })
	if err != nil {
		return err
	}
	for {
		var resp *rivapb.SynthesizeSpeechResponse
		tasks.Await(func() { resp, err = stream.Recv() })
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if audio := resp.GetAudio(); len(audio) > 0 {
			if err := emit(audio); err != nil {
				return err
			}
		}
	}
}

// pronounceable reports whether text has a letter or a digit in it, without
// which there is nothing for the model to say.
func pronounceable(text string) bool {
	return strings.ContainsFunc(text, func(r rune) bool { return unicode.IsLetter(r) || unicode.IsNumber(r) })
}

// pronounceableChunks is the text split to the request-length limit, keeping
// only the pieces with something to say.
func pronounceableChunks(text string) []string {
	var out []string
	for _, chunk := range chunkText(text, maxTTSChunkLen) {
		if pronounceable(chunk) {
			out = append(out, chunk)
		}
	}
	return out
}

// chunkText splits text into spans of at most width characters, breaking on
// whitespace where it can and mid-word only when a single word is longer than
// width. It mirrors the request-length limit the models impose.
func chunkText(text string, width int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if utf8.RuneCountInString(text) <= width {
		return []string{text}
	}

	var chunks []string
	var current strings.Builder
	currentLen := 0
	flush := func() {
		if current.Len() > 0 {
			chunks = append(chunks, current.String())
			current.Reset()
			currentLen = 0
		}
	}
	for word := range strings.FieldsSeq(text) {
		runes := []rune(word)
		// A word longer than a whole chunk has to be split mid-word.
		for len(runes) > width {
			flush()
			chunks = append(chunks, string(runes[:width]))
			runes = runes[width:]
		}
		if currentLen > 0 && currentLen+1+len(runes) > width {
			flush()
		}
		if currentLen > 0 {
			current.WriteByte(' ')
			currentLen++
		}
		current.WriteString(string(runes))
		currentLen += len(runes)
	}
	flush()
	return chunks
}
