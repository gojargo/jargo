package transcribe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/transcribestreaming"
	"github.com/aws/aws-sdk-go-v2/service/transcribestreaming/types"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/tasks"
)

// loadOptions builds the AWS config load options from the static fields. An
// empty Region or empty credentials fall back to the default AWS chain.
func (c Config) loadOptions() []func(*awsconfig.LoadOptions) error {
	var opts []func(*awsconfig.LoadOptions) error
	if c.Region != "" {
		opts = append(opts, awsconfig.WithRegion(c.Region))
	}
	if c.AccessKeyID != "" && c.SecretAccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken),
		))
	}
	return opts
}

// STTService is the Amazon Transcribe speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds an Amazon Transcribe streaming STT service.
func NewSTT(cfg Config) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg Config, opts ...stt.Option) *stt.StreamService {
	c := newConnector(cfg)
	c.svc = stt.NewStream("TranscribeSTT", c, cfg.SampleRate, opts...)
	return c.svc
}

// newConnector builds the connector a service opens its sessions with, its
// settings store taken from cfg.
func newConnector(cfg Config) *connector {
	return &connector{cfg: cfg, live: newSTTSettings(cfg)}
}

// connector runs on the session's loop (see AwaitsIO). The SDK waits in ways
// no HTTP client given to it can let go of the loop for: a retry sleeps on a
// timer of its own, callers wait on a channel for a credentials refresh they
// share, the configuration is read from files, and the event stream is
// written and read by goroutines of the SDK's own that a session hands its
// events to over channels. So each SDK call is awaited whole: opening the
// stream, sending an event, waiting for the next one, and closing it.
type connector struct {
	// svc is the service the connector opens sessions for, which fires the
	// connection events.
	svc *stt.StreamService
	cfg Config
	// live is the settings store updates are merged into. A session reads it
	// on the loop, before it lets go to open the stream.
	live *STTSettings

	// client is built on first use and reused across sessions. It is only
	// touched on the loop.
	client *transcribestreaming.Client
}

// AwaitsIO reports that every wait of the sessions lets go of the session's
// loop, so the service calls them on the loop (see stt.IOAwaiter).
func (c *connector) AwaitsIO() bool { return true }

// Metadata reports Transcribe's turn strategy and latency to downstream
// processors. It finalizes per segment, so it leaves turn detection to the
// pipeline rather than recommending external turns.
func (c *connector) Metadata() stt.Metadata {
	return stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.AWSTranscribeTTFSP99),
	}
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *connector) Settings() any { return c.live }

// PrepareSettings refuses an update whose language identification settings
// conflict once merged into the settings in force, whole, before any of it is
// applied.
func (c *connector) PrepareSettings(delta any) error {
	copied, err := settings.Copy(c.live)
	if err != nil {
		return err
	}
	candidate, _ := copied.(*STTSettings)
	if _, err := settings.Apply(candidate, delta); err != nil {
		return err
	}
	if err := validateLanguageIdentification(candidate); err != nil {
		return fmt.Errorf("%w: %w", errSettingsRejected, err)
	}
	return nil
}

// UpdateSettings asks for the session to be reopened whenever anything but the
// speaker format changed. Transcribe binds the rest to a connection, so a
// change reaches it only by opening another; the speaker format is applied
// locally.
func (c *connector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	for name := range changed {
		if !localFields[name] {
			return true, nil
		}
	}
	return false, nil
}

// ClassifyError says what a Transcribe failure means: a refused settings update
// is the application's mistake.
func (c *connector) ClassifyError(err error) errclass.Category {
	if errors.Is(err, errSettingsRejected) {
		return errclass.Application
	}
	return errclass.Unset
}

// SendSampleRate is the rate Transcribe is sent audio at, implementing
// stt.SendRater. Transcribe takes 8 or 16 kHz, so audio at either goes as it is,
// and audio at any other rate is resampled to 16 kHz.
func (c *connector) SendSampleRate(sampleRate int) int {
	if sampleRate == 8000 || sampleRate == 16000 {
		return sampleRate
	}
	return fallbackSampleRate
}

// Connect opens a streaming transcription session for audio at sampleRate,
// which is the rate SendSampleRate gave, with the settings as they stand.
func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	// The settings are all read here, before the first wait, so the session
	// opens from one state of them.
	in, err := c.request(sampleRate)
	if err != nil {
		return nil, err
	}
	lang := c.live.Language.Or("")
	client, err := c.transcribeClient(ctx)
	if err != nil {
		return nil, err
	}
	var out *transcribestreaming.StartStreamTranscriptionOutput
	tasks.Await(func() { out, err = client.StartStreamTranscription(ctx, in) })
	if err != nil {
		return nil, err
	}
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}
	s := newStream(ctx, out.GetStream(), lang, in.LanguageCode == "")
	s.speakers = in.ShowSpeakerLabel
	return s, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *connector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

// newStream is a session on es, opened to transcribe lang, or to identify the
// language when identify is set.
func newStream(
	ctx context.Context, es *transcribestreaming.StartStreamTranscriptionEventStream, lang string, identify bool,
) *stream {
	return &stream{ctx: ctx, es: es, events: es.Events(), lang: lang, identify: identify}
}

// transcribeClient lazily loads AWS config (which may read the environment,
// shared config files or instance metadata) and caches a client. The config is
// loaded letting go of the loop, and a client another session built meanwhile
// is kept.
func (c *connector) transcribeClient(ctx context.Context) (*transcribestreaming.Client, error) {
	if c.client != nil {
		return c.client, nil
	}
	var (
		awsCfg aws.Config
		err    error
	)
	tasks.Await(func() { awsCfg, err = awsconfig.LoadDefaultConfig(ctx, c.cfg.loadOptions()...) })
	if err != nil {
		return nil, err
	}
	if c.client == nil {
		c.client = transcribestreaming.NewFromConfig(awsCfg)
	}
	return c.client, nil
}

// request builds the StartStreamTranscription input for the given sample rate
// from the settings in force.
func (c *connector) request(sampleRate int) (*transcribestreaming.StartStreamTranscriptionInput, error) {
	in := &transcribestreaming.StartStreamTranscriptionInput{
		MediaEncoding:        types.MediaEncodingPcm,
		MediaSampleRateHertz: aws.Int32(int32(sampleRate)),
	}
	if err := c.setLanguage(in); err != nil {
		return nil, err
	}
	if c.cfg.PartialResultsStabilization == nil || *c.cfg.PartialResultsStabilization {
		in.EnablePartialResultsStabilization = true
		in.PartialResultsStability = types.PartialResultsStability(c.live.PartialResultsStability.Or(defaultStability))
	}
	if c.cfg.VocabularyName != "" {
		in.VocabularyName = aws.String(c.cfg.VocabularyName)
	}
	if c.cfg.VocabularyFilterName != "" {
		in.VocabularyFilterName = aws.String(c.cfg.VocabularyFilterName)
	}
	in.ShowSpeakerLabel = c.live.ShowSpeakerLabel.Or(false)
	return in, nil
}

// setLanguage sets the configured language on in, or the language
// identification that replaces it when language options are set. Transcribe
// rejects a language code alongside identification.
func (c *connector) setLanguage(in *transcribestreaming.StartStreamTranscriptionInput) error {
	options, _ := c.live.LanguageOptions.Value()
	if len(options) == 0 {
		code := c.live.Language.Or("")
		if code == "" {
			return fmt.Errorf("%w: %q", errUnsupportedLanguage, code)
		}
		in.LanguageCode = types.LanguageCode(code)
		return nil
	}
	multiple := c.live.IdentifyMultipleLanguages.Or(false)
	in.IdentifyLanguage = !multiple
	in.IdentifyMultipleLanguages = multiple
	in.LanguageOptions = aws.String(strings.Join(languageOptionCodes(options), ","))
	if preferred := c.live.PreferredLanguage.Or(""); preferred != "" {
		in.PreferredLanguage = types.LanguageCode(preferred)
	}
	return nil
}

type stream struct {
	ctx    context.Context
	es     *transcribestreaming.StartStreamTranscriptionEventStream
	events <-chan types.TranscriptResultStream
	// lang is the language the session was opened to transcribe.
	lang string
	// identify reports whether the session identifies the language, so each
	// result carries the language Transcribe identified rather than lang.
	identify bool
	// speakers reports whether the session labels speakers, so a final result
	// is split into its speaker runs.
	speakers bool
}

// Send writes a chunk of PCM audio as an AudioEvent, letting go of the loop
// until the stream has taken it.
func (s *stream) Send(audio []byte) error {
	if len(audio) == 0 {
		return nil
	}
	event := &types.AudioStreamMemberAudioEvent{Value: types.AudioEvent{AudioChunk: audio}}
	var err error
	tasks.Await(func() { err = s.es.Send(s.ctx, event) })
	return err
}

// Recv reads the next transcript event and maps its results. It returns io.EOF
// when the event stream ends, or the stream's error if one occurred. It lets go
// of the loop while it waits for an event, and maps the event on it.
func (s *stream) Recv() ([]stt.Result, error) {
	for {
		var (
			ev types.TranscriptResultStream
			ok bool
		)
		tasks.Await(func() { ev, ok = <-s.events })
		if !ok {
			if err := s.es.Err(); err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		te, ok := ev.(*types.TranscriptResultStreamMemberTranscriptEvent)
		if !ok || te.Value.Transcript == nil {
			continue
		}
		if results := s.results(te.Value.Transcript.Results); len(results) > 0 {
			return results, nil
		}
	}
}

// results maps a Transcribe transcript event onto an STT result. A non-partial
// segment is final and marks the end of the current segment's transcription.
//
// One event describes one stretch of speech: its first segment, read through the
// service's own best alternative for it. The transcript is labeled with the
// language Transcribe identified for the segment when the session identifies
// the language, and otherwise with the language the session was opened with,
// which is the language the service was asked to transcribe.
func (s *stream) results(segments []types.Result) []stt.Result {
	if len(segments) == 0 {
		return nil
	}
	r := segments[0]
	if len(r.Alternatives) == 0 || r.Alternatives[0].Transcript == nil {
		return nil
	}
	text := *r.Alternatives[0].Transcript
	if text == "" {
		return nil
	}
	final := !r.IsPartial
	lang := s.resultLanguage(r)
	var runs []stt.SpeakerRun
	if final && s.speakers {
		runs = stt.SpeakerRuns(text, speakerWords(r.Alternatives[0]))
		if len(runs) == 0 {
			slog.Debug("transcribe: could not split the result by speaker, emitting it unsplit")
		}
	}
	// Transcribe never confirms a finalize, so its transcripts close no
	// utterance: the pipeline's turn detection decides where the turn ends.
	return stt.TranscriptionRuns(runs, stt.Result{Text: text, Final: final, Language: lang, Raw: r})
}

// speakerWords are an alternative's spoken words with the speaker of each.
// Punctuation carries no speaker; it stays in the transcript, in the run of the
// word before it.
func speakerWords(a types.Alternative) []stt.SpeakerWord {
	var words []stt.SpeakerWord
	for _, item := range a.Items {
		if item.Type != types.ItemTypePronunciation {
			continue
		}
		var speaker any
		if item.Speaker != nil {
			speaker = *item.Speaker
		}
		words = append(words, stt.SpeakerWord{Text: aws.ToString(item.Content), Speaker: speaker})
	}
	return words
}

// resultLanguage is the language of a result: the one Transcribe identified,
// or the configured one.
func (s *stream) resultLanguage(r types.Result) string {
	if s.identify {
		return string(r.LanguageCode)
	}
	return s.lang
}

// Close tears down the event stream, letting go of the loop while it waits for
// the stream's writer to close.
func (s *stream) Close() error {
	var err error
	tasks.Await(func() { err = s.es.Close() })
	return err
}
