package polly

import (
	"context"
	"encoding/xml"
	"errors"
	"io"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/polly"
	"github.com/aws/aws-sdk-go-v2/service/polly/types"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/ttsstream"
	"github.com/gojargo/jargo/service/tts"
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

// TTSService is the Amazon Polly text-to-speech service NewTTS builds.
type TTSService struct {
	*tts.Base
}

// NewTTS builds an Amazon Polly TTS service.
func NewTTS(cfg Config) *TTSService {
	s := &TTSService{}
	s.Base = buildTTS(cfg, tts.WithSelf(s))
	return s
}

// buildTTS builds the service NewTTS returns, registering the
// service opts names as the processor the pipeline runs.
func buildTTS(cfg Config, opts ...tts.Option) *tts.Base {
	if cfg.Voice == "" {
		cfg.Voice = defaultVoice
	}
	if cfg.Language == "" {
		cfg.Language = defaultLanguage
	}
	syn := &synthesizer{OutputRate: tts.NewOutputRate(cfg.SampleRate), cfg: cfg, live: newTTSSettings(cfg)}
	opts = append([]tts.Option{tts.WithPushStartFrame(true), tts.WithPushStopFrames(true)}, opts...)
	return tts.New("PollyTTS", syn, opts...)
}

// synthesizer runs on the session's loop (see AwaitsIO). The SDK waits in ways
// no HTTP client given to it can let go of the loop for: a retry sleeps on a
// timer of its own, callers wait on a channel for a credentials refresh they
// share, and the configuration is read from files. So each SDK call is
// awaited whole, and the audio is read with each read letting go.
type synthesizer struct {
	// OutputRate is the rate the service runs at: the configured one, or the
	// pipeline's.
	tts.OutputRate
	cfg Config
	// live is what a caller may change while the pipeline runs, and what every
	// request is built from. Updates and requests both run on the session's
	// loop, so a request never sees an update half applied.
	live *TTSSettings
	// optFns adjust the client as it is built. Tests point it at a local
	// server this way.
	optFns []func(*polly.Options)

	// client is built on first use and reused across syntheses. It is only
	// touched on the loop.
	client *polly.Client
}

// pollyRate is the rate Polly is asked for, and its audio is stamped with: PCM
// comes at 8 or 16 kHz, so 8 kHz when the service runs at 8000 and 16 kHz
// otherwise. The base resamples it to the service's rate.
func (s *synthesizer) pollyRate() int {
	if s.Rate() == 8000 {
		return 8000
	}
	return 16000
}

// AwaitsIO reports that every wait of the synthesizer lets go of the session's
// loop, so the base calls it on the loop (see tts.IOAwaiter).
func (s *synthesizer) AwaitsIO() bool { return true }

// RunTTS requests speech for text and streams the raw PCM downstream.
func (s *synthesizer) RunTTS(ctx context.Context, text, _ string, yield func(f frames.Frame) error) error {
	rate := s.pollyRate()
	emit := ttsstream.PCMYielder(yield, rate)
	client, err := s.pollyClient(ctx)
	if err != nil {
		return err
	}
	var out *polly.SynthesizeSpeechOutput
	tasks.Await(func() { out, err = client.SynthesizeSpeech(ctx, s.live.request(text, rate)) })
	if err != nil {
		return err
	}
	defer tasks.Await(func() { _ = out.AudioStream.Close() })
	tts.StartUsageMetrics(ctx, text)

	audio := awaitio.Reader(out.AudioStream)
	buf := make([]byte, readChunk)
	for {
		n, err := audio.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if perr := emit(chunk); perr != nil {
				return perr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// pollyClient lazily loads AWS config (which may read the environment, shared
// config files or instance metadata) and caches a client. The config is
// loaded letting go of the loop, and a client another synthesis built
// meanwhile is kept.
func (s *synthesizer) pollyClient(ctx context.Context) (*polly.Client, error) {
	if s.client != nil {
		return s.client, nil
	}
	var (
		awsCfg aws.Config
		err    error
	)
	tasks.Await(func() { awsCfg, err = awsconfig.LoadDefaultConfig(ctx, s.cfg.loadOptions()...) })
	if err != nil {
		return nil, err
	}
	if s.client == nil {
		s.client = polly.NewFromConfig(awsCfg, s.optFns...)
	}
	return s.client, nil
}

// request builds the SynthesizeSpeech input for text at sampleRate, from the
// settings as they stand.
func (s *TTSSettings) request(text string, sampleRate int) *polly.SynthesizeSpeechInput {
	in := &polly.SynthesizeSpeechInput{
		Text:         aws.String(s.ssml(text)),
		TextType:     types.TextTypeSsml,
		OutputFormat: types.OutputFormatPcm,
		VoiceId:      types.VoiceId(s.Voice.Or("")),
		SampleRate:   aws.String(strconv.Itoa(sampleRate)),
	}
	if engine := s.Engine.Or(""); engine != "" {
		in.Engine = types.Engine(engine)
	}
	if names := s.LexiconNames.Or(nil); len(names) > 0 {
		in.LexiconNames = names
	}
	return in
}

// ssml wraps text in an SSML document carrying the language and, when set, the
// prosody controls. Pitch applies only to the standard engine.
func (s *TTSSettings) ssml(text string) string {
	var b strings.Builder
	b.WriteString("<speak><lang xml:lang='")
	b.WriteString(s.Language.Or(""))
	b.WriteString("'>")

	var prosody []string
	if pitch := s.Pitch.Or(""); s.Engine.Or("") == "standard" && pitch != "" {
		prosody = append(prosody, "pitch='"+pitch+"'")
	}
	if rate := s.Rate.Or(""); rate != "" {
		prosody = append(prosody, "rate='"+rate+"'")
	}
	if volume := s.Volume.Or(""); volume != "" {
		prosody = append(prosody, "volume='"+volume+"'")
	}
	if len(prosody) > 0 {
		b.WriteString("<prosody ")
		b.WriteString(strings.Join(prosody, " "))
		b.WriteString(">")
	}
	// The reserved characters are escaped so arbitrary text cannot break the
	// document: Polly rejects a malformed one outright rather than reading
	// around it, so an ampersand in a reply would fail the whole sentence.
	if err := xml.EscapeText(&b, []byte(text)); err != nil {
		// EscapeText only fails when the writer does, and a strings.Builder
		// never does.
		b.WriteString(text)
	}
	if len(prosody) > 0 {
		b.WriteString("</prosody>")
	}
	b.WriteString("</lang></speak>")
	return b.String()
}
