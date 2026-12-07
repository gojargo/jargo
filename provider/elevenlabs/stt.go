package elevenlabs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// errSTTStatus is returned when the transcription API responds with a non-200
// status.
//
//nolint:gochecknoglobals // sentinel error
var errSTTStatus = errors.New("elevenlabs: unexpected stt status")

const (
	// defaultSTTBaseURL is the ElevenLabs HTTP API base.
	defaultSTTBaseURL = "https://api.elevenlabs.io"
	// defaultSTTModel is the ElevenLabs scribe transcription model.
	defaultSTTModel = "scribe_v2"
)

// STTConfig configures the ElevenLabs batch STT service. It transcribes one
// utterance per request; a turn detector upstream delimits each segment. The
// model, the language and the transcription options may also be changed while
// the pipeline runs (see STTSettings).
type STTConfig struct {
	// APIKey is the ElevenLabs API key, sent as the xi-api-key header. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the HTTP API base; empty uses the hosted API.
	BaseURL string
	// Model is the transcription model; empty uses the scribe default.
	Model string
	// Language of the audio; the zero value uses English. Mapped to
	// ElevenLabs' ISO-639-3 code. A settings update clearing the language has
	// ElevenLabs detect it.
	Language language.Language
	// TagAudioEvents includes audio events like (laughter) in the transcript;
	// nil leaves it unset.
	TagAudioEvents *bool
	// Keyterms biases transcription towards the given terms; empty applies none.
	Keyterms []string
	// NoVerbatim drops filler words, false starts and non-speech sounds from
	// the transcript (scribe_v2, scribe_v2_medical and scribe_v3); nil leaves
	// it unset.
	NoVerbatim *bool
	// Diarize annotates which speaker is talking: each contiguous speaker run of
	// a segment is emitted as its own transcript, with ElevenLabs' speaker id
	// (e.g. "speaker_0") as its speaker label. Nil leaves it unset.
	Diarize *bool
	// SpeakerFormat formats each diarized speaker run: {speaker} is the speaker
	// label, {text} the transcript text, and {speaker_number} the speaker's
	// order of first appearance in the session (1, 2, ...), e.g.
	// "{speaker}: {text}". Empty leaves the text as it is.
	SpeakerFormat string
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.ElevenLabsTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
}

// Validate reports whether the configuration is usable.
func (c STTConfig) Validate() error { return validate.Struct(c) }

// STTSettings is the part of the batch transcription configuration that can
// change while the pipeline runs. Every segment is its own request, so a change
// applies from the next segment on.
type STTSettings struct {
	settings.STT

	// TagAudioEvents includes audio events like (laughter) in the transcript.
	TagAudioEvents settings.Opt[bool] `settings:"tag_audio_events"`
	// Keyterms biases transcription towards the given terms.
	Keyterms settings.Opt[[]string] `settings:"keyterms"`
	// NoVerbatim drops filler words, false starts and non-speech sounds from
	// the transcript (scribe_v2, scribe_v2_medical and scribe_v3).
	NoVerbatim settings.Opt[bool] `settings:"no_verbatim"`
	// Diarize annotates which speaker is talking.
	Diarize settings.Opt[bool] `settings:"diarize"`
	// SpeakerFormat formats each diarized speaker run (see
	// STTConfig.SpeakerFormat).
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// newSTTSettings is the starting state, taken from what the service was built
// with.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	lang := cfg.Language
	if lang == "" {
		lang = language.English
	}
	if code := elevenlabsSTTLanguage(lang); code != "" {
		s.Language = settings.Set(code)
	}
	setOpt(&s.TagAudioEvents, cfg.TagAudioEvents)
	if len(cfg.Keyterms) > 0 {
		s.Keyterms = settings.Set(cfg.Keyterms)
	}
	setOpt(&s.NoVerbatim, cfg.NoVerbatim)
	setOpt(&s.Diarize, cfg.Diarize)
	if cfg.SpeakerFormat != "" {
		s.SpeakerFormat = settings.Set(cfg.SpeakerFormat)
	}
	return s
}

// STTService is the ElevenLabs speech-to-text service NewSTT builds.
type STTService struct {
	*stt.SegmentService
}

// NewSTT builds an ElevenLabs batch STT service. It is segmented: a turn
// detector upstream delimits each utterance, which is transcribed in one request.
func NewSTT(cfg STTConfig) *STTService {
	s := &STTService{}
	s.SegmentService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg STTConfig, opts ...stt.Option) *stt.SegmentService {
	t := newSTTTranscriber(cfg, awaitio.Client(nil))
	svc := stt.NewSegmentRunner("ElevenLabsSTT", t, cfg.SampleRate, opts...)
	t.svc = svc
	return svc
}

// newSTTTranscriber builds the transcriber, with its settings taken from cfg.
func newSTTTranscriber(cfg STTConfig, client *http.Client) *sttTranscriber {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultSTTBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	return &sttTranscriber{cfg: cfg, http: client, live: newSTTSettings(cfg)}
}

// segmentService is the part of the segmented service the transcriber builds
// its frames with. stt.SegmentService implements it.
type segmentService interface {
	UserID() string
	StartProcessingMetrics(start time.Time)
	StopProcessingMetrics(ctx context.Context, end time.Time)
	DiarizedRuns(transcript string, words []stt.SpeakerWord) []stt.DiarizedRun
}

type sttTranscriber struct {
	cfg  STTConfig
	http *http.Client
	// live is the settings store, which the service updates.
	live *STTSettings
	svc  segmentService
}

// AwaitsIO reports that every request the transcriber makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing stt.IOAwaiter.
func (t *sttTranscriber) AwaitsIO() bool { return true }

// Metadata reports ElevenLabs' time-to-final-segment latency to downstream
// processors.
func (t *sttTranscriber) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(t.cfg.TTFSP99, stt.ElevenLabsTTFSP99), Model: t.cfg.Model}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (t *sttTranscriber) Settings() any { return t.live }

// ServiceLanguage names a language the way ElevenLabs does, implementing
// stt.LanguageNamer.
func (t *sttTranscriber) ServiceLanguage(l language.Language) string { return elevenlabsSTTLanguage(l) }

// elevenlabsSTTLanguages are the languages ElevenLabs transcribes, each under
// its ISO-639-3 code.
//
//nolint:gochecknoglobals // read-only lookup table
var elevenlabsSTTLanguages = map[language.Language]string{
	language.Afrikaans:           "afr",
	language.Amharic:             "amh",
	language.Arabic:              "ara",
	language.Armenian:            "hye",
	language.Assamese:            "asm",
	language.Asturian:            "ast",
	language.Azerbaijani:         "aze",
	language.Belarusian:          "bel",
	language.Bengali:             "ben",
	language.Bosnian:             "bos",
	language.Bulgarian:           "bul",
	language.Burmese:             "mya",
	language.YueChineseCantonese: langYue,
	language.Catalan:             "cat",
	language.Cebuano:             "ceb",
	language.Chichewa:            "nya",
	language.Croatian:            "hrv",
	language.Czech:               "ces",
	language.Danish:              "dan",
	language.Dutch:               "nld",
	language.English:             "eng",
	language.Estonian:            "est",
	language.Filipino:            "fil",
	language.Finnish:             "fin",
	language.French:              "fra",
	language.Fulah:               "ful",
	language.Galician:            "glg",
	language.Ganda:               "lug",
	language.Georgian:            "kat",
	language.German:              "deu",
	language.Greek:               "ell",
	language.Gujarati:            "guj",
	language.Hausa:               "hau",
	language.Hebrew:              "heb",
	language.Hindi:               "hin",
	language.Hungarian:           "hun",
	language.Icelandic:           "isl",
	language.Igbo:                "ibo",
	language.Indonesian:          "ind",
	language.Irish:               "gle",
	language.Italian:             "ita",
	language.Japanese:            "jpn",
	language.Javanese:            "jav",
	language.Kabuverdianu:        "kea",
	language.Kannada:             "kan",
	language.Kazakh:              "kaz",
	language.Khmer:               "khm",
	language.Korean:              "kor",
	language.Kurdish:             "kur",
	language.Kyrgyz:              "kir",
	language.Lao:                 "lao",
	language.Latvian:             "lav",
	language.Lingala:             "lin",
	language.Lithuanian:          "lit",
	language.Luo:                 "luo",
	language.Luxembourgish:       "ltz",
	language.Macedonian:          "mkd",
	language.Malay:               "msa",
	language.Malayalam:           "mal",
	language.Maltese:             "mlt",
	language.Chinese:             "zho",
	language.Maori:               "mri",
	language.Marathi:             "mar",
	language.Mongolian:           "mon",
	language.Nepali:              "nep",
	language.NorthernSotho:       "nso",
	language.Norwegian:           "nor",
	language.Occitan:             "oci",
	language.Odia:                "ori",
	language.Pashto:              "pus",
	language.Persian:             "fas",
	language.Polish:              "pol",
	language.Portuguese:          "por",
	language.Punjabi:             "pan",
	language.Romanian:            "ron",
	language.Russian:             "rus",
	language.Serbian:             "srp",
	language.Shona:               "sna",
	language.Sindhi:              "snd",
	language.Slovak:              "slk",
	language.Slovenian:           "slv",
	language.Somali:              "som",
	language.Spanish:             "spa",
	language.Swahili:             "swa",
	language.Swedish:             "swe",
	language.Tamil:               "tam",
	language.Tajik:               "tgk",
	language.Telugu:              "tel",
	language.Thai:                "tha",
	language.Turkish:             "tur",
	language.Ukrainian:           "ukr",
	language.Umbundu:             "umb",
	language.Urdu:                "urd",
	language.Uzbek:               "uzb",
	language.Vietnamese:          "vie",
	language.Welsh:               "cym",
	language.Wolof:               "wol",
	language.Xhosa:               "xho",
	language.Zulu:                "zul",
}

// elevenlabsSTTLanguage maps a language to ElevenLabs' ISO-639-3 transcription
// code. A regional variant resolves through its base language, and a language
// not verified with ElevenLabs is sent by its base code and logged. The zero
// language is "" (auto-detect).
func elevenlabsSTTLanguage(l language.Language) string {
	if l == "" {
		return ""
	}
	return language.Resolve(l, elevenlabsSTTLanguages, true)
}

// writeFields writes the transcription form fields, omitting optional ones that
// are unset.
func (t *sttTranscriber) writeFields(w *multipart.Writer) error {
	s := t.live
	fields := [][2]string{{"model_id", s.Model.Or(t.cfg.Model)}}
	if code := s.Language.Or(""); code != "" {
		fields = append(fields, [2]string{"language_code", code})
	}
	if v, ok := s.TagAudioEvents.Value(); ok {
		fields = append(fields, [2]string{"tag_audio_events", strconv.FormatBool(v)})
	}
	for _, kt := range s.Keyterms.Or(nil) {
		fields = append(fields, [2]string{"keyterms", kt})
	}
	if v, ok := s.NoVerbatim.Value(); ok {
		fields = append(fields, [2]string{"no_verbatim", strconv.FormatBool(v)})
	}
	if v, ok := s.Diarize.Value(); ok {
		fields = append(fields, [2]string{"diarize", strconv.FormatBool(v)})
	}
	for _, f := range fields {
		if err := w.WriteField(f[0], f[1]); err != nil {
			return err
		}
	}
	return nil
}

// sttResult is the part of a transcription result the service reads.
type sttResult struct {
	Text         string    `json:"text"`
	LanguageCode string    `json:"language_code"`
	Words        []sttWord `json:"words"`
}

type sttWord struct {
	Text      string `json:"text"`
	Type      string `json:"type"`
	SpeakerID string `json:"speaker_id"`
}

// transcribe uploads the segment as a WAV file and returns the result, raw and
// decoded.
func (t *sttTranscriber) transcribe(ctx context.Context, wav []byte) (map[string]any, sttResult, error) {
	var result sttResult
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	part, err := w.CreateFormFile("file", "audio.wav")
	if err != nil {
		return nil, result, err
	}
	if _, err = part.Write(wav); err != nil {
		return nil, result, err
	}
	if err = t.writeFields(w); err != nil {
		return nil, result, err
	}
	if err = w.Close(); err != nil {
		return nil, result, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.cfg.BaseURL+"/v1/speech-to-text", &body)
	if err != nil {
		return nil, result, err
	}
	req.Header.Set("xi-api-key", t.cfg.APIKey)
	req.Header.Set("Content-Type", w.FormDataContentType())

	resp, err := t.http.Do(req)
	if err != nil {
		return nil, result, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, result, errclass.NewHTTPStatusError(resp.StatusCode,
			fmt.Errorf("%w %d: %s", errSTTStatus, resp.StatusCode, msg))
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, result, err
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, result, err
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, result, err
	}
	return raw, result, nil
}

// RunSTT transcribes one segment, implementing stt.SegmentRunner. It yields a
// TranscriptionFrame per transcript (one per speaker run when diarization is
// on), labeled with the language ElevenLabs detected, nothing when nothing was
// heard, and an ErrorFrame on failure.
func (t *sttTranscriber) RunSTT(ctx context.Context, pcm []byte, sampleRate int) iter.Seq[frames.Frame] {
	return func(yield func(frames.Frame) bool) {
		t.svc.StartProcessingMetrics(time.Time{})
		raw, result, err := t.transcribe(ctx, audio.PCMToWAV(pcm, sampleRate, 1))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			ef := frames.NewErrorFrame(fmt.Sprintf("Unknown error occurred: %v", err))
			ef.Err = err
			yield(ef)
			return
		}
		t.svc.StopProcessingMetrics(ctx, time.Time{})
		text := strings.TrimSpace(result.Text)
		if text == "" {
			return
		}
		detected := result.LanguageCode
		if detected == "" {
			detected = "eng"
		}
		slog.Debug("elevenlabs transcription", "text", text)

		var words []stt.SpeakerWord
		if t.live.Diarize.Or(false) {
			// Spacing and audio events carry no speaker of their own.
			words = []stt.SpeakerWord{}
			for _, w := range result.Words {
				if w.Type != "word" {
					continue
				}
				var speaker any
				if w.SpeakerID != "" {
					speaker = w.SpeakerID
				}
				words = append(words, stt.SpeakerWord{Text: w.Text, Speaker: speaker})
			}
		}
		timestamp := frames.NowTimestamp()
		for _, run := range t.svc.DiarizedRuns(text, words) {
			f := frames.NewTranscriptionFrame(run.Text, t.svc.UserID(), timestamp)
			f.Language = detected
			f.Result = raw
			f.Speaker = run.Speaker
			if !yield(f) {
				return
			}
		}
	}
}

var (
	_ stt.SegmentRunner  = (*sttTranscriber)(nil)
	_ stt.SettingsHolder = (*sttTranscriber)(nil)
	_ stt.LanguageNamer  = (*sttTranscriber)(nil)
)
