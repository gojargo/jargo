package deepgram

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	// listenPath is the live-transcription route appended to the derived host.
	listenPath = "/v1/listen"
	// keepaliveTimeout and keepaliveInterval hold an idle session open.
	// Deepgram closes a connection that gets no audio for 10 seconds, so an
	// idle one is sent a KeepAlive message every 3 to 4 seconds.
	keepaliveTimeout  = 3 * time.Second
	keepaliveInterval = time.Second
	defaultSTTModel   = "nova-3"
	defaultEncoding   = "linear16"
	defaultChannels   = 1
)

// The messages Deepgram sends on a live transcription session. Only Results
// carries a transcript; the rest are named so that a message outside the set
// stands out as one this reader does not know about.
const (
	msgResults       = "Results"
	msgMetadata      = "Metadata"
	msgSpeechStarted = "SpeechStarted"
	msgUtteranceEnd  = "UtteranceEnd"
)

// Config configures the STT service. Fields left at their zero value fall back
// to jargo's defaults (which preserve its tuned turn detection); several of
// those defaults differ from Deepgram's own and are noted per field. Optional
// fields modeled as pointers or slices are omitted from the request when unset.
type Config struct {
	// APIKey is the Deepgram API key. Required.
	APIKey string `validate:"required"`
	// BaseURL overrides the Deepgram host, for a private or air-gapped
	// deployment. It takes a host with an optional scheme, port and path, and the
	// scheme it carries decides whether the session is opened securely: "ws://"
	// or "http://" for an insecure one, "wss://" or "https://" for a secure one,
	// and a bare host for a secure one. Empty uses Deepgram's hosted API.
	BaseURL string
	// Model is the Deepgram model; empty uses "nova-3".
	Model string
	// Language is the transcription language; empty uses English (US).
	Language language.Language
	// SampleRate is the input audio sample rate; 0 uses the transport's rate.
	SampleRate int
	// Encoding is the audio encoding; empty uses "linear16".
	Encoding string
	// Channels is the channel count; 0 uses 1.
	Channels int

	// InterimResults emits partial transcripts; nil defaults to true.
	InterimResults *bool
	// SmartFormat applies Deepgram smart formatting; nil omits the param.
	SmartFormat *bool
	// Punctuate adds punctuation; nil defaults to true.
	Punctuate *bool
	// VADEvents requests Deepgram speech/utterance events; nil omits the param.
	VADEvents *bool
	// Endpointing is the silence in ms before Deepgram's speech_final; nil omits
	// the param.
	Endpointing *int
	// UtteranceEndMs is the silence in ms before an utterance-end event; nil omits
	// the param (jargo does not consume Deepgram's UtteranceEnd events).
	UtteranceEndMs *int

	// The remaining options are omitted from the request unless set, matching
	// Deepgram's defaults.

	// Numerals converts spoken numbers to numerals.
	Numerals *bool
	// ProfanityFilter filters profanity from transcripts.
	ProfanityFilter *bool
	// Diarize labels speakers in the transcript.
	Diarize *bool
	// DetectEntities enables named-entity detection.
	DetectEntities *bool
	// Dictation converts spoken commands (e.g. "comma") to punctuation.
	Dictation *bool
	// Multichannel transcribes each channel independently.
	Multichannel *bool
	// MipOptOut opts out of Deepgram's model-improvement program.
	MipOptOut *bool
	// Version pins the model version (e.g. "latest").
	Version string
	// Keywords boosts recognition of the given terms (legacy models); each entry
	// may carry an intensifier, e.g. "snuffleupagus:5".
	Keywords []string
	// Keyterm boosts recognition of the given terms (nova-3).
	Keyterm []string
	// Redact removes the given categories of sensitive data.
	Redact []string
	// RedactUsage stores keyterm, keywords, replace, search and the extra query
	// parameters as "[REDACTED]" in Deepgram's usage records. Transcription is
	// unaffected.
	RedactUsage *bool
	// Replace applies find/replace rules to the transcript.
	Replace []string
	// Search flags occurrences of the given terms.
	Search []string
	// Tag attaches billing tags to the request.
	Tag []string
	// ExtraQuery sets arbitrary additional Deepgram query parameters not modeled
	// above; values override any param of the same name set from other fields.
	ExtraQuery map[string]string
	// Settings overrides the settings the fields above give, field by field,
	// and is applied after them: a field it does not give keeps the value they
	// set, and one given no value (settings.Cleared) leaves the parameter out.
	// A key of its Extra that names a setting it does not give sets that
	// setting; any other key is sent as a query parameter of that name.
	Settings *Settings

	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.DeepgramTTFSP99, and zero means no wait.
	TTFSP99 *time.Duration
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (cfg Config) Validate() error { return validate.Struct(cfg) }

// STTService is the Deepgram speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds a Deepgram streaming STT service.
func NewSTT(cfg Config) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg Config, opts ...stt.Option) *stt.StreamService {
	if cfg.Model == "" {
		cfg.Model = defaultSTTModel
	}
	if cfg.Language == "" {
		cfg.Language = language.EnglishUS
	}
	if cfg.Encoding == "" {
		cfg.Encoding = defaultEncoding
	}
	if cfg.Channels == 0 {
		cfg.Channels = defaultChannels
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultHost
	}
	live := newSettings(cfg)
	if cfg.Settings != nil {
		// The delta is synced first: an unset field of a delta is not given,
		// so a matching key of its Extra can still be promoted to it. On the
		// merged store every field already holds a default and the value
		// would be dropped.
		if delta, err := settings.Copy(cfg.Settings); err == nil {
			d, _ := delta.(*Settings)
			syncExtraToFields(d, d.Extra)
			if _, err := settings.Apply(live, d); err != nil {
				slog.Warn("deepgram: the configured settings could not be applied", "err", err)
			}
		}
	}
	// The store is synced too, so it holds the values that will be used.
	syncExtraToFields(live, live.Extra)
	c := &connector{cfg: cfg, live: live}
	svc := stt.NewStream("DeepgramSTT", c, cfg.SampleRate, opts...)
	// The connector is handed the service it drives, so a session can record
	// the finalize it asks for, which Deepgram's answer then confirms.
	c.svc = svc
	return svc
}

// deepgramLanguage maps a Language to Deepgram's code. Deepgram uses BCP-47
// codes directly, so the canonical code passes through unchanged.
func deepgramLanguage(l language.Language) string {
	return l.Code()
}

// BaseSTTSettings is the settings both Deepgram speech-to-text APIs accept,
// streaming and pre-recorded. Settings and SegmentedSTTSettings embed it and add
// the settings only their own API accepts.
//
// Model and Language come from settings.STT. Any other Deepgram request
// parameter can be passed through Extra, and a key of Extra that names one of
// the settings below sets that setting instead (see syncExtraToFields).
type BaseSTTSettings struct {
	settings.STT

	// DetectEntities enables named-entity detection.
	DetectEntities settings.Opt[bool] `settings:"detect_entities"`
	// Diarize labels speakers in the transcript. Each contiguous speaker run of
	// a final result goes out as its own frame, with Deepgram's speaker number
	// ("0", "1", ...) as its speaker label.
	Diarize settings.Opt[bool] `settings:"diarize"`
	// Dictation converts spoken commands (e.g. "comma") to punctuation.
	Dictation settings.Opt[bool] `settings:"dictation"`
	// Keyterm boosts recognition of the given terms (nova-3).
	Keyterm settings.Opt[[]string] `settings:"keyterm"`
	// Keywords boosts recognition of the given terms (legacy models).
	Keywords settings.Opt[[]string] `settings:"keywords"`
	// LanguageHint is one or more BCP-47 tags biasing language detection on
	// Nova-3 multilingual. Deepgram ignores it unless the request sets model
	// "nova-3" and language "multi", and rejects a tag the multilingual model
	// does not cover.
	LanguageHint settings.Opt[[]string] `settings:"language_hint"`
	// Numerals converts spoken numbers to numerals.
	Numerals settings.Opt[bool] `settings:"numerals"`
	// ProfanityFilter filters profanity from transcripts.
	ProfanityFilter settings.Opt[bool] `settings:"profanity_filter"`
	// Punctuate adds punctuation.
	Punctuate settings.Opt[bool] `settings:"punctuate"`
	// Redact removes the given categories of sensitive data.
	Redact settings.Opt[[]string] `settings:"redact"`
	// RedactUsage stores keyterm, keywords, replace, search and extra as
	// "[REDACTED]" in Deepgram's usage records, plus custom_topic and
	// custom_intent on pre-recorded requests. Transcription and the response
	// are unaffected.
	RedactUsage settings.Opt[bool] `settings:"redact_usage"`
	// Replace applies find/replace rules to the transcript.
	Replace settings.Opt[[]string] `settings:"replace"`
	// Search flags occurrences of the given terms.
	Search settings.Opt[[]string] `settings:"search"`
	// SmartFormat applies Deepgram smart formatting.
	SmartFormat settings.Opt[bool] `settings:"smart_format"`
	// Version is the model version to transcribe with, e.g. a dated
	// standard-model version such as "2021-03-17.0" or a custom model's version
	// id. No value omits the parameter, leaving Deepgram on "latest".
	Version settings.Opt[string] `settings:"version"`
	// SpeakerFormat formats each diarized speaker run: {speaker} is the
	// speaker label, {text} the transcript text, and {speaker_number} the
	// speaker's order of first appearance in the session (1, 2, ...), e.g.
	// "{speaker}: {text}". No value leaves the text as it is. It is applied
	// locally, so changing it does not reopen the session.
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// localSTTFields are the settings applied locally to transcripts. They are
// never sent to Deepgram, and changing one needs no new session.
//
//nolint:gochecknoglobals // a fixed set
var localSTTFields = []string{"speaker_format"}

// Settings is the part of the Deepgram configuration that can change while the
// pipeline runs. It is the same set the provider itself treats as changeable;
// everything else about the connection, the endpoint, the encoding, the channel
// count, is fixed when the service is built.
//
// A change to any of it but the local SpeakerFormat reopens the transcription
// session, because Deepgram takes these as query parameters when the session
// opens and has no way to be told about them afterwards.
type Settings struct {
	BaseSTTSettings

	// Endpointing is the silence in ms before Deepgram's speech_final.
	Endpointing settings.Opt[int] `settings:"endpointing"`
	// InterimResults emits partial transcripts.
	InterimResults settings.Opt[bool] `settings:"interim_results"`
	// UtteranceEndMs is the silence in ms before an utterance-end event.
	UtteranceEndMs settings.Opt[int] `settings:"utterance_end_ms"`
}

// newSettings is the starting state, taken from what the service was built with.
func newSettings(cfg Config) *Settings {
	s := &Settings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Set(deepgramLanguage(cfg.Language))
	// The two that default to on when the caller says nothing.
	s.InterimResults = settings.Set(boolOr(cfg.InterimResults, true))
	s.Punctuate = settings.Set(boolOr(cfg.Punctuate, true))
	setOptBool(&s.SmartFormat, cfg.SmartFormat)
	setOptBool(&s.Numerals, cfg.Numerals)
	setOptBool(&s.ProfanityFilter, cfg.ProfanityFilter)
	setOptBool(&s.Diarize, cfg.Diarize)
	setOptBool(&s.DetectEntities, cfg.DetectEntities)
	setOptBool(&s.Dictation, cfg.Dictation)
	setOptBool(&s.RedactUsage, cfg.RedactUsage)
	setOptInt(&s.Endpointing, cfg.Endpointing)
	setOptInt(&s.UtteranceEndMs, cfg.UtteranceEndMs)
	setOptSlice(&s.Keywords, cfg.Keywords)
	setOptSlice(&s.Keyterm, cfg.Keyterm)
	setOptSlice(&s.Redact, cfg.Redact)
	setOptSlice(&s.Replace, cfg.Replace)
	setOptSlice(&s.Search, cfg.Search)
	if cfg.Version != "" {
		s.Version = settings.Set(cfg.Version)
	}
	return s
}

func boolOr(v *bool, def bool) bool {
	if v != nil {
		return *v
	}
	return def
}

func setOptBool(o *settings.Opt[bool], v *bool) {
	if v != nil {
		*o = settings.Set(*v)
	}
}

func setOptInt(o *settings.Opt[int], v *int) {
	if v != nil {
		*o = settings.Set(*v)
	}
}

func setOptSlice(o *settings.Opt[[]string], v []string) {
	if len(v) > 0 {
		*o = settings.Set(v)
	}
}

func setOptFloat(o *settings.Opt[float64], v *float64) {
	if v != nil {
		*o = settings.Set(*v)
	}
}

// query builds the live-transcription query string for the given sample rate.
func (cfg *Config) query(sampleRate int, live *Settings) url.Values {
	q := url.Values{}
	q.Set("encoding", cfg.Encoding)
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	q.Set("channels", strconv.Itoa(cfg.Channels))

	// Fixed when the service is built: Deepgram takes them at the session, and
	// the provider does not treat them as changeable.
	setBoolOpt(q, "vad_events", cfg.VADEvents)
	setBoolOpt(q, "multichannel", cfg.Multichannel)
	setBoolOpt(q, "mip_opt_out", cfg.MipOptOut)
	addAll(q, "tag", cfg.Tag)

	// Changeable while the pipeline runs.
	setStrOpt(q, "model", live.Model.Or(""))
	setStrOpt(q, "language", live.Language.Or(""))
	setOptQueryBool(q, "interim_results", live.InterimResults)
	setOptQueryBool(q, "smart_format", live.SmartFormat)
	setOptQueryBool(q, "punctuate", live.Punctuate)
	setOptQueryInt(q, "endpointing", live.Endpointing)
	setOptQueryInt(q, "utterance_end_ms", live.UtteranceEndMs)
	setOptQueryBool(q, "numerals", live.Numerals)
	setOptQueryBool(q, "profanity_filter", live.ProfanityFilter)
	setOptQueryBool(q, "diarize", live.Diarize)
	setOptQueryBool(q, "detect_entities", live.DetectEntities)
	setOptQueryBool(q, "dictation", live.Dictation)
	addAll(q, "keywords", live.Keywords.Or(nil))
	addAll(q, "keyterm", live.Keyterm.Or(nil))
	addAll(q, "redact", live.Redact.Or(nil))
	setOptQueryBool(q, "redact_usage", live.RedactUsage)
	addAll(q, "replace", live.Replace.Or(nil))
	addAll(q, "search", live.Search.Or(nil))
	addAll(q, "language_hint", live.LanguageHint.Or(nil))
	setStrOpt(q, "version", live.Version.Or(""))

	// Any remaining values in Extra, the keys that name no setting.
	for key, value := range live.Extra {
		if value == nil {
			continue
		}
		for _, v := range queryValues(value) {
			q.Add(key, v)
		}
	}

	for k, v := range cfg.ExtraQuery {
		q.Set(k, v)
	}
	return q
}

// setOptQueryBool sets key only when the setting carries a value.
func setOptQueryBool(q url.Values, key string, o settings.Opt[bool]) {
	if v, ok := o.Value(); ok {
		q.Set(key, strconv.FormatBool(v))
	}
}

// setOptQueryInt sets key only when the setting carries a value.
func setOptQueryInt(q url.Values, key string, o settings.Opt[int]) {
	if v, ok := o.Value(); ok {
		q.Set(key, strconv.Itoa(v))
	}
}

// setBoolOpt sets key only when v is non-nil.
func setBoolOpt(q url.Values, key string, v *bool) {
	if v != nil {
		q.Set(key, strconv.FormatBool(*v))
	}
}

// setStrOpt sets key only when v is non-empty.
func setStrOpt(q url.Values, key, v string) {
	if v != "" {
		q.Set(key, v)
	}
}

// addAll appends each value under key, preserving repeated query parameters.
func addAll(q url.Values, key string, vals []string) {
	for _, v := range vals {
		q.Add(key, v)
	}
}

type connector struct {
	cfg Config
	// live is what may change while the pipeline runs. The service serializes
	// reading it here against applying an update, so a session is never opened
	// from a half-written change.
	live *Settings
	// closeStreamTimeout bounds telling Deepgram a session is ending; zero
	// takes wsutil.DefaultCloseTimeout. Held here so a test can shorten it.
	closeStreamTimeout time.Duration
	// svc is the service this connector drives, for recording the finalizes
	// its sessions ask for. It is nil for a connector built outside NewSTT.
	svc *stt.StreamService
}

// requestFinalize records with the service that Deepgram was asked to
// finalize, so the answer marked from_finalize confirms it.
func (c *connector) requestFinalize() {
	if c.svc != nil {
		c.svc.RequestFinalize()
	}
}

// Metadata reports the model transcription is billed against, and the
// transcript latency the turn strategies size their wait by.
func (c *connector) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.DeepgramTTFSP99), Model: c.live.Model.Or(c.cfg.Model)}
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *connector) Settings() any { return c.live }

// PrepareSettings promotes the keys of an update's Extra that name a setting to
// that setting, implementing stt.SettingsPreparer.
func (c *connector) PrepareSettings(delta any) error {
	if d, ok := delta.(*Settings); ok {
		syncExtraToFields(d, d.Extra)
	}
	return nil
}

// UpdateSettings keeps the store unambiguous after an update, and asks for the
// session to be reopened whenever anything but a local setting changed.
// Deepgram takes the rest as query parameters when the session opens, so a
// change reaches it only by opening another.
func (c *connector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	syncExtraToFields(c.live, c.live.Extra)
	return len(changed.Except(localSTTFields...)) > 0, nil
}

// ServiceLanguage names a language the way Deepgram does. It uses BCP-47 codes
// directly, so the canonical code passes through unchanged.
func (c *connector) ServiceLanguage(l language.Language) string {
	return deepgramLanguage(l)
}

// Connect dials the live transcription WebSocket for the given sample rate.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	q := c.cfg.query(sampleRate, c.live)

	header := http.Header{}
	header.Set("Authorization", authToken(c.cfg.APIKey))
	header.Set("User-Agent", jargo.UserAgent())

	wsURL, _ := deriveDeepgramURLs(c.cfg.BaseURL)
	conn, err := c.cfg.Websocket.Dial(ctx, wsURL+listenPath+"?"+q.Encode(), header, 0)
	if err != nil {
		return nil, err
	}
	return &stream{
		conn: conn, ctx: ctx, closeWait: c.closeStreamTimeout,
		requestFinalize: c.requestFinalize,
		diarize:         c.live.Diarize.Or(false),
	}, nil
}

// Keepalive asks the base to hold an idle session open, implementing
// stt.Keepaliver.
func (c *connector) Keepalive() stt.KeepaliveOptions {
	return stt.KeepaliveOptions{Timeout: keepaliveTimeout, Interval: keepaliveInterval}
}

type stream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// closeWait bounds telling Deepgram the session is ending.
	closeWait time.Duration
	// requestFinalize records a finalize asked for with the service; nil for a
	// stream built outside Connect.
	requestFinalize func()
	// diarize is whether the session labels speakers, which splits a final
	// result into one transcript per speaker run.
	diarize bool
}

// dgMessage is the subset of Deepgram's live transcription result we use.
type dgMessage struct {
	Type    string `json:"type"`
	Channel struct {
		Alternatives []struct {
			Transcript string       `json:"transcript"`
			Languages  []string     `json:"languages"`
			Words      []listenWord `json:"words"`
		} `json:"alternatives"`
	} `json:"channel"`
	IsFinal bool `json:"is_final"`
	// FromFinalize marks the result Deepgram sends in answer to a Finalize,
	// which is what says the utterance is closed rather than merely transcribed
	// this far.
	FromFinalize bool `json:"from_finalize"`
}

// Send writes a chunk of PCM audio as a binary frame.
func (s *stream) Send(audio []byte) error {
	return s.conn.Write(s.ctx, websocket.MessageBinary, audio)
}

// Recv reads the next result. The transcript that closes an utterance is the
// one Deepgram sends in answer to a Finalize, which it marks with from_finalize.
//
// The other messages a session sends carry no transcript and are skipped; one of
// a type this reader does not know about is logged before it is skipped, since
// that is where a session that has stopped transcribing shows itself. A message
// that does not parse at all ends the session, which the read loop then reopens:
// the session is talking in something other than what was agreed, and there is
// nothing to be gained by reading the rest of it.
func (s *stream) Recv() ([]stt.Result, error) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m dgMessage
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("deepgram: reading the session message: %w", err)
		}
		switch m.Type {
		case msgResults:
		case msgMetadata, msgSpeechStarted, msgUtteranceEnd:
			// Nothing here consumes them: the turn machinery runs on the
			// transcripts and on the pipeline's own speech detection.
			continue
		default:
			slog.Warn("skipping an unknown deepgram message", "type", m.Type)
			continue
		}
		if len(m.Channel.Alternatives) == 0 {
			continue
		}
		text := m.Channel.Alternatives[0].Transcript
		// A finalize Deepgram answers with nothing left to say still confirms
		// the flush: its own endpointing sent the transcript before the
		// finalize was asked for, and the confirmation is what closes the
		// utterance that transcript belongs to.
		confirms := m.IsFinal && m.FromFinalize
		if text == "" && !confirms {
			continue
		}
		var raw map[string]any
		_ = json.Unmarshal(data, &raw)
		alt := m.Channel.Alternatives[0]
		var lang string
		if len(alt.Languages) > 0 {
			lang = alt.Languages[0]
		}
		r := stt.Result{
			Text: text, Final: m.IsFinal, FromFinalize: m.FromFinalize,
			PushFinalized: text == "" && confirms, Language: lang, Raw: raw,
		}
		if !m.IsFinal || text == "" {
			return []stt.Result{r}, nil
		}
		return stt.TranscriptionRuns(s.speakerRuns(text, alt.Words), r), nil
	}
}

// speakerRuns splits a final transcript by speaker when the session labels
// speakers, nil when it does not or the words cannot be matched to it.
func (s *stream) speakerRuns(text string, words []listenWord) []stt.SpeakerRun {
	if !s.diarize {
		return nil
	}
	speakerWords := make([]stt.SpeakerWord, 0, len(words))
	for _, w := range words {
		word := w.PunctuatedWord
		if word == "" {
			word = w.Word
		}
		var speaker any
		if w.Speaker != nil {
			speaker = *w.Speaker
		}
		speakerWords = append(speakerWords, stt.SpeakerWord{Text: word, Speaker: speaker})
	}
	runs := stt.SpeakerRuns(text, speakerWords)
	if len(runs) == 0 {
		slog.Debug("deepgram stt: could not split the result by speaker, emitting it unsplit")
	}
	return runs
}

// Finalize asks Deepgram to transcribe what it is holding rather than wait on
// its own endpointing, which is what the VAD reporting the speech ended calls
// for. The request is recorded with the service before it goes out, and
// Deepgram answers with a result marked from_finalize, which confirms it and is
// what closes the utterance.
//
// https://developers.deepgram.com/docs/finalize
func (s *stream) Finalize() error {
	if s.requestFinalize != nil {
		s.requestFinalize()
	}
	return s.conn.Write(s.ctx, websocket.MessageText, []byte(`{"type":"Finalize"}`))
}

// SendKeepalive sends Deepgram's KeepAlive message in place of the silence,
// so the silence is not billed, implementing stt.KeepaliveSender.
func (s *stream) SendKeepalive([]byte) error {
	return s.conn.Write(s.ctx, websocket.MessageText, []byte(`{"type":"KeepAlive"}`))
}

// Close asks Deepgram to flush and then closes the socket. An open session
// holds one of the account's concurrent connections, so the socket is closed
// whether or not the ask went out (see sendCloseStream).
func (s *stream) Close() error {
	open := sendCloseStream(s.ctx, s.conn, s.closeWait)
	if !open {
		return nil
	}
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *stream) Websocket() wsservice.Connection {
	return s.conn
}

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *connector) AwaitsIO() bool { return true }
