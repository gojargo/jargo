package sarvam

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/internal/query"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

const (
	realtimeURL = "wss://api.sarvam.ai/speech-to-text-realtime/ws"
	// defaultRealtimeModel follows Sarvam's current default. The endpoint takes
	// it without the -realtime suffix its predecessor carries.
	defaultRealtimeModel = "saaras:v4"
	// realtimeConnectionTimeout is how long to wait, by default, for the server's
	// session.begin after the handshake before treating the connection as
	// failed.
	realtimeConnectionTimeout = 10 * time.Second
	// realtimeChunk is how much audio goes out per message. Sarvam's
	// stream_type selects the server's flush profile and says nothing about how
	// often the client sends, so the cadence is fixed and transcript latency
	// does not scale with the chosen profile.
	realtimeChunk = 50 * time.Millisecond
	// rejectedSettingsCloseCode is the close code Sarvam uses when it rejects
	// a connection parameter (model, language, VAD tuning) or the account is
	// not enabled for it.
	rejectedSettingsCloseCode websocket.StatusCode = 4000
	// RealtimeAutoLanguage asks Sarvam to detect the language of each
	// utterance, as RealtimeSTTConfig.Language.
	RealtimeAutoLanguage language.Language = "auto"
	// RealtimeEndpointingVAD leaves turn boundaries to Sarvam's own voice
	// activity detection.
	RealtimeEndpointingVAD = "vad"
	// RealtimeEndpointingManual has the pipeline's VAD mark turn boundaries.
	RealtimeEndpointingManual = "manual"
)

// The realtime protocol's event names.
const (
	rtEventSessionBegin = "session.begin"
	rtEventSessionEnd   = "session.end"
	rtEventSpeechStart  = "vad.speech_start"
	rtEventSpeechEnd    = "vad.speech_end"
	rtEventPartial      = "transcript.partial"
	rtEventFinal        = "transcript.final"
	rtEventConfigured   = "config.updated"
	rtEventError        = "error"
	rtEventPong         = "pong"

	rtSendAudio        = "audio_input"
	rtSendSpeechStart  = "speech_start"
	rtSendSpeechEnd    = "speech_end"
	rtSendConfigUpdate = "config.update"
	rtSendEnd          = "end"
	rtSendPing         = "ping"

	rtFieldLanguageCode = "language_code"
)

// The settings names, as an update spells them.
const (
	rtFieldStreamType          = "stream_type"
	rtFieldMode                = "mode"
	rtFieldPrompt              = "prompt"
	rtFieldThreshold           = "threshold"
	rtFieldKeyterms            = "keyterms"
	rtFieldSilenceDurationMs   = "silence_duration_ms"
	rtFieldMinSpeechDurationMs = "min_speech_duration_ms"
	rtFieldLanguage            = "language"
)

//nolint:gochecknoglobals // fixed tables
var (
	// rtRuntimeConfigFields are what a config.update accepts. Of these,
	// language_code, stream_type, mode and prompt are applied by the server at
	// the next utterance boundary. keyterms travels as a JSON array here,
	// unlike the JSON-encoded string the connection query takes.
	rtRuntimeConfigFields = []string{
		rtFieldLanguageCode, rtFieldStreamType, rtFieldMode, rtFieldPrompt, rtFieldKeyterms,
		rtFieldThreshold, rtFieldSilenceDurationMs, rtFieldMinSpeechDurationMs,
	}
	// rtSupportedLanguages are the language codes the realtime endpoint names.
	rtSupportedLanguages = []string{
		string(language.EnglishIN), string(language.HindiIN), string(language.BengaliIN),
		string(language.KannadaIN), string(language.MalayalamIN), string(language.MarathiIN),
		string(language.OdiaIN), string(language.PunjabiIN), string(language.TamilIN),
		string(language.TeluguIN), string(language.GujaratiIN), string(language.AssameseIN),
		string(language.UrduIN), "ne-IN", string(language.KonkaniIN), "ks-IN",
		string(language.SindhiIN), "sa-IN", "sat-IN", "mni-IN", "brx-IN",
		string(language.MaithiliIN), "doi-IN",
	}

	// rtErrorCodeCategories categorize the code of a fatal error event that
	// carries no status code. Sarvam closes a rejected key, a rate limit and an
	// exhausted quota alike with 1003, so the event, not the close code, says
	// whether retrying can help.
	rtErrorCodeCategories = map[string]errclass.Category{
		"invalid_subscription_key": errclass.Authentication,
		"beta_access_required":     errclass.Authorization,
		"invalid_model":            errclass.InvalidRequest,
		"invalid_request":          errclass.InvalidRequest,
		"rate_limit_exceeded":      errclass.RateLimit,
		"quota_exceeded":           errclass.Quota,
	}

	// rtLanguageCodes maps a language to the code the realtime endpoint takes.
	// Several Indian languages have no name in the language catalog, so they
	// are keyed by their code.
	rtLanguageCodes = func() map[language.Language]string {
		m := map[language.Language]string{}
		for _, code := range rtSupportedLanguages {
			base, _, _ := strings.Cut(code, "-")
			m[language.Language(base)] = code
			m[language.Language(code)] = code
		}
		return m
	}()
)

// errUnsupportedSampleRate is returned for a session at a rate the realtime
// endpoint does not take. The rate holds for the session, so it is permanent.
//
//nolint:gochecknoglobals // sentinel error
var errUnsupportedSampleRate = errors.New("sarvam realtime stt: unsupported sample_rate")

// errRealtimeUnknownField is returned by UpdateConfig for a field Sarvam has no
// config.update setting for.
//
//nolint:gochecknoglobals // sentinel error
var errRealtimeUnknownField = errors.New("sarvam realtime stt: unknown config.update field")

// RealtimeSTTConfig configures the Sarvam realtime STT service. The values
// Sarvam only reads when a connection opens are fields here; the ones it also
// takes on a running session (see RealtimeSTTSettings) are the starting
// settings.
type RealtimeSTTConfig struct {
	// APIKey is the Sarvam API subscription key. Required.
	APIKey string `validate:"required"`
	// URL overrides the realtime WebSocket endpoint.
	URL string
	// Endpointing says which side detects turn boundaries: "vad" (the default)
	// for Sarvam's own detection, or "manual" for the pipeline's, whose VAD
	// boundaries then reach Sarvam as speech_start and speech_end. It decides
	// the turn strategies the service recommends, which are announced once, so
	// it is fixed for the life of the service.
	Endpointing string `validate:"omitempty,oneof=vad manual"`
	// SampleRate is the input audio sample rate, 8000 or 16000; 0 takes the
	// transport's rate, which must then be one of those.
	SampleRate int `validate:"omitempty,oneof=8000 16000"`
	// ReturnTimestamps asks for segment offsets on final transcripts.
	ReturnTimestamps bool
	// PrefixPaddingMs is the VAD prefix padding, sent only under "vad"
	// endpointing; nil leaves it to Sarvam.
	PrefixPaddingMs *int
	// ShouldInterrupt barges in when Sarvam detects user speech; nil enables
	// it. It is passed along to the user turn strategies this service
	// recommends, which own the interruption; strategies the application
	// configures itself override the recommendation and this setting with it.
	ShouldInterrupt *bool

	// Model is "saaras:v4" (the default) or the beta-gated
	// "saaras:v3-realtime".
	Model string `validate:"omitempty,oneof=saaras:v3-realtime saaras:v4"`
	// Language is the language transcribed; the zero value uses en-IN and
	// RealtimeAutoLanguage has Sarvam detect it per utterance. A code the
	// service does not know is sent as it is.
	Language language.Language
	// StreamType is the server's streaming cadence: "fast", "balanced" (the
	// default) or "simulated". Sarvam's own vocabulary is left to it, so a
	// value it rejects reaches the pipeline as an error.
	StreamType string
	// Mode is the task: "transcribe" (the default), "translate", "verbatim",
	// "translit" or "codemix".
	Mode string
	// Prompt is an optional decoding prompt.
	Prompt string
	// Keyterms are the initial recognition hints for saaras:v4: at most 50
	// terms of 64 characters each, one phrase per item. Nil sends none; an
	// empty list is sent as one. They change mid-call through the Keyterms
	// setting.
	Keyterms []string
	// Threshold is the VAD sensitivity, SilenceDurationMs the silence that ends
	// speech and MinSpeechDurationMs the shortest speech, all sent only under
	// "vad" endpointing; nil leaves each to Sarvam.
	Threshold           *float64
	SilenceDurationMs   *int
	MinSpeechDurationMs *int

	// Keepalive holds an idle session open with Sarvam's ping event; the zero
	// value sends none.
	Keepalive stt.KeepaliveOptions
	// TTFSP99 overrides the measured transcript latency the turn strategies
	// size their wait by; nil uses stt.SarvamRealtimeTTFSP99.
	TTFSP99 *time.Duration
	// ConnectionTimeout is how long to wait for the server's session.begin after the
	// handshake before treating the
	// connection as failed; zero waits 10 seconds.
	ConnectionTimeout time.Duration `validate:"omitempty,min=0"`
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable. Sarvam's own
// vocabulary (languages, modes, stream types, VAD ranges) is left to the
// server, which rejects a bad value on the wire.
func (c RealtimeSTTConfig) Validate() error { return validate.Struct(c) }

// RealtimeSTTSettings is what can change while the pipeline runs. Every field
// reaches a running session through a config.update, without reconnecting; a
// cleared language asks Sarvam to detect it. The model is fixed for the
// connection.
type RealtimeSTTSettings struct {
	settings.STT

	// StreamType is the server's streaming cadence.
	StreamType settings.Opt[string] `settings:"stream_type"`
	// Mode is the task.
	Mode settings.Opt[string] `settings:"mode"`
	// Prompt is the decoding prompt.
	Prompt settings.Opt[string] `settings:"prompt"`
	// Keyterms are the recognition hints for saaras:v4: at most 50 terms of 64
	// characters each, one phrase per item. Cleared, or an empty list, clears
	// them.
	Keyterms settings.Opt[[]string] `settings:"keyterms"`
	// Threshold is the VAD sensitivity.
	Threshold settings.Opt[float64] `settings:"threshold"`
	// SilenceDurationMs is the silence that ends speech.
	SilenceDurationMs settings.Opt[int] `settings:"silence_duration_ms"`
	// MinSpeechDurationMs is the shortest speech.
	MinSpeechDurationMs settings.Opt[int] `settings:"min_speech_duration_ms"`
}

// RealtimeSTTService is the Sarvam realtime speech-to-text service
// NewRealtimeSTT builds.
type RealtimeSTTService struct {
	*stt.StreamService

	c *realtimeConnector
}

// NewRealtimeSTT builds a Sarvam realtime STT service. It streams audio to
// Sarvam's realtime endpoint and maps its VAD and transcript events into
// frames.
//
// Under "vad" endpointing the server drives turn boundaries; under "manual" the
// pipeline does, so it needs a VAD whose boundaries reach the service, without
// which Sarvam never sends a final transcript. Either way the pipeline's VAD
// times transcription latency, from where the speech really ended.
//
// A dropped socket is reopened in the background unless reconnection is turned
// off, and audio arriving while it is down is not transcribed. An utterance
// lives in one connection, so one cut short by a drop ends with the transcript
// received so far. Settings Sarvam rejects are a permanent invalid-request
// error rather than retried, and once the service stops trying it is no longer
// usable, so a switcher can move on.
func NewRealtimeSTT(cfg RealtimeSTTConfig) *RealtimeSTTService {
	s := &RealtimeSTTService{}
	s.StreamService, s.c = buildRealtimeSTT(cfg, stt.WithSelf(s))
	return s
}

// buildRealtimeSTT builds the service NewRealtimeSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildRealtimeSTT(cfg RealtimeSTTConfig, opts ...stt.Option) (*stt.StreamService, *realtimeConnector) {
	c := newRealtimeConnector(cfg)
	svc := stt.NewStream("SarvamRealtimeSTT", c, cfg.SampleRate, opts...)
	// The connector reports what the server sends through the service, so it
	// is classified like any other error.
	c.svc = svc
	return svc, c
}

// newRealtimeConnector builds the connector with its defaults applied and its
// settings seeded.
func newRealtimeConnector(cfg RealtimeSTTConfig) *realtimeConnector {
	if cfg.URL == "" {
		cfg.URL = realtimeURL
	}
	if cfg.Endpointing == "" {
		cfg.Endpointing = RealtimeEndpointingVAD
	}
	if cfg.Model == "" {
		cfg.Model = defaultRealtimeModel
	}
	c := &realtimeConnector{cfg: cfg, connectionTimeout: cmp.Or(cfg.ConnectionTimeout, realtimeConnectionTimeout)}
	c.live = c.newSettings()
	return c
}

// newSettings is the starting state, taken from what the service was built
// with.
func (c *realtimeConnector) newSettings() *RealtimeSTTSettings {
	cfg := c.cfg
	s := &RealtimeSTTSettings{}
	s.Model = settings.Set(cfg.Model)
	switch cfg.Language {
	case "":
		s.Language = settings.Set(string(language.EnglishIN))
	case RealtimeAutoLanguage:
		s.Language = settings.Cleared[string]()
	default:
		s.Language = settings.Set(c.initialLanguage(cfg.Language))
	}
	s.StreamType = settings.Set(cmpOr(cfg.StreamType, "balanced"))
	s.Mode = settings.Set(cmpOr(cfg.Mode, "transcribe"))
	s.Prompt = optString(cfg.Prompt)
	if cfg.Keyterms != nil {
		// The settings hold the keyterms as they were given.
		s.Keyterms = settings.Set(slices.Clone(cfg.Keyterms))
	} else {
		s.Keyterms = settings.Cleared[[]string]()
	}
	s.Threshold = optPtr(cfg.Threshold)
	s.SilenceDurationMs = optPtr(cfg.SilenceDurationMs)
	s.MinSpeechDurationMs = optPtr(cfg.MinSpeechDurationMs)
	return s
}

// initialLanguage names a configured language the way Sarvam does, leaving a
// code the catalog does not know as it is, as an update does.
func (c *realtimeConnector) initialLanguage(l language.Language) string {
	if !slices.Contains(language.All(), l) {
		return string(l)
	}
	return c.ServiceLanguage(l)
}

func cmpOr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func optString(v string) settings.Opt[string] {
	if v == "" {
		return settings.Cleared[string]()
	}
	return settings.Set(v)
}

func optPtr[T any](v *T) settings.Opt[T] {
	if v == nil {
		return settings.Cleared[T]()
	}
	return settings.Set(*v)
}

type realtimeConnector struct {
	cfg RealtimeSTTConfig
	// live is what may change while the pipeline runs.
	live *RealtimeSTTSettings
	// svc is the service this connector drives, for reporting what the server
	// sends over the connection.
	svc *stt.StreamService
	// connectionTimeout bounds the wait for session.begin: the configured
	// ConnectionTimeout, or the default.
	connectionTimeout time.Duration

	// mu guards the session and the manual turn below.
	mu     sync.Mutex
	stream *realtimeStream
	// manualTurnOpen records that the pipeline opened a manual-endpointing turn
	// it has not closed yet. It outlives a session: Sarvam ignores a
	// speech_end whose speech_start went to the session before, so a new one
	// is told the turn has started.
	manualTurnOpen bool
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *realtimeConnector) Settings() any { return c.live }

// ServiceLanguage names a language the way the realtime endpoint does,
// implementing stt.LanguageNamer.
func (c *realtimeConnector) ServiceLanguage(l language.Language) string {
	return language.Resolve(l, rtLanguageCodes, false)
}

// UpdateSettings sends what changed to the running session in a config.update,
// without reconnecting. A setting the endpoint takes only when a connection
// opens is reported as not applied.
func (c *realtimeConnector) UpdateSettings(ctx context.Context, changed settings.Changed) (bool, error) {
	handled := append([]string{rtFieldLanguage}, rtRuntimeConfigFields...)
	if rest := changed.Except(handled...); len(rest) > 0 && c.svc != nil {
		c.svc.WarnUnhandledUpdatedSettings(ctx, rest)
	}
	payload := map[string]any{}
	for _, name := range rtRuntimeConfigFields {
		if changed.Has(name) {
			payload[name] = c.settingValue(name)
		}
	}
	if changed.Has(rtFieldLanguage) {
		payload[rtFieldLanguageCode] = c.languageCode()
	}
	if len(payload) == 0 {
		return false, nil
	}
	if s := c.currentStream(); s != nil {
		if _, err := s.sendConfigUpdate(payload); err != nil {
			slog.Warn("sending a sarvam config.update failed", "err", err)
		}
	}
	return false, nil
}

// settingValue is a config.update field's value as the settings hold it; a
// cleared one goes out as null.
func (c *realtimeConnector) settingValue(name string) any {
	var v any
	switch name {
	case rtFieldStreamType:
		v = c.live.StreamType.AsAny()
	case rtFieldMode:
		v = c.live.Mode.AsAny()
	case rtFieldPrompt:
		v = c.live.Prompt.AsAny()
	case rtFieldKeyterms:
		v = c.live.Keyterms.AsAny()
	case rtFieldThreshold:
		v = c.live.Threshold.AsAny()
	case rtFieldSilenceDurationMs:
		v = c.live.SilenceDurationMs.AsAny()
	case rtFieldMinSpeechDurationMs:
		v = c.live.MinSpeechDurationMs.AsAny()
	}
	return v
}

// languageCode is the language_code Sarvam is sent for the configured
// language: "auto" when none is set.
func (c *realtimeConnector) languageCode() string {
	if l, ok := c.live.Language.Value(); ok && l != "" {
		return l
	}
	return string(RealtimeAutoLanguage)
}

// UpdateConfig sends a config.update carrying fields to the running session,
// without reconnecting, and records the values in the service's settings so a
// later update compares against what the server was told. The fields are
// Sarvam's own names: language_code (with "auto" to detect), stream_type,
// mode, prompt, keyterms (a []string, sent as a JSON array), threshold,
// silence_duration_ms and min_speech_duration_ms.
// A connection-only value, or a name Sarvam has no setting for, is refused
// whole, before anything is sent.
//
// Like any code acting on a running session, call it on the session's loop.
func (s *RealtimeSTTService) UpdateConfig(fields map[string]any) error {
	return s.c.updateConfig(fields)
}

func (c *realtimeConnector) updateConfig(fields map[string]any) error {
	if len(fields) == 0 {
		return nil
	}
	var unknown []string
	for name := range fields {
		if !slices.Contains(rtRuntimeConfigFields, name) {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return fmt.Errorf("%w: %s", errRealtimeUnknownField, strings.Join(unknown, ", "))
	}
	// The store follows what the server was told, or a later update compares
	// against a stale value and skips one the server needs. The delta is built
	// first, so a value of the wrong type is refused before anything is sent.
	values := maps.Clone(fields)
	if code, ok := values[rtFieldLanguageCode]; ok {
		delete(values, rtFieldLanguageCode)
		if code == string(RealtimeAutoLanguage) {
			code = nil
		}
		values[rtFieldLanguage] = code
	}
	if terms, ok := values[rtFieldKeyterms].([]string); ok && terms != nil {
		// The store keeps its own copy, untouched by what the caller does with
		// the list afterwards.
		values[rtFieldKeyterms] = slices.Clone(terms)
	}
	delta := &RealtimeSTTSettings{}
	if err := settings.FromMap(delta, values); err != nil {
		return err
	}
	stream := c.currentStream()
	if stream == nil {
		return nil
	}
	sent, err := stream.sendConfigUpdate(fields)
	if err != nil || !sent {
		return err
	}
	_, err = settings.Apply(c.live, delta)
	return err
}

// currentStream is the open session, or nil.
func (c *realtimeConnector) currentStream() *realtimeStream {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stream
}

// forget clears s as the open session, once it has closed.
func (c *realtimeConnector) forget(s *realtimeStream) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stream == s {
		c.stream = nil
	}
}

func (c *realtimeConnector) setManualTurnOpen(open bool) {
	c.mu.Lock()
	c.manualTurnOpen = open
	c.mu.Unlock()
}

func (c *realtimeConnector) manual() bool { return c.cfg.Endpointing == RealtimeEndpointingManual }

// reconnects reports whether a dropped session is reopened.
func (c *realtimeConnector) reconnects() bool {
	return c.cfg.Websocket.ReconnectOnError == nil || *c.cfg.Websocket.ReconnectOnError
}

// Metadata recommends external turn strategies under "vad" endpointing: Sarvam
// decides the turn boundaries and the service proposes them. Under "manual" the
// pipeline supplies them, so its own strategies are left in place.
func (c *realtimeConnector) Metadata() stt.Metadata {
	m := stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.SarvamRealtimeTTFSP99),
		Model:   c.live.Model.Or(c.cfg.Model),
	}
	if !c.manual() {
		m.UserTurnStrategies = turns.ExternalStrategies(
			turns.ExternalStrategiesConfig{EnableInterruptions: c.cfg.ShouldInterrupt})
	}
	return m
}

// Keepalive holds an idle session open, when the configuration asks for it.
func (c *realtimeConnector) Keepalive() stt.KeepaliveOptions { return c.cfg.Keepalive }

// ClassifyError says a session at a rate the endpoint does not take is a
// request that will keep being refused.
func (c *realtimeConnector) ClassifyError(err error) errclass.Category {
	if errors.Is(err, errUnsupportedSampleRate) {
		return errclass.InvalidRequest
	}
	return errclass.Unset
}

// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *realtimeConnector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

// AwaitsIO reports that everything the sessions wait on is their wsutil
// connection, which lets go of the session's loop, so the service calls them
// on the loop. It implements stt.IOAwaiter.
func (c *realtimeConnector) AwaitsIO() bool { return true }

// query builds the connection's query string for the given sample rate.
func (c *realtimeConnector) query(sampleRate int) url.Values {
	q := url.Values{}
	q.Set(rtFieldLanguageCode, c.languageCode())
	q.Set(rtFieldStreamType, c.live.StreamType.Or(""))
	q.Set("endpointing", c.cfg.Endpointing)
	q.Set("encoding", "linear16")
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	q.Set("model", c.live.Model.Or(c.cfg.Model))
	q.Set(rtFieldMode, c.live.Mode.Or(""))
	q.Set("return_timestamps", strconv.FormatBool(c.cfg.ReturnTimestamps))
	if terms, ok := c.live.Keyterms.Value(); ok && terms != nil {
		if encoded, err := json.Marshal(terms); err == nil {
			q.Set(rtFieldKeyterms, string(encoded))
		}
	}
	if v, ok := c.live.Prompt.Value(); ok && v != "" {
		q.Set(rtFieldPrompt, v)
	}
	if !c.manual() {
		query.SetIntOpt(q, "prefix_padding_ms", c.cfg.PrefixPaddingMs)
		query.SetFloatOpt(q, rtFieldThreshold, c.live.Threshold.Ptr())
		query.SetIntOpt(q, rtFieldSilenceDurationMs, c.live.SilenceDurationMs.Ptr())
		query.SetIntOpt(q, rtFieldMinSpeechDurationMs, c.live.MinSpeechDurationMs.Ptr())
	}
	return q
}

// Connect opens a realtime session. The server confirms it with session.begin,
// which the read loop waits for (see Recv).
func (c *realtimeConnector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	if sampleRate != 8000 && sampleRate != 16000 {
		return nil, fmt.Errorf("%w '%d'. Allowed values: 8000, 16000", errUnsupportedSampleRate, sampleRate)
	}
	header := http.Header{}
	header.Set("API-SUBSCRIPTION-KEY", c.cfg.APIKey)
	conn, err := c.cfg.Websocket.Dial(ctx, c.cfg.URL+"?"+c.query(sampleRate).Encode(), header, readLimitSTT)
	if err != nil {
		return nil, err
	}
	s := &realtimeStream{
		c: c, conn: conn, ctx: ctx, sampleRate: sampleRate, connectWait: c.connectionTimeout,
	}
	c.mu.Lock()
	c.stream = s
	resume := c.manualTurnOpen && c.manual()
	c.mu.Unlock()
	// A manual turn the pipeline opened on the session before is still open.
	if resume {
		if err := s.writeEvent(rtSendSpeechStart); err != nil {
			slog.Debug("sarvam realtime stt: reopening the manual turn failed", "err", err)
		}
	}
	return s, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *realtimeConnector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

// pushError reports a problem on the pipeline under category, Unset leaving
// it to the shared classification.
func (c *realtimeConnector) pushError(ctx context.Context, msg string, err error, category errclass.Category) {
	if c.svc == nil {
		return
	}
	var opts []processor.ErrorOption
	if category != errclass.Unset {
		opts = append(opts, processor.WithErrorCategory(category))
	}
	c.svc.PushError(ctx, msg, err, opts...)
}

// realtimeStream is one realtime session.
type realtimeStream struct {
	c           *realtimeConnector
	conn        *wsutil.Conn
	ctx         context.Context //nolint:containedctx // mirrors the STT stream lifetime
	sampleRate  int
	connectWait time.Duration

	// Read loop only.
	confirmed bool
	pending   []stt.Result
	requestID string

	// mu guards the state below, which the read loop and the audio path share.
	mu sync.Mutex
	// buf holds audio short of a whole chunk.
	buf []byte
	// speechActive records that Sarvam reported speech starting and not yet
	// ending. An utterance lives in one session, so this is what ends it when
	// the session does first.
	speechActive bool
	// audioPosition is how many bytes of audio the session has sent, counted
	// from its own start, as Sarvam counts its positions.
	audioPosition int
	// speechEndPosition is where in the session's audio, in seconds, the last
	// utterance ended; nil while one is in flight. The final transcript
	// reports it.
	speechEndPosition *float64
	// partial is the latest partial transcript with no final after it yet,
	// pushed if the session closes before the final arrives, and partialRaw the
	// event it came in.
	partial    *stt.Result
	partialRaw map[string]any
	closed     bool
}

// realtimeMessage is the part of a server event the service reads.
type realtimeMessage struct {
	Event     string `json:"event"`
	Text      string `json:"text"`
	Language  string `json:"language"`
	RequestID string `json:"request_id"`
}

// Send buffers the audio and sends it in chunks of a fixed length, as
// base64 JSON audio_input events. Audio that arrives once the connection is no
// longer open is dropped.
func (s *realtimeStream) Send(audio []byte) error {
	if len(audio) == 0 || s.conn.Closed() {
		return nil
	}
	size := s.chunkSize()
	for {
		s.mu.Lock()
		s.buf = append(s.buf, audio...)
		audio = nil
		if len(s.buf) < size {
			s.mu.Unlock()
			return nil
		}
		chunk := slices.Clone(s.buf[:size])
		s.buf = s.buf[size:]
		s.mu.Unlock()
		if err := s.sendChunk(chunk); err != nil {
			return err
		}
	}
}

// SendErrorMessage implements stt.SendErrorReporter: a failed send of audio is
// reported as an error, not only logged.
func (s *realtimeStream) SendErrorMessage(err error) string {
	return "Sarvam realtime STT send failed: " + err.Error()
}

// chunkSize is how many bytes of 16-bit mono audio make one chunk.
func (s *realtimeStream) chunkSize() int {
	return int(float64(s.sampleRate*2) * realtimeChunk.Seconds())
}

func (s *realtimeStream) sendChunk(chunk []byte) error {
	sent, err := s.writeJSON(struct {
		Event string `json:"event"`
		Audio string `json:"audio"`
	}{rtSendAudio, base64.StdEncoding.EncodeToString(chunk)})
	if err != nil || !sent {
		return err
	}
	s.mu.Lock()
	s.audioPosition += len(chunk)
	s.mu.Unlock()
	return nil
}

// duration is how long n bytes of the session's audio play for, in seconds.
func (s *realtimeStream) duration(n int) float64 {
	if s.sampleRate <= 0 {
		return 0
	}
	return float64(n) / float64(s.sampleRate*2)
}

// flush sends the audio held short of a whole chunk. Late audio on a socket the
// server already dropped is reported, and must not break the turn boundary or
// the teardown that follows it.
func (s *realtimeStream) flush() {
	s.mu.Lock()
	chunk := s.buf
	s.buf = nil
	s.mu.Unlock()
	if len(chunk) == 0 || s.conn.Closed() {
		return
	}
	if err := s.sendChunk(chunk); err != nil {
		s.c.pushError(s.ctx, "Sarvam realtime STT flush failed: "+err.Error(), err, errclass.Unset)
	}
}

func (s *realtimeStream) writeEvent(event string) error {
	_, err := s.writeJSON(map[string]string{"event": event})
	return err
}

// writeJSON sends v as a JSON event if the connection is open, reporting
// whether it went out.
func (s *realtimeStream) writeJSON(v any) (bool, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return false, err
	}
	return s.conn.WriteIfOpen(s.ctx, websocket.MessageText, b)
}

// sendConfigUpdate sends a config.update, reporting whether it went out: a
// session whose connection is already closed is sent nothing.
func (s *realtimeStream) sendConfigUpdate(fields map[string]any) (bool, error) {
	msg := maps.Clone(fields)
	msg["event"] = rtSendConfigUpdate
	return s.writeJSON(msg)
}

// SendKeepalive holds the session open with Sarvam's ping event, which it
// answers with a pong. The socket only takes JSON events, so the silence is
// not sent, implementing stt.KeepaliveSender.
func (s *realtimeStream) SendKeepalive([]byte) error { return s.writeEvent(rtSendPing) }

// SpeechStarted tells Sarvam a manual turn has begun, implementing
// stt.SpeechStarter. Under "vad" endpointing Sarvam finds the turns itself.
func (s *realtimeStream) SpeechStarted() {
	if !s.c.manual() {
		return
	}
	s.c.setManualTurnOpen(true)
	if err := s.writeEvent(rtSendSpeechStart); err != nil {
		slog.Debug("sarvam realtime stt: sending speech_start failed", "err", err)
	}
}

// Finalize tells Sarvam a manual turn has ended, implementing stt.Finalizer.
// The tail of the turn must reach Sarvam before the boundary, or the final
// transcript is cut short. speech_end finalizes the utterance on its own.
func (s *realtimeStream) Finalize() error {
	if !s.c.manual() {
		return nil
	}
	s.c.setManualTurnOpen(false)
	s.flush()
	return s.writeEvent(rtSendSpeechEnd)
}

// Recv waits for Sarvam to confirm the session, then reads its events until
// one carries a result.
func (s *realtimeStream) Recv() ([]stt.Result, error) {
	if !s.confirmed {
		read := func(ctx context.Context) ([]byte, error) { return s.read(ctx) }
		err := wsservice.ReceiveUntilConfirmed(s.ctx, read, s.handleUnconfirmed, s.connectWait)
		if err != nil {
			if errors.Is(err, wsservice.ErrNotConfirmed) {
				err = fmt.Errorf("sarvam realtime stt: %w", err)
			}
			return nil, s.ended(err)
		}
		s.confirmed = true
		if s.c.svc != nil {
			s.c.svc.Events().Call(s.ctx, service.EventConnected, s.c.svc.Self())
		}
	}
	if len(s.pending) > 0 {
		res := s.pending
		s.pending = nil
		return res, nil
	}
	for {
		data, err := s.read(s.ctx)
		if err != nil {
			return nil, s.ended(err)
		}
		if data == nil {
			continue
		}
		if res, _ := s.handle(data); len(res) > 0 {
			return res, nil
		}
	}
}

// read reads the next message, nil for one that is not text: the server's
// events are all JSON text.
func (s *realtimeStream) read(ctx context.Context) ([]byte, error) {
	typ, data, err := s.conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	if typ != websocket.MessageText {
		return nil, nil
	}
	return data, nil
}

// handleUnconfirmed handles one message read while the session waits for
// session.begin, and reports whether it was that.
func (s *realtimeStream) handleUnconfirmed(data []byte) (bool, error) {
	if data == nil {
		return false, nil
	}
	res, begun := s.handle(data)
	s.pending = append(s.pending, res...)
	return begun, nil
}

// ended handles the error that ended the session's reads and returns it.
//
// A close rejecting the connection's settings is reported as the permanent
// invalid-request error it is, unless the service is already unusable: a fatal
// error event that came first has already said why. With reconnection off the
// session is not reopened, so the service has no transcripts left to give.
func (s *realtimeStream) ended(err error) error {
	if s.isClosed() || s.ctx.Err() != nil {
		return err
	}
	var ce websocket.CloseError
	if errors.As(err, &ce) && ce.Code == rejectedSettingsCloseCode && s.c.svc != nil && s.c.svc.Usable() {
		s.c.pushError(s.ctx, "Sarvam realtime STT rejected the connection: "+ce.Reason, err,
			errclass.InvalidRequest)
	}
	if !s.c.reconnects() && s.c.svc != nil {
		s.c.svc.SetUsable(s.ctx, false)
	}
	return err
}

// handle handles one server event, returning the results it carries and
// whether it confirmed the session.
func (s *realtimeStream) handle(data []byte) ([]stt.Result, bool) {
	var m realtimeMessage
	if err := json.Unmarshal(data, &m); err != nil {
		slog.Warn("sarvam realtime stt: received a message that is not JSON", "message", string(data))
		return nil, false
	}
	// Only the endpointer in charge sets turn boundaries. Under manual
	// endpointing the pipeline owns them, and the server's VAD telemetry would
	// compete with the boundaries it already produces.
	vad := !s.c.manual()
	switch m.Event {
	case rtEventSessionBegin:
		s.requestID = m.RequestID
		slog.Info("sarvam realtime stt: session.begin", "request_id", s.requestID)
		return nil, true
	case rtEventSpeechStart:
		if vad {
			return s.speechStarted(), false
		}
	case rtEventSpeechEnd:
		if vad {
			return s.completeUtterance(), false
		}
	case rtEventPartial:
		return s.partialTranscript(m, data), false
	case rtEventFinal:
		return s.finalTranscript(m, data), false
	case rtEventSessionEnd:
		if m.RequestID != "" {
			s.requestID = m.RequestID
		}
		return s.completeUtterance(), false
	case rtEventError:
		s.reportError(data)
	case rtEventConfigured, rtEventPong:
		slog.Debug("sarvam realtime stt: acknowledgement", "event", m.Event)
	default:
		slog.Debug("sarvam realtime stt: unhandled event", "event", m.Event)
	}
	return nil, false
}

func (s *realtimeStream) speechStarted() []stt.Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.speechActive {
		return nil
	}
	s.speechActive = true
	s.speechEndPosition = nil
	return []stt.Result{{Speech: stt.SpeechStarted}}
}

// completeUtterance ends the utterance in flight: on vad.speech_end, and on a
// session or connection ending mid-utterance, where the server never sends that
// boundary.
func (s *realtimeStream) completeUtterance() []stt.Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.speechActive {
		return nil
	}
	s.speechActive = false
	end := s.duration(s.audioPosition)
	s.speechEndPosition = &end
	return []stt.Result{{Speech: stt.SpeechStopped}}
}

func (s *realtimeStream) partialTranscript(m realtimeMessage, data []byte) []stt.Result {
	text := strings.TrimSpace(m.Text)
	if text == "" {
		return nil
	}
	raw := decodeEvent(data)
	r := stt.Result{Text: text, Language: s.frameLanguage(m.Language), Raw: s.resultPayload(raw)}
	s.mu.Lock()
	s.partial = &r
	s.partialRaw = raw
	s.mu.Unlock()
	return []stt.Result{r}
}

func (s *realtimeStream) finalTranscript(m realtimeMessage, data []byte) []stt.Result {
	s.mu.Lock()
	s.partial = nil
	s.partialRaw = nil
	s.mu.Unlock()
	text := strings.TrimSpace(m.Text)
	if text == "" {
		// A blank final still consumed audio, and it is the billing event.
		if s.c.svc != nil {
			s.c.svc.EmitSTTUsageMetrics(s.ctx)
		}
		return nil
	}
	return []stt.Result{{
		Text: text, Final: true, EndOfTurn: true, Language: s.frameLanguage(m.Language),
		Raw: s.finalPayload(decodeEvent(data)),
	}}
}

// decodeEvent is a server event as the JSON object it is.
func decodeEvent(data []byte) map[string]any {
	var m map[string]any
	_ = json.Unmarshal(data, &m)
	return m
}

// resultPayload is the result a transcript carries: the event Sarvam sent, with
// the session's request id when the event has none, and a confidence of 1 when
// it has no numeric one (language_confidence scores the language detection,
// never the recognition).
func (s *realtimeStream) resultPayload(event map[string]any) map[string]any {
	payload := maps.Clone(event)
	if payload == nil {
		payload = map[string]any{}
	}
	if _, ok := payload["request_id"]; !ok && s.requestID != "" {
		payload["request_id"] = s.requestID
	}
	if _, ok := payload["confidence"].(float64); !ok {
		payload["confidence"] = 1.0
	}
	return payload
}

// finalPayload is the result a final transcript carries: resultPayload's, with
// where in the session's audio the utterance ended (nil when that is unknown).
func (s *realtimeStream) finalPayload(event map[string]any) map[string]any {
	payload := s.resultPayload(event)
	s.mu.Lock()
	end := s.speechEndPosition
	s.mu.Unlock()
	var position any
	if end != nil {
		position = *end
	}
	payload["speech_end_audio_position_s"] = position
	return payload
}

// EndSession ends an utterance whose session closed before its final
// transcript, implementing stt.SessionEnder. A new session never sends the old
// one's speech end or final, so the utterance's end is proposed here, and the
// latest partial is pushed as its transcription, unfinalized since the server
// never committed it.
func (s *realtimeStream) EndSession() []stt.Result {
	res := s.completeUtterance()
	s.mu.Lock()
	partial, raw := s.partial, s.partialRaw
	s.partial, s.partialRaw = nil, nil
	s.mu.Unlock()
	if partial == nil {
		return res
	}
	slog.Debug("sarvam realtime stt: connection closed before the final transcript, using the partial")
	return append(res, stt.Result{
		Text: partial.Text, Final: true, Language: partial.Language, Raw: s.finalPayload(raw),
	})
}

// reportError reports an error event on the pipeline, as the server sent it.
func (s *realtimeStream) reportError(data []byte) {
	var m map[string]any
	_ = json.Unmarshal(data, &m)
	s.c.pushError(s.ctx, "Sarvam realtime STT error: "+string(data), nil, errorEventCategory(m))
}

// errorEventCategory categorizes an error event. Only a fatal one, which Sarvam
// sends before closing the connection, is categorized: a non-fatal one, such as
// the reply to a rejected config.update, leaves the session running and must
// not cost the service its usability. For a fatal event the HTTP-style
// status_code decides when it carries a meaning (401 for a bad key, 403 for a
// model the account cannot use, 400 for a rejected setting, 429, 402);
// otherwise its code does. Anything else is left to the shared classification.
func errorEventCategory(m map[string]any) errclass.Category {
	if fatal, ok := m["is_fatal"].(bool); !ok || !fatal {
		return errclass.Unset
	}
	if status, ok := m["status_code"].(float64); ok && status == math.Trunc(status) {
		if c := errclass.ClassifyHTTPStatusCode(int(status)); c != errclass.Unknown {
			return c
		}
	}
	if code, ok := m["code"].(string); ok {
		return rtErrorCodeCategories[code]
	}
	return errclass.Unset
}

// frameLanguage is the language a transcript is labeled with: the one Sarvam
// reported, or the configured one. Detection ("auto") and a code naming no
// known language leave it unset.
func (s *realtimeStream) frameLanguage(raw string) string {
	code := s.normalizeLanguage(raw)
	if code == string(RealtimeAutoLanguage) {
		return ""
	}
	if slices.Contains(rtSupportedLanguages, code) || slices.Contains(language.All(), language.Language(code)) {
		return code
	}
	return ""
}

// normalizeLanguage widens a bare language code Sarvam reports ("hi") to the
// regional one: the configured language when it is a variant of it, else the
// endpoint's own code for it.
func (s *realtimeStream) normalizeLanguage(code string) string {
	configured := s.c.languageCode()
	if code == "" {
		return configured
	}
	if strings.Contains(code, "-") || code == string(RealtimeAutoLanguage) {
		return code
	}
	if configured != string(RealtimeAutoLanguage) && strings.HasPrefix(configured, code+"-") {
		return configured
	}
	if regional, ok := rtLanguageCodes[language.Language(code)]; ok {
		return regional
	}
	return code
}

func (s *realtimeStream) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Close sends the audio still held and Sarvam's end event, then closes the
// socket.
func (s *realtimeStream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.c.forget(s)
	if !s.conn.Closed() {
		s.flush()
		if err := s.writeEvent(rtSendEnd); err != nil {
			slog.Debug("sarvam realtime stt: sending the end event failed", "err", err)
		}
	}
	return s.conn.Close(websocket.StatusNormalClosure, "")
}

// Websocket is the session's connection, implementing stt.WebsocketStream.
func (s *realtimeStream) Websocket() wsservice.Connection { return s.conn }

// Compile-time checks that the realtime service plugs into the stream base.
var (
	_ stt.SettingsUpdater   = (*realtimeConnector)(nil)
	_ stt.LanguageNamer     = (*realtimeConnector)(nil)
	_ stt.Describer         = (*realtimeConnector)(nil)
	_ stt.Keepaliver        = (*realtimeConnector)(nil)
	_ stt.ErrorClassifier   = (*realtimeConnector)(nil)
	_ stt.SessionEnder      = (*realtimeStream)(nil)
	_ stt.SpeechStarter     = (*realtimeStream)(nil)
	_ stt.Finalizer         = (*realtimeStream)(nil)
	_ stt.KeepaliveSender   = (*realtimeStream)(nil)
	_ stt.SendErrorReporter = (*realtimeStream)(nil)
	_ stt.WebsocketStream   = (*realtimeStream)(nil)
)
