package assemblyai

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/internal/query"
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
	// maxAgentContext is the longest agent_context sent. AssemblyAI keeps a
	// rolling budget of about this many characters of carryover context, so a
	// longer value is clipped, keeping its end.
	maxAgentContext = 1500
	// updateConfiguration is the message that changes a live session.
	updateConfiguration = "UpdateConfiguration"
	// modeManual is the mode that leaves every turn end to the ForceEndpoint.
	modeManual = "manual"
	// sttAudioChunk is how much audio goes out per message.
	sttAudioChunk = 50 * time.Millisecond
	// minAudioChunk is the shortest audio chunk AssemblyAI accepts: a shorter
	// one is refused with error 3007.
	minAudioChunk = 20 * time.Millisecond
	// minLanguageConfidence is the confidence a detected language needs to
	// label a transcript; below it the transcript is labeled English.
	minLanguageConfidence = 0.7
	// forcedMinTurnSilence is the turn silence, in ms, a U3 Pro model ends a
	// turn on when the pipeline decides the turns, so its finals come as soon
	// as they can.
	forcedMinTurnSilence = 100
	// forcedUniversalMinTurnSilence and forcedUniversalEndOfTurnConfidence do
	// the same for the models that are not U3 Pro, which turn their semantic
	// turn detection off.
	forcedUniversalMinTurnSilence      = 160
	forcedUniversalEndOfTurnConfidence = 1.0
)

// EventEndOfTurn fires when AssemblyAI ends a turn, after the turn's final
// transcript has been pushed, with that transcript (speaker formatted when
// diarization is on):
//
//	event.On(svc.Events(), assemblyai.EventEndOfTurn,
//	    func(ctx context.Context, transcript string) { ... })
//
// With VADForceTurnEndpoint on (the default) it fires on every turn AssemblyAI
// finalizes, so possibly several times per user turn.
const EventEndOfTurn = "on_end_of_turn"

// The message types read from the session.
const (
	msgTurn          = "Turn"
	msgSpeechStarted = "SpeechStarted"
	msgTermination   = "Termination"
	msgError         = "Error"
)

// sttErrorCodeCategories are the categories of the codes an Error message
// carries; any other code is errclass.Unknown. 3006 and 3007 reject the
// session's own settings or audio, so they recur on every reconnect until the
// configuration changes.
//
//nolint:gochecknoglobals // read-only lookup table
var sttErrorCodeCategories = map[int]errclass.Category{
	1008: errclass.Authentication,
	3006: errclass.InvalidRequest,
	3007: errclass.InvalidRequest,
	3009: errclass.RateLimit,
}

// The settings names, as an update spells them.
const (
	fieldAgentContext  = "agent_context"
	fieldLanguageCodes = "language_codes"
	fieldSpeakerFormat = "speaker_format"
)

// unassignedSpeakers are the labels AssemblyAI gives a turn or a word whose
// speaker is not assigned yet.
//
//nolint:gochecknoglobals // fixed table
var unassignedSpeakers = []string{"PENDING", "UNKNOWN"}

// STTService is the AssemblyAI speech-to-text service NewSTT builds.
type STTService struct {
	*stt.StreamService
}

// NewSTT builds an AssemblyAI streaming STT service.
func NewSTT(cfg Config) *STTService {
	s := &STTService{}
	s.StreamService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg Config, opts ...stt.Option) *stt.StreamService {
	c := newConnector(cfg)
	c.cfg.warnLanguageSettings()
	c.cfg.warnU3ProSettings()
	svc := stt.NewStream("AssemblyAISTT", c, cfg.SampleRate, opts...)
	svc.Events().Register(EventEndOfTurn, false)
	// The connector reports through the service it drives.
	c.svc = svc
	return svc
}

// newConnector builds the connector with its defaults applied and its settings
// seeded.
func newConnector(cfg Config) *connector {
	cfg = cfg.withDefaults()
	live := newSTTSettings(cfg)
	// Manual mode leaves the turn silences to the server: MaxTurnSilence is its
	// only turn end, a fallback for when no ForceEndpoint arrives.
	manual := usesManualMode(live, cfg.forceTurns())
	if cfg.forceTurns() && !manual {
		forceTurnSettings(live, isU3ProModel(cfg.Model))
	}
	return &connector{cfg: cfg, live: live, manualMode: manual}
}

// usesManualMode reports whether a session with these settings runs in mode
// "manual". An explicit "manual" always does. With the mode unset, the
// pipeline deciding the turns uses manual mode on a model that supports it,
// except with speaker labels, where the server keeps its own turn detection.
func usesManualMode(s *STTSettings, forceTurns bool) bool {
	mode := s.Mode.Or("")
	if mode == modeManual {
		return true
	}
	return forceTurns && mode == "" && isManualModeModel(s.Model.Or("")) && !s.SpeakerLabels.Or(false)
}

// withDefaults fills the unset fields that have a default.
func (cfg Config) withDefaults() Config {
	if cfg.BaseURL == "" {
		cfg.BaseURL = wsBase
	}
	if cfg.Encoding == "" {
		cfg.Encoding = defaultEncoding
	}
	if cfg.Model == "" {
		cfg.Model = defaultModel
	}
	return cfg
}

// STTSettings is what can change while the pipeline runs. AssemblyAI reads
// almost all of it when a connection opens, so a change reopens the session.
// The agent context and the declared languages are the exceptions: a change to
// either is sent to the open session. The speaker format is applied here to
// the transcripts, so changing it needs neither. The fields are described on
// Config.
type STTSettings struct {
	settings.STT

	FormattedFinals              settings.Opt[bool]                `settings:"formatted_finals"`
	WordFinalizationMaxWaitTime  settings.Opt[int]                 `settings:"word_finalization_max_wait_time"`
	EndOfTurnConfidenceThreshold settings.Opt[float64]             `settings:"end_of_turn_confidence_threshold"`
	MinTurnSilence               settings.Opt[int]                 `settings:"min_turn_silence"`
	MaxTurnSilence               settings.Opt[int]                 `settings:"max_turn_silence"`
	KeytermsPrompt               settings.Opt[[]string]            `settings:"keyterms_prompt"`
	Prompt                       settings.Opt[string]              `settings:"prompt"`
	LanguageDetection            settings.Opt[bool]                `settings:"language_detection"`
	LanguageCode                 settings.Opt[string]              `settings:"language_code"`
	LanguageCodes                settings.Opt[[]language.Language] `settings:"language_codes"`
	FormatTurns                  settings.Opt[bool]                `settings:"format_turns"`
	SpeakerLabels                settings.Opt[bool]                `settings:"speaker_labels"`
	MaxSpeakers                  settings.Opt[int]                 `settings:"max_speakers"`
	SpeakerFormat                settings.Opt[string]              `settings:"speaker_format"`
	FilterProfanity              settings.Opt[bool]                `settings:"filter_profanity"`
	VADThreshold                 settings.Opt[float64]             `settings:"vad_threshold"`
	Domain                       settings.Opt[string]              `settings:"domain"`
	ContinuousPartials           settings.Opt[bool]                `settings:"continuous_partials"`
	InterruptionDelay            settings.Opt[int]                 `settings:"interruption_delay"`
	AgentContext                 settings.Opt[string]              `settings:"agent_context"`
	PreviousContextNTurns        settings.Opt[int]                 `settings:"previous_context_n_turns"`
	VoiceFocus                   settings.Opt[string]              `settings:"voice_focus"`
	VoiceFocusThreshold          settings.Opt[float64]             `settings:"voice_focus_threshold"`
	Mode                         settings.Opt[string]              `settings:"mode"`
}

// newSTTSettings is the starting state, taken from what the service was built
// with.
func newSTTSettings(cfg Config) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Set(string(language.English))
	s.FormattedFinals = settings.Set(boolOr(cfg.FormattedFinals, true))
	s.WordFinalizationMaxWaitTime = optPtr(cfg.WordFinalizationMaxWaitTime)
	s.EndOfTurnConfidenceThreshold = optPtr(cfg.EndOfTurnConfidenceThreshold)
	s.MinTurnSilence = optPtr(cfg.MinTurnSilence)
	s.MaxTurnSilence = optPtr(cfg.MaxTurnSilence)
	s.KeytermsPrompt = settings.Cleared[[]string]()
	if cfg.KeytermsPrompt != nil {
		s.KeytermsPrompt = settings.Set(slices.Clone(cfg.KeytermsPrompt))
	}
	s.Prompt = optString(cfg.Prompt)
	s.LanguageDetection = optPtr(cfg.LanguageDetection)
	s.LanguageCode = optString(assemblyaiLanguage(cfg.Language))
	s.LanguageCodes = settings.Cleared[[]language.Language]()
	if len(cfg.LanguageCodes) > 0 {
		s.LanguageCodes = settings.Set(slices.Clone(cfg.LanguageCodes))
	}
	s.FormatTurns = settings.Set(boolOr(cfg.FormatTurns, true))
	s.SpeakerLabels = optPtr(cfg.SpeakerLabels)
	s.MaxSpeakers = optPtr(cfg.MaxSpeakers)
	s.SpeakerFormat = optString(cfg.SpeakerFormat)
	s.FilterProfanity = optPtr(cfg.FilterProfanity)
	s.VADThreshold = optPtr(cfg.VADThreshold)
	s.Domain = optString(cfg.Domain)
	s.ContinuousPartials = settings.Set(boolOr(cfg.ContinuousPartials, true))
	s.InterruptionDelay = optPtr(cfg.InterruptionDelay)
	s.AgentContext = optString(cfg.AgentContext)
	s.PreviousContextNTurns = optPtr(cfg.PreviousContextNTurns)
	s.VoiceFocus = optString(cfg.VoiceFocus)
	s.VoiceFocusThreshold = optPtr(cfg.VoiceFocusThreshold)
	s.Mode = optString(cfg.Mode)
	return s
}

// forceTurnSettings makes AssemblyAI return its finals as soon as it can, for
// the pipeline's turn detection to decide where the turn ends; the VAD stop is
// the ceiling. A U3 Pro model ends a turn on its minimum silence, 100 ms unless
// set, with the maximum always matching it so the two do not both detect the
// turn; a maximum that was set is overridden, with a warning. Any other model
// has its semantic turn detection turned off and a minimum silence of 160 ms.
// It is not used in manual mode, which leaves the settings as given.
func forceTurnSettings(s *STTSettings, u3Pro bool) {
	if u3Pro {
		silence := s.MinTurnSilence.Or(forcedMinTurnSilence)
		if maxSilence, ok := s.MaxTurnSilence.Value(); ok {
			slog.Warn("assemblyai: MaxTurnSilence is overridden to match MinTurnSilence while "+
				"VADForceTurnEndpoint is on, so AssemblyAI and the pipeline do not both detect the turn; "+
				"turn VADForceTurnEndpoint off to use it as it is",
				"max_turn_silence", maxSilence, "sent", silence)
		}
		s.MinTurnSilence = settings.Set(silence)
		s.MaxTurnSilence = settings.Set(silence)
		return
	}
	s.EndOfTurnConfidenceThreshold = settings.Set(forcedUniversalEndOfTurnConfidence)
	s.MinTurnSilence = settings.Set(forcedUniversalMinTurnSilence)
}

func boolOr(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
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

type connector struct {
	cfg Config
	// live is what may change while the pipeline runs. Sessions are opened
	// from it, and updates applied to it, on the session's loop.
	live *STTSettings
	// svc is the service this connector drives, nil for one built outside
	// NewSTT.
	svc *stt.StreamService
	// manualMode is whether sessions are opened in mode "manual". It is
	// decided when the service is built: an update can leave it, not enter it.
	// Read and changed on the session's loop, as live is.
	manualMode bool

	// mu guards the session configuration updates go out on, and the warnings
	// given once.
	mu     sync.Mutex
	stream *stream

	// bufMu guards buf, which the audio path and the drain share.
	bufMu sync.Mutex
	// buf holds the audio short of a whole chunk, and the audio that arrived
	// while no connection was open. It belongs to the service, not to one
	// session, so a reconnect sends what the session it replaces never did.
	buf []byte
	// agentContextWarned and languageCodesWarned keep a warning about a model
	// that takes neither from repeating on every assistant turn or update.
	agentContextWarned  bool
	languageCodesWarned bool
}

// Settings is the configuration a caller may change while the pipeline runs.
func (c *connector) Settings() any { return c.live }

// ServiceLanguage names a language the way AssemblyAI does, implementing
// stt.LanguageNamer.
func (c *connector) ServiceLanguage(l language.Language) string { return resolveLanguage(l) }

// Metadata reports the model in use and the transcript latency the turn
// strategies size their wait by. With AssemblyAI deciding the turns it
// recommends the external user turn strategies, which resolve the boundaries
// the service proposes; otherwise the service proposes none, and the pipeline's
// own strategies are left in place.
func (c *connector) Metadata() stt.Metadata {
	m := stt.Metadata{
		TTFSP99: stt.TTFSP99Or(c.cfg.TTFSP99, stt.AssemblyAITTFSP99),
		Model:   c.live.Model.Or(c.cfg.Model),
	}
	if !c.cfg.forceTurns() {
		m.UserTurnStrategies = turns.ExternalStrategies(
			turns.ExternalStrategiesConfig{EnableInterruptions: c.cfg.ShouldInterrupt})
	}
	return m
}

// model is the model in force.
func (c *connector) model() string { return c.live.Model.Or(c.cfg.Model) }

// PrepareSettings drops declared languages past the number AssemblyAI accepts
// from an update, implementing stt.SettingsPreparer: the server closes a
// session over them rather than ignoring them, and a list that reached the
// store would fail every reconnect too. The steering in force is left as it is.
func (c *connector) PrepareSettings(delta any) error {
	d, ok := delta.(*STTSettings)
	if !ok {
		return nil
	}
	c.prepareModeSettings(d)
	codes, ok := d.LanguageCodes.Value()
	if !ok {
		return nil
	}
	if n := len(prepareLanguageCodes(codes)); n > maxLanguageCodes {
		slog.Warn("assemblyai: ignoring the language_codes update, too many languages",
			"declared", n, "accepted", maxLanguageCodes)
		d.LanguageCodes = settings.Opt[[]language.Language]{}
	}
	return nil
}

// prepareModeSettings drops what an update cannot do to manual mode. Outside
// manual mode, the turn silences set for the pipeline deciding the turns would
// end turns on every short pause, so a session cannot enter it. An explicit
// "manual" stays, so what it cannot run with is dropped.
func (c *connector) prepareModeSettings(d *STTSettings) {
	mode, modeGiven := d.Mode.Value()
	if modeGiven && mode == modeManual && !c.manualMode {
		slog.Warn("assemblyai: ignoring the mode update, switching into \"manual\" is only " +
			"supported when the service is built")
		d.Mode = settings.Opt[string]{}
		modeGiven = false
	}
	if c.live.Mode.Or("") != modeManual || (modeGiven && mode != modeManual) {
		return
	}
	if d.SpeakerLabels.Or(false) {
		slog.Warn("assemblyai: ignoring the speaker_labels update, mode \"manual\" doesn't support it yet")
		d.SpeakerLabels = settings.Opt[bool]{}
	}
	if model, ok := d.Model.Value(); ok && !isManualModeModel(model) {
		slog.Warn("assemblyai: ignoring the model update, mode \"manual\" isn't supported with it",
			"model", model)
		d.Model = settings.Opt[string]{}
	}
}

// UpdateSettings applies a change the way AssemblyAI takes it. A change to a
// setting it reads when a connection opens reopens the session, whose URL
// carries the agent context and the declared languages as they stand too.
// Otherwise a new agent context or new declared languages are sent to the open
// session in an UpdateConfiguration, and a new speaker format applies to the
// next transcript.
func (c *connector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	if c.manualMode && !usesManualMode(c.live, c.cfg.forceTurns()) {
		// A preset, a model without manual mode, or speaker labels left it.
		// Each is a connection setting, so the reopen below applies this.
		c.manualMode = false
		forceTurnSettings(c.live, isU3ProModel(c.model()))
	}
	if len(changed.Except(fieldAgentContext, fieldLanguageCodes, fieldSpeakerFormat)) > 0 {
		return true, nil
	}
	if changed.Has(fieldAgentContext) {
		if text, ok := c.live.AgentContext.Value(); ok {
			c.updateAgentContext(text)
		}
	}
	if changed.Has(fieldLanguageCodes) {
		if codes, ok := c.live.LanguageCodes.Value(); ok {
			c.updateLanguageCodes(codes)
		}
	}
	return false, nil
}

// updateLanguageCodes re-steers the open session toward new declared
// languages; an empty list clears the steering. Steering is prompt-based and so
// reaches U3 Pro models only, which is why nothing is sent for any other.
func (c *connector) updateLanguageCodes(codes []language.Language) {
	if !isU3ProModel(c.model()) {
		if c.warnOnce(&c.languageCodesWarned) {
			slog.Warn("assemblyai: language_codes steering is only supported by U3 Pro models; "+
				"ignoring the change", "model", c.model())
		}
		return
	}
	c.sendUpdateConfiguration(map[string]any{fieldLanguageCodes: prepareLanguageCodes(codes)})
}

// warnOnce reports whether the warning behind flag is still to be given, and
// marks it given.
func (c *connector) warnOnce(flag *bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	first := !*flag
	*flag = true
	return first
}

// UpdateAgentContext sends the assistant's latest spoken reply to AssemblyAI as
// carryover context, which helps it transcribe the user's answer: short
// answers, spelled-out entities, similar-sounding words. The service already
// does this with every reply the assistant completes, so call it only for a
// reply the pipeline does not see. It does nothing for a model that is not U3
// Pro. Call it on the session's loop.
func (s *STTService) UpdateAgentContext(text string) {
	if c, ok := s.Connector().(*connector); ok {
		c.updateAgentContext(text)
	}
}

// updateAgentContext clips text to the carryover budget, stores it so a
// reconnect seeds it again through the URL, and sends it to the open session.
func (c *connector) updateAgentContext(text string) {
	if !isU3ProModel(c.model()) {
		if c.warnOnce(&c.agentContextWarned) {
			slog.Warn("assemblyai: agent context is only supported by U3 Pro models; ignoring it",
				"model", c.model())
		}
		return
	}
	if text == "" {
		return
	}
	text = clipAgentContext(text)
	c.live.AgentContext = settings.Set(text)
	c.sendUpdateConfiguration(map[string]any{fieldAgentContext: text})
}

// ProcessAssistantTurn feeds the assistant's completed reply to AssemblyAI as
// carryover context, implementing stt.AssistantTurnProcessor. It does nothing
// for a model that is not U3 Pro, or with previous_context_n_turns at zero,
// which turns the carryover off.
func (c *connector) ProcessAssistantTurn(_ context.Context, text string) {
	if !isU3ProModel(c.model()) {
		return
	}
	if n, ok := c.live.PreviousContextNTurns.Value(); ok && n == 0 {
		return
	}
	c.updateAgentContext(text)
}

// clipAgentContext keeps the end of an agent context past the budget: the part
// nearest the user's next turn.
func clipAgentContext(text string) string {
	runes := []rune(text)
	if len(runes) <= maxAgentContext {
		return text
	}
	slog.Warn("assemblyai: agent context is too long, clipping it to its end",
		"length", len(runes), "kept", maxAgentContext)
	return string(runes[len(runes)-maxAgentContext:])
}

// sendUpdateConfiguration sends an UpdateConfiguration with the fields to the
// open session, if there is one.
func (c *connector) sendUpdateConfiguration(fields map[string]any) {
	c.mu.Lock()
	s := c.stream
	c.mu.Unlock()
	if s == nil {
		return
	}
	msg := map[string]any{"type": updateConfiguration}
	maps.Copy(msg, fields)
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	if _, err := s.conn.WriteIfOpen(s.ctx, websocket.MessageText, b); err != nil {
		slog.Warn("assemblyai: sending UpdateConfiguration failed", "err", err)
	}
}

// forget clears s as the open session once it has closed.
func (c *connector) forget(s *stream) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stream == s {
		c.stream = nil
	}
}

// buildQuery builds the streaming query string from the settings as they
// stand. The U3 Pro-only settings are sent to U3 Pro models alone.
func buildQuery(cfg *Config, s *STTSettings, manual bool, sampleRate int) url.Values {
	q := url.Values{}
	q.Set("sample_rate", strconv.Itoa(sampleRate))
	q.Set("encoding", cfg.Encoding)
	model := s.Model.Or(cfg.Model)
	query.SetStrOpt(q, "speech_model", model)

	query.SetBoolOpt(q, "formatted_finals", s.FormattedFinals.Ptr())
	query.SetIntOpt(q, "word_finalization_max_wait_time", s.WordFinalizationMaxWaitTime.Ptr())
	query.SetFloatOpt(q, "end_of_turn_confidence_threshold", s.EndOfTurnConfidenceThreshold.Ptr())
	query.SetIntOpt(q, "min_turn_silence", s.MinTurnSilence.Ptr())
	query.SetIntOpt(q, "max_turn_silence", s.MaxTurnSilence.Ptr())
	query.SetStrOpt(q, "prompt", s.Prompt.Or(""))
	query.SetBoolOpt(q, "language_detection", s.LanguageDetection.Ptr())
	query.SetStrOpt(q, "language_code", s.LanguageCode.Or(""))
	query.SetBoolOpt(q, "format_turns", s.FormatTurns.Ptr())
	query.SetBoolOpt(q, "speaker_labels", s.SpeakerLabels.Ptr())
	query.SetIntOpt(q, "max_speakers", s.MaxSpeakers.Ptr())
	query.SetBoolOpt(q, "filter_profanity", s.FilterProfanity.Ptr())
	query.SetFloatOpt(q, "vad_threshold", s.VADThreshold.Ptr())
	query.SetStrOpt(q, "domain", s.Domain.Or(""))

	if isU3ProModel(model) {
		query.SetBoolOpt(q, "continuous_partials", s.ContinuousPartials.Ptr())
		query.SetIntOpt(q, "interruption_delay", s.InterruptionDelay.Ptr())
		query.SetIntOpt(q, "previous_context_n_turns", s.PreviousContextNTurns.Ptr())
		query.SetStrOpt(q, "voice_focus", s.VoiceFocus.Or(""))
		query.SetFloatOpt(q, "voice_focus_threshold", s.VoiceFocusThreshold.Ptr())
		mode := s.Mode.Or("")
		if manual {
			mode = modeManual
		}
		query.SetStrOpt(q, "mode", mode)
		if text, ok := s.AgentContext.Value(); ok {
			q.Set(fieldAgentContext, clipAgentContext(text))
		}
	}

	// List-valued parameters travel as JSON-encoded query values.
	if terms, ok := s.KeytermsPrompt.Value(); ok {
		if b, err := json.Marshal(terms); err == nil {
			q.Set("keyterms_prompt", string(b))
		}
	}
	// Language steering is prompt-based, so it reaches U3 Pro models only.
	if codes, ok := s.LanguageCodes.Value(); ok && isU3ProModel(model) {
		if b, err := json.Marshal(prepareLanguageCodes(codes)); err == nil {
			q.Set(fieldLanguageCodes, string(b))
		}
	}
	for k, v := range cfg.ExtraQuery {
		q.Set(k, v)
	}
	return q
}

// warnLanguageSettings reports the language settings that will not do what they
// look like they do. It runs once, when the service is built.
func (cfg *Config) warnLanguageSettings() {
	declared := len(cfg.LanguageCodes) > 0
	if declared && !isU3ProModel(cfg.Model) {
		slog.Warn("assemblyai declared languages steer U3 Pro models only, so they are ignored here",
			"model", cfg.Model)
	}
	if declared && cfg.Language != "" {
		slog.Warn("assemblyai treats Language and LanguageCodes as one parameter and binds " +
			"LanguageCodes, so Language is ignored; declare a single language as a one-element list")
	}
	if (declared || cfg.Language != "") && cfg.LanguageDetection != nil && *cfg.LanguageDetection {
		slog.Warn("assemblyai was given both declared languages and language detection; these are " +
			"independent, the declared languages steering the transcription while detection reports " +
			"the language of each turn, and both are sent as they are")
	}
}

// warnU3ProSettings reports the U3 Pro-only settings given for another model,
// which are not sent, and a voice focus threshold with no voice focus to tune.
func (cfg *Config) warnU3ProSettings() {
	if !isU3ProModel(cfg.Model) {
		for name, set := range map[string]bool{
			"interruption_delay":       cfg.InterruptionDelay != nil,
			"previous_context_n_turns": cfg.PreviousContextNTurns != nil,
			"voice_focus":              cfg.VoiceFocus != "" || cfg.VoiceFocusThreshold != nil,
			"mode":                     cfg.Mode != "",
		} {
			if set {
				slog.Warn("assemblyai: this setting is only supported by U3 Pro models and is ignored",
					"setting", name, "model", cfg.Model)
			}
		}
	}
	if cfg.VoiceFocusThreshold != nil && cfg.VoiceFocus == "" {
		slog.Warn("assemblyai: voice_focus_threshold has no effect unless voice_focus is set")
	}
}

// prepareLanguageCodes resolves declared languages to the codes sent on the
// wire. Duplicates collapse, since regional variants of one language share a
// base code, and the order is kept because the steering follows it.
func prepareLanguageCodes(langs []language.Language) []string {
	out := make([]string, 0, len(langs))
	for _, l := range langs {
		if code := resolveLanguage(l); !slices.Contains(out, code) {
			out = append(out, code)
		}
	}
	return out
}

// assemblyaiLanguage maps a Language to AssemblyAI's language_code: it wants the
// base code, returned only for languages it supports; otherwise "" (unset).
func assemblyaiLanguage(l language.Language) string {
	if _, ok := assemblyaiLanguageCodes[language.Language(l.BaseCode())]; !ok {
		return ""
	}
	return l.BaseCode()
}

// assemblyaiLanguageCodes are the languages AssemblyAI declares, each under its
// base code.
//
//nolint:gochecknoglobals // read-only lookup table
var assemblyaiLanguageCodes = func() map[language.Language]string {
	m := map[language.Language]string{}
	for _, code := range []string{
		"af", "ar", "ca", "da", "de", "en", "es", "et", "fa", "fi", "fr", "gl", "he", "hi", "it", "ja",
		"ko", "mr", "nl", "nn", "no", "pt", "ro", "ru", "sv", "tr", "ur", "vi", "xh", "yue", "zh", "zu",
	} {
		m[language.Language(code)] = code
	}
	return m
}()

// resolveLanguage names a language the way AssemblyAI declares it: by its base
// code, a language it is not verified for included.
func resolveLanguage(l language.Language) string {
	return language.Resolve(l, assemblyaiLanguageCodes, true)
}

// Connect opens the streaming WebSocket for the given sample rate.
// WebsocketOptions hands the stream base the connection settings the
// configuration gives, implementing wsservice.Optioner.
func (c *connector) WebsocketOptions() wsservice.Options { return c.cfg.Websocket }

func (c *connector) Connect(ctx context.Context, sampleRate int) (stt.Stream, error) {
	q := buildQuery(&c.cfg, c.live, c.manualMode, sampleRate)

	conn, err := c.cfg.Websocket.Dial(ctx, c.cfg.BaseURL+"?"+q.Encode(), authHeader(c.cfg.APIKey), readLimit)
	if err != nil {
		return nil, err
	}
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventConnected, c.svc.Self())
	}
	s := &stream{
		conn: conn, ctx: ctx, c: c, forceTurns: c.cfg.forceTurns(),
		chunkSize:    int(float64(sampleRate*2) * sttAudioChunk.Seconds()),
		minChunkSize: int(float64(sampleRate*2) * minAudioChunk.Seconds()),
		silence:      silenceByte(c.cfg.Encoding),
	}
	c.mu.Lock()
	c.stream = s
	c.mu.Unlock()
	return s, nil
}

// DisconnectWebsocket fires service.EventDisconnected at the end of every
// disconnect, implementing stt.WebsocketDisconnecter.
func (c *connector) DisconnectWebsocket(ctx context.Context) {
	if c.svc != nil {
		c.svc.Events().Call(ctx, service.EventDisconnected, c.svc.Self())
	}
}

type stream struct {
	conn *wsutil.Conn
	ctx  context.Context
	// c is the connector that opened the session.
	c *connector
	// terminating is set once Terminate has been sent, so the Termination
	// answering it ends the read.
	terminating atomic.Bool
	// forceTurns is whether the pipeline decides where turns end (see
	// Config.VADForceTurnEndpoint).
	forceTurns bool
	// chunkSize is how many bytes of audio go out per message, and
	// minChunkSize the fewest AssemblyAI accepts in one.
	chunkSize    int
	minChunkSize int
	// silence is a byte of silence in the session's encoding.
	silence byte

	// Read loop only. endedTurns are the final results of the turns whose end
	// is still to be announced with EventEndOfTurn, once they are pushed.
	endedTurns [][]stt.Result
}

// turnWord is one word of a turn, with its speaker label.
type turnWord struct {
	Text    string `json:"text"`
	Speaker string `json:"speaker"`
}

// turnMessage is the subset of a v3 Turn message we read.
type turnMessage struct {
	Type               string     `json:"type"`
	Transcript         string     `json:"transcript"`
	EndOfTurn          bool       `json:"end_of_turn"`
	TurnIsFormatted    bool       `json:"turn_is_formatted"`
	Speaker            string     `json:"speaker_label"`
	Words              []turnWord `json:"words"`
	LanguageCode       string     `json:"language_code"`
	LanguageConfidence float64    `json:"language_confidence"`
	// ErrorCode and Error are what an Error message carries: AssemblyAI sends
	// one when a server error occurs before it closes the session.
	ErrorCode *int   `json:"error_code"`
	Error     string `json:"error"`
}

// BufferAudio holds audio that arrived while no session was open, implementing
// stt.AudioBufferer: the next session sends it ahead of the audio after it.
func (c *connector) BufferAudio(audio []byte) {
	c.bufMu.Lock()
	c.buf = append(c.buf, audio...)
	c.bufMu.Unlock()
}

// Send buffers the audio and sends it in binary frames of a fixed length while
// the connection is open.
func (s *stream) Send(audio []byte) error {
	if len(audio) == 0 {
		return nil
	}
	c := s.c
	c.BufferAudio(audio)
	if s.conn.Closed() {
		return nil
	}
	for {
		c.bufMu.Lock()
		if s.chunkSize <= 0 || len(c.buf) < s.chunkSize {
			c.bufMu.Unlock()
			return nil
		}
		chunk := slices.Clone(c.buf[:s.chunkSize])
		c.buf = c.buf[s.chunkSize:]
		c.bufMu.Unlock()
		sent, err := s.conn.WriteIfOpen(s.ctx, websocket.MessageBinary, chunk)
		if err != nil {
			// The audio is given up on, not the session: the next audio is
			// sent again, and the read loop reports a session that is gone.
			slog.Warn("assemblyai: send failed", "err", err)
			return nil
		}
		if !sent {
			return nil
		}
	}
}

// sendTail sends the audio held since the last whole chunk. A tail shorter than
// the shortest chunk AssemblyAI accepts stays held and starts the next chunk:
// padding it would insert audio and shift the timestamp of every later word.
func (s *stream) sendTail() error {
	c := s.c
	c.bufMu.Lock()
	if len(c.buf) == 0 || len(c.buf) < s.minChunkSize {
		c.bufMu.Unlock()
		return nil
	}
	tail := c.buf
	c.buf = nil
	c.bufMu.Unlock()
	_, err := s.conn.WriteIfOpen(s.ctx, websocket.MessageBinary, tail)
	return err
}

// sendLastTail sends the audio still held as the session ends. No audio
// follows it, so a tail shorter than the shortest chunk AssemblyAI accepts is
// padded with silence up to it. The audio stays held unless it went out.
func (s *stream) sendLastTail() error {
	c := s.c
	c.bufMu.Lock()
	tail := slices.Clone(c.buf)
	c.bufMu.Unlock()
	if len(tail) == 0 {
		return nil
	}
	for len(tail) < s.minChunkSize {
		tail = append(tail, s.silence)
	}
	sent, err := s.conn.WriteIfOpen(s.ctx, websocket.MessageBinary, tail)
	if err == nil && sent {
		c.bufMu.Lock()
		c.buf = nil
		c.bufMu.Unlock()
	}
	return err
}

// silenceByte is a byte of silence in encoding: mu-law codes silence as 0xff.
func silenceByte(encoding string) byte {
	if encoding == "pcm_mulaw" {
		return 0xff
	}
	return 0
}

// Finalize asks AssemblyAI to end the turn now, with a ForceEndpoint, when the
// pipeline's VAD reports the user stopped, implementing stt.Finalizer. Only
// with VADForceTurnEndpoint: otherwise AssemblyAI decides where a turn ends.
// The request is recorded with the service first, so the formatted turn that
// answers it closes the utterance. The audio held since the last whole chunk
// goes out ahead of the ForceEndpoint, as the final covers only the audio sent
// before it.
func (s *stream) Finalize() error {
	if !s.forceTurns || s.conn.Closed() {
		return nil
	}
	if s.c != nil && s.c.svc != nil {
		s.c.svc.RequestFinalize()
	}
	if err := s.sendTail(); err != nil {
		return err
	}
	_, err := s.conn.WriteIfOpen(s.ctx, websocket.MessageText, []byte(`{"type":"ForceEndpoint"}`))
	return err
}

// Recv reads the next Turn message and maps it to results. A turn is final once
// it has ended and, when turns are formatted, once it is formatted; anything
// else is interim. A Termination is the acknowledgment of a Terminate: it ends
// the read when the session is being terminated, and is passed over otherwise.
// An Error is reported, categorized by its code, and the read goes on.
//
// With the pipeline deciding the turns, a final turn closes the utterance only
// when it answers a ForceEndpoint, which its formatting confirms. With
// AssemblyAI deciding them, SpeechStarted proposes the start of the user's turn
// and the final turn proposes its end, behind the transcript.
//
// Every transcript carries the message it came in, and is labeled with the
// language AssemblyAI detected when it is confident of it, English otherwise.
// The end of a turn is announced with EventEndOfTurn once its transcript has
// been pushed, at the start of the next read.
func (s *stream) Recv() ([]stt.Result, error) {
	s.announceEndedTurns()
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return nil, err
		}
		var m turnMessage
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		switch m.Type {
		case msgTermination:
			if s.terminating.Load() {
				return nil, io.EOF
			}
			continue
		case msgError:
			s.handleError(m)
			continue
		case msgSpeechStarted:
			// With the pipeline deciding the turns its own VAD reports the
			// speech, so there is nothing to propose.
			if s.forceTurns {
				continue
			}
			return []stt.Result{{Speech: stt.SpeechStarted}}, nil
		case msgTurn:
		default:
			continue
		}
		if res := s.turnResults(m, data); res != nil {
			return res, nil
		}
	}
}

// handleError reports an Error message from AssemblyAI, categorized by its
// code.
func (s *stream) handleError(m turnMessage) {
	label := ""
	category := errclass.Unknown
	if m.ErrorCode != nil {
		label = " [" + strconv.Itoa(*m.ErrorCode) + "]"
		if c, ok := sttErrorCodeCategories[*m.ErrorCode]; ok {
			category = c
		}
	}
	text := "AssemblyAI STT error" + label + ": " + m.Error
	if s.c == nil || s.c.svc == nil {
		slog.Error(text)
		return
	}
	s.c.svc.PushError(s.ctx, text, nil, processor.WithErrorCategory(category))
}

// turnResults maps a Turn message to results, nil for one that carries none.
func (s *stream) turnResults(m turnMessage, data []byte) []stt.Result {
	if m.Transcript == "" {
		// A ForceEndpoint gets a final even when nothing was said since the
		// last one. It still confirms the finalize, so the user turn does not
		// wait out the STT timeout for a transcript that is not coming.
		if s.forceTurns && s.finalTurn(m) {
			return []stt.Result{{Final: true, FromFinalize: true, PushFinalized: true}}
		}
		return nil
	}
	var raw map[string]any
	_ = json.Unmarshal(data, &raw)
	lang := turnLanguage(m)
	if !s.finalTurn(m) {
		return []stt.Result{{Text: m.Transcript, Language: lang, Raw: raw}}
	}
	whole := stt.Result{Text: m.Transcript, Final: true, Language: lang, Raw: raw, Speaker: assignedSpeaker(m.Speaker)}
	if s.forceTurns {
		// The pipeline decides where the turn ends: the turn closes the
		// utterance only as the answer to a ForceEndpoint.
		whole.FromFinalize = m.TurnIsFormatted
	} else {
		whole.EndOfTurn = true
	}
	res := stt.TranscriptionRuns(turnRuns(m), whole)
	if !s.forceTurns {
		res[len(res)-1].Speech = stt.SpeechStopped
	}
	s.endedTurns = append(s.endedTurns, res)
	return res
}

// announceEndedTurns fires EventEndOfTurn for each turn pushed since the last
// read, with its transcript as the pipeline received it.
func (s *stream) announceEndedTurns() {
	ended := s.endedTurns
	s.endedTurns = nil
	if s.c == nil || s.c.svc == nil {
		return
	}
	svc := s.c.svc
	for _, res := range ended {
		texts := make([]string, 0, len(res))
		for _, r := range res {
			texts = append(texts, svc.ApplySpeakerFormat(r.Text, svc.Speaker(r.Speaker)))
		}
		svc.Events().Call(s.ctx, EventEndOfTurn, svc, strings.Join(texts, " "))
	}
}

// turnLanguage is the language a turn's transcripts are labeled with: the one
// AssemblyAI detected when it is confident enough of it, English otherwise.
func turnLanguage(m turnMessage) string {
	if m.LanguageCode == "" || m.LanguageConfidence == 0 {
		return string(language.English)
	}
	if m.LanguageConfidence < minLanguageConfidence {
		slog.Warn("assemblyai: low language detection confidence, falling back to English",
			"language", m.LanguageCode, "confidence", m.LanguageConfidence)
		return string(language.English)
	}
	l := language.Language(strings.ToLower(m.LanguageCode))
	if !slices.Contains(language.All(), l) {
		slog.Warn("assemblyai: unknown language code, defaulting to English", "language", m.LanguageCode)
		return string(language.English)
	}
	return string(l)
}

// finalTurn reports whether a turn is final.
func (s *stream) finalTurn(m turnMessage) bool {
	formatTurns := true
	if s.c != nil {
		formatTurns = s.c.live.FormatTurns.Or(true)
	}
	return m.EndOfTurn && (!formatTurns || m.TurnIsFormatted)
}

// turnRuns splits a final turn into its speaker runs. A word whose speaker is
// not assigned yet takes the turn's label. Without word speakers, or when the
// words cannot be matched to the transcript, it is nil and the whole turn goes
// to the turn's label.
func turnRuns(m turnMessage) []stt.SpeakerRun {
	turnLabel := assignedSpeaker(m.Speaker)
	var runs []stt.SpeakerRun
	if slices.ContainsFunc(m.Words, func(w turnWord) bool { return w.Speaker != "" }) {
		words := make([]stt.SpeakerWord, 0, len(m.Words))
		for _, w := range m.Words {
			label := assignedSpeaker(w.Speaker)
			if label == "" {
				label = turnLabel
			}
			var speaker any
			if label != "" {
				speaker = label
			}
			words = append(words, stt.SpeakerWord{Text: w.Text, Speaker: speaker})
		}
		runs = stt.SpeakerRuns(m.Transcript, words)
	}
	return runs
}

// assignedSpeaker is a speaker label, or "" for one not assigned yet.
func assignedSpeaker(label string) string {
	if slices.Contains(unassignedSpeakers, label) {
		return ""
	}
	return label
}

// Drain terminates the session, implementing stt.Drainer: while the socket is
// still open it sends the audio still held and Terminate, and asks the service to wait up to
// terminationTimeout for the Termination that acknowledges it. The turns that
// arrive meanwhile are still read, and the Termination ends the read, which
// ends the wait early. The service drains every session it ends deliberately,
// whether the pipeline stops or is canceled.
func (s *stream) Drain() (time.Duration, error) {
	s.terminating.Store(true)
	if s.conn.Closed() {
		return 0, nil
	}
	err := s.sendLastTail()
	sent := false
	if err == nil {
		sent, err = s.conn.WriteIfOpen(s.ctx, websocket.MessageText, []byte(`{"type":"Terminate"}`))
	}
	if err != nil {
		if s.c != nil && s.c.svc != nil {
			s.c.svc.PushError(s.ctx, "Error terminating session: "+err.Error(), err)
		}
		return 0, nil
	}
	if !sent {
		return 0, nil
	}
	return terminationTimeout, nil
}

// DrainTimedOut reports a Termination that did not arrive within
// terminationTimeout, implementing stt.DrainTimeoutReporter.
func (s *stream) DrainTimedOut() {
	slog.Warn("assemblyai: timed out waiting for termination message from server")
}

// Close closes the socket. The session is terminated by Drain as the service
// ends it; a session closed to replace it after it dropped is just closed.
func (s *stream) Close() error {
	if s.c != nil {
		s.c.forget(s)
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

// Compile-time checks that the connector takes settings the way the base
// applies them.
var (
	_ stt.SettingsUpdater        = (*connector)(nil)
	_ stt.SettingsPreparer       = (*connector)(nil)
	_ stt.LanguageNamer          = (*connector)(nil)
	_ stt.AssistantTurnProcessor = (*connector)(nil)
	_ stt.Describer              = (*connector)(nil)
	_ stt.AudioBufferer          = (*connector)(nil)
	_ stt.Finalizer              = (*stream)(nil)
	_ stt.Drainer                = (*stream)(nil)
	_ stt.DrainTimeoutReporter   = (*stream)(nil)
)
