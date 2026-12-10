package elevenlabs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/text/align"
)

// dialogueTTSPath is the multi-context Text-to-Dialogue endpoint.
const dialogueTTSPath = "/v1/text-to-dialogue/multi-stream-input"

// defaultDialogueModel is the model the Text-to-Dialogue service speaks with
// unless configured otherwise.
const defaultDialogueModel = "eleven_v4_turbo"

// dialogueKeepaliveContextID names the context that keeps the connection alive.
// Text-to-Dialogue rejects a keepalive that doesn't name a registered context,
// and between bot turns there isn't one. This context is registered at connect
// and never receives text.
const dialogueKeepaliveContextID = "jargo-keepalive"

// DialogueTTSConfig configures the Text-to-Dialogue WebSocket TTS service.
type DialogueTTSConfig struct {
	// APIKey is the ElevenLabs API key, sent as the xi-api-key header. Required.
	APIKey string `validate:"required"`
	// Host overrides the WebSocket host; empty uses the hosted API.
	Host string
	// VoiceID is the ElevenLabs voice; empty uses a default public voice.
	VoiceID string
	// Model is an Eleven v3 or v4 model; empty uses eleven_v4_turbo.
	Model string
	// SampleRate is the PCM rate requested and emitted downstream; 0 uses the
	// pipeline's output rate. Must be a rate ElevenLabs supports.
	SampleRate int
	// Language for the model; the zero value leaves it unset.
	Language language.Language
	// Stability controls the voice, from 0 to 1. ElevenLabs documents three
	// reference points: 0 is the most expressive but can hallucinate, 0.5 stays
	// closest to the reference recording, and 1 is the most consistent but least
	// responsive to audio tags. Nil leaves the voice's own.
	Stability *float64
	// CloneStrength (0 to 1) is the Professional Voice Clone control the v4
	// models read: how closely the voice follows its clone samples. ElevenLabs
	// recommends 0 for most use cases, and on Text-to-Dialogue it also decides
	// whether a v4 Professional Voice Clone runs as a PVC or an IVC. It is
	// dropped, with a warning, on models that don't read it, such as eleven_v3.
	CloneStrength *float64
	// ApplyTextNormalization is whether ElevenLabs converts numbers, dates and
	// currencies to words before the model speaks them: "on" always converts,
	// "off" leaves the text to the model, "auto" lets ElevenLabs decide. Word
	// timestamps carry the original text in every mode. Empty leaves it unset.
	ApplyTextNormalization string
	// EnableLogging toggles server-side logging; nil leaves it unset.
	EnableLogging *bool
	// Seed makes generation reproducible; nil leaves it unset.
	Seed *int
	// PauseFrameProcessing holds incoming frames after a turn until its audio
	// has played. Nil leaves it on. Off, contexts synthesize concurrently on the
	// one connection (two speak frames pushed at once, or back-to-back turns)
	// and still play in order.
	PauseFrameProcessing *bool
	// TextAggregationMode is ignored: Text-to-Dialogue always aggregates by
	// sentence, since it concatenates consecutive inputs verbatim and a
	// token-sized input would put a space mid-word. A mode other than
	// tts.TextAggregationModeSentence is logged as ignored.
	TextAggregationMode tts.TextAggregationMode
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// Validate reports whether the configuration is usable.
func (c DialogueTTSConfig) Validate() error { return validate.Struct(c) }

func (c DialogueTTSConfig) withDefaults() DialogueTTSConfig {
	if c.Host == "" {
		c.Host = defaultRealtimeTTSHost
	}
	if c.VoiceID == "" {
		c.VoiceID = defaultVoiceID
	}
	if c.Model == "" {
		c.Model = defaultDialogueModel
	}
	if c.PauseFrameProcessing == nil {
		c.PauseFrameProcessing = new(true)
	}
	return c
}

// DialogueTTSSettings is the part of the Text-to-Dialogue configuration that
// can change while the pipeline runs.
//
// The model, the language and the text normalization are query parameters of
// the connection, so a change to any of them reconnects. The voice is
// registered per context rather than in the URL, and the voice controls are
// sent when a context opens, so a change to those closes the open contexts and
// the next one opens with the new values.
type DialogueTTSSettings struct {
	settings.TTS

	// Stability controls how stable the voice is, from 0 to 1.
	Stability settings.Opt[float64] `settings:"stability"`
	// CloneStrength is the Professional Voice Clone control the v4 models read,
	// from 0 to 1.
	CloneStrength settings.Opt[float64] `settings:"clone_strength"`
	// ApplyTextNormalization is how numbers, dates and currencies are read:
	// "auto", "on" or "off".
	ApplyTextNormalization settings.Opt[string] `settings:"apply_text_normalization"`
}

// dialogueURLFields are the settings carried in the connection URL. The voice is
// absent: Text-to-Dialogue registers voices per context, so a voice change only
// needs a new context.
//
//nolint:gochecknoglobals // the set of fields, fixed
var dialogueURLFields = []string{"model", "language", "apply_text_normalization"}

// dialogueVoiceSettingsFields are the settings carried in a context's
// registration. A change to any of them takes effect on the next context.
//
//nolint:gochecknoglobals // the set of fields, fixed
var dialogueVoiceSettingsFields = []string{"voice", "stability", "clone_strength"}

// newDialogueTTSSettings is the starting state, taken from what the service was
// built with.
func newDialogueTTSSettings(cfg DialogueTTSConfig) *DialogueTTSSettings {
	s := &DialogueTTSSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Voice = settings.Set(cfg.VoiceID)
	if elevenlabsLanguage(cfg.Language) != "" {
		s.Language = settings.Set(string(cfg.Language))
	}
	setOpt(&s.Stability, cfg.Stability)
	setOpt(&s.CloneStrength, cfg.CloneStrength)
	if cfg.ApplyTextNormalization != "" {
		s.ApplyTextNormalization = settings.Set(cfg.ApplyTextNormalization)
	}
	return s
}

// dialogueVoiceSettings builds the voice settings a Text-to-Dialogue context
// registers with, or nil when none is set.
//
// Text-to-Dialogue reads stability, plus clone_strength on the v4 models, whose
// Professional Voice Clones it shapes. It silently ignores the other voice
// settings the text-to-speech endpoint accepts, so sending them would suggest an
// effect they don't have; clone_strength is likewise dropped, with a warning, on
// models that don't read it.
func dialogueVoiceSettings(s *DialogueTTSSettings) map[string]float64 {
	v := map[string]float64{}
	if stability, ok := s.Stability.Value(); ok {
		v["stability"] = stability
	}
	if strength, ok := s.CloneStrength.Value(); ok {
		model := s.Model.Or("")
		if strings.HasPrefix(model, "eleven_v4") {
			v["clone_strength"] = strength
		} else {
			slog.Warn("elevenlabs: clone_strength not applied; only eleven_v4 models read it", "model", model)
		}
	}
	if len(v) == 0 {
		return nil
	}
	return v
}

// DialogueTTSService is the ElevenLabs Text-to-Dialogue service NewDialogueTTS
// builds.
type DialogueTTSService struct {
	*tts.Base
}

// NewDialogueTTS builds an ElevenLabs TTS service over the multi-context
// Text-to-Dialogue WebSocket endpoint, which serves the eleven_v3 and eleven_v4
// model families. Use NewRealtimeTTS for the Flash, Turbo v2.5 and Multilingual
// models: it has a fuller set of voice controls.
//
// Eleven v3 and v4 perform inline audio tags such as [laughs] and [excited].
// They come back as characters in the alignment, and reach the word timestamps
// as words of their own: a sound's or a pause's marks when it is performed, and
// other markup isn't spoken.
//
// The service always groups text into sentences: Text-to-Dialogue concatenates
// consecutive inputs verbatim and generates each flush on its own, so tokens
// would be spoken out of context.
func NewDialogueTTS(cfg DialogueTTSConfig) *DialogueTTSService {
	s := &DialogueTTSService{}
	s.Base, _ = newDialogueTTS(cfg, tts.WithSelf(s))
	return s
}

// newDialogueTTS builds the service and returns its synthesizer alongside it.
func newDialogueTTS(cfg DialogueTTSConfig, opts ...tts.Option) (*tts.Base, *dialogueSynthesizer) {
	s := newDialogueSynthesizer(cfg)
	if model := s.cfg.Model; !strings.HasPrefix(model, "eleven_v3") && !strings.HasPrefix(model, "eleven_v4") {
		slog.Warn("elevenlabs: Text-to-Dialogue requires an eleven_v3 or eleven_v4 model; "+
			"use NewRealtimeTTS for Flash, Turbo v2.5 and Multilingual models", "model", model)
	}
	if mode := cfg.TextAggregationMode; mode != "" && mode != tts.TextAggregationModeSentence {
		slog.Warn("elevenlabs: Text-to-Dialogue aggregates by sentence; ignoring the text aggregation mode", "mode", mode)
	}
	// Verbatim concatenation plus the trailing space means a token-sized input
	// would insert a space mid-word.
	b := tts.New("ElevenLabsDialogueTTS", s, append(opts, tts.WithTextAggregationMode(tts.TextAggregationModeSentence))...)
	b.SetPauseFrameProcessing(tts.PauseOptions{Enabled: *s.cfg.PauseFrameProcessing})
	s.svc = b
	s.expressive = b.ExpressiveConversation
	s.ws = tts.NewWebsocket(b, s, s.cfg.Websocket)
	return b, s
}

// newDialogueSynthesizer builds the synthesizer, with its settings taken from
// cfg.
func newDialogueSynthesizer(cfg DialogueTTSConfig) *dialogueSynthesizer {
	s := &dialogueSynthesizer{cfg: cfg.withDefaults()}
	s.wsTTS = &wsTTS{
		proto: s, name: "elevenlabs text-to-dialogue", apiKey: s.cfg.APIKey,
		OutputRate: tts.NewOutputRate(s.cfg.SampleRate), wordTimestamps: true,
	}
	s.live = newDialogueTTSSettings(s.cfg)
	s.voiceSettings = dialogueVoiceSettings(s.live)
	s.refreshConnectionSettings()
	return s
}

// dialogueContext is the server-side state of one Text-to-Dialogue context.
//
// It is tracked apart from the audio context the base owns, because the two
// have different lifetimes: a Text-to-Dialogue context outlives its audio
// context while draining after an interruption, and the keepalive context never
// has one at all.
type dialogueContext struct {
	// registered is whether the server will accept messages naming this
	// context. It rejects any message for a context that has no voices
	// registration, and a closed context counts as unregistered.
	registered bool
	// newTurnPending is whether the next input should reset prosody.
	newTurnPending bool
	// alignmentStarted is whether an alignment message has been seen, so
	// leading spaces are only stripped from the first one.
	alignmentStarted bool
}

func newDialogueContext() *dialogueContext {
	return &dialogueContext{registered: true, newTurnPending: true}
}

// dialogueSynthesizer speaks the Text-to-Dialogue multi-stream-input protocol
// over one connection held open for the call, with one context per turn.
type dialogueSynthesizer struct {
	*wsTTS
	cfg DialogueTTSConfig
	// live is the settings store, which the base updates on the frame
	// goroutine.
	live *DialogueTTSSettings
	// voiceSettings is what a context registers with, rebuilt on every
	// settings change.
	voiceSettings map[string]float64
	// expressive reports whether the pipeline has expressive conversation on,
	// in which the audio tags sent mark when the sounds are performed.
	expressive func() bool

	// contexts holds the server-side contexts of this connection, guarded by
	// the base's mu.
	contexts map[string]*dialogueContext
}

// Metadata reports the ElevenLabs model and voice synthesis is billed against.
func (s *dialogueSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.cfg.Model, VoiceID: s.cfg.VoiceID}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *dialogueSynthesizer) Settings() any { return s.live }

// UpdateSettings rebuilds the voice settings the next context registers with,
// then acts on the change as the base does, implementing tts.SettingsUpdater.
func (s *dialogueSynthesizer) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	if len(changed) > 0 {
		s.voiceSettings = dialogueVoiceSettings(s.live)
	}
	return s.wsTTS.UpdateSettings(ctx, changed)
}

// RequiresTrailingSpace implements tts.TrailingSpaceRequirer: consecutive inputs
// are concatenated verbatim, so without a trailing space one input's last word
// merges into the next one's first.
func (s *dialogueSynthesizer) RequiresTrailingSpace() bool { return true }

// ExpressionAdapter implements tts.ExpressionAdapterProvider: Eleven v3 and v4
// perform audio tags.
func (s *dialogueSynthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	return AudioTagExpressionAdapter{}
}

// FormatPronunciation renders a pronunciation as IPA between slashes, as Eleven
// v3 reads it, implementing tts.PronunciationFormatter.
func (s *dialogueSynthesizer) FormatPronunciation(_, ipa string) (string, bool) {
	return FormatDialoguePronunciation(ipa)
}

// FormatDialoguePronunciation renders a pronunciation as IPA between slashes,
// e.g. /mɛtˈfɔɹmɪn/, as the Eleven v3 and v4 models read it. It reports false
// for an empty pronunciation.
func FormatDialoguePronunciation(ipa string) (string, bool) {
	ipa = text.NormalizeIPA(ipa)
	if ipa == "" {
		return "", false
	}
	return "/" + ipa + "/", true
}

// model is the model the settings name.
func (s *dialogueSynthesizer) model() string { return s.live.Model.Or(s.cfg.Model) }

// language is the language the settings name.
func (s *dialogueSynthesizer) language() string { return s.live.Language.Or("") }

// voice is the voice the settings name.
func (s *dialogueSynthesizer) voice() string { return s.live.Voice.Or(s.cfg.VoiceID) }

// endpoint builds the Text-to-Dialogue URL.
func (s *dialogueSynthesizer) endpoint() string {
	q := url.Values{}
	q.Set("model_id", s.model())
	q.Set("output_format", outputFormat(s.Rate()))
	q.Set("sync_alignment", "true")
	if s.cfg.EnableLogging != nil {
		q.Set("enable_logging", strconv.FormatBool(*s.cfg.EnableLogging))
	}
	if s.cfg.Seed != nil {
		q.Set("seed", strconv.Itoa(*s.cfg.Seed))
	}
	if normalization, ok := s.live.ApplyTextNormalization.Value(); ok && normalization != "" {
		q.Set("apply_text_normalization", normalization)
	}
	if code := elevenlabsLanguageCode(s.model(), s.language()); code != "" {
		q.Set("language_code", code)
	}
	return s.cfg.Host + dialogueTTSPath + "?" + q.Encode()
}

// urlFields are the settings carried in the connection URL.
func (s *dialogueSynthesizer) urlFields() []string { return dialogueURLFields }

// voiceSettingsFields are the settings carried in a context's registration.
func (s *dialogueSynthesizer) voiceSettingsFields() []string { return dialogueVoiceSettingsFields }

// onConnected forgets the contexts of any earlier connection, since a reconnect
// can bypass the disconnect that clears them, and registers the keepalive
// context.
func (s *dialogueSynthesizer) onConnected(ctx context.Context) {
	s.clearConnectionState()
	s.registerKeepaliveContext(ctx)
}

// clearConnectionState drops the contexts of a connection that has closed: a
// context belongs to the connection that registered it.
func (s *dialogueSynthesizer) clearConnectionState() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.contexts)
}

// context is the server-side context for id, or nil.
func (s *dialogueSynthesizer) context(id string) *dialogueContext {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.contexts[id]
}

// addContext records a context registered on this connection.
func (s *dialogueSynthesizer) addContext(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.contexts == nil {
		s.contexts = map[string]*dialogueContext{}
	}
	s.contexts[id] = newDialogueContext()
}

// registerKeepaliveContext opens a context that exists only to keep the
// connection alive. ElevenLabs closes the connection after 20 seconds without a
// message, and rejects a keepalive that doesn't name a registered context.
// Between bot turns there is no such context, so this one is registered up
// front and never receives text.
func (s *dialogueSynthesizer) registerKeepaliveContext(ctx context.Context) {
	voice := s.voice()
	if voice == "" {
		slog.Debug("elevenlabs text-to-dialogue: no voice set, the connection will idle out after 20s")
		return
	}
	msg := map[string]any{keyContextID: dialogueKeepaliveContextID, "voices": []string{voice}}
	if err := s.send(ctx, msg); err != nil {
		slog.Debug("elevenlabs text-to-dialogue: registering the keepalive context failed", "err", err)
		return
	}
	s.addContext(dialogueKeepaliveContextID)
}

// sendKeepalive resets the server's inactivity timer, on the keepalive
// context once it is registered.
func (s *dialogueSynthesizer) sendKeepalive(ctx context.Context) error {
	if c := s.context(dialogueKeepaliveContextID); c == nil || !c.registered {
		return nil
	}
	return s.send(ctx, map[string]any{keyContextID: dialogueKeepaliveContextID, "keep_alive": true})
}

// contextOpened reports whether the context has been registered on this
// connection, open or closing.
func (s *dialogueSynthesizer) contextOpened(contextID string) bool {
	return s.context(contextID) != nil
}

// sendContextInit opens a context, registering the voice it speaks with.
//
// Every context must open with a voices registration; ElevenLabs closes the
// socket otherwise. Registration opens a context once: naming one the
// connection already has is a policy violation, open or closing.
func (s *dialogueSynthesizer) sendContextInit(ctx context.Context, contextID string) error {
	if c := s.context(contextID); c != nil {
		if !c.registered {
			slog.Warn("elevenlabs text-to-dialogue: the context is closing, so text still arriving for it is not spoken",
				"context", contextID)
		}
		return nil
	}
	msg := map[string]any{keyContextID: contextID, "voices": []string{s.voice()}}
	if s.voiceSettings != nil {
		msg["voice_settings"] = s.voiceSettings
	}
	if err := s.send(ctx, msg); err != nil {
		return err
	}
	s.addContext(contextID)
	return nil
}

// dialogueInput is one input of a Text-to-Dialogue text message.
type dialogueInput struct {
	Text    string `json:"text"`
	VoiceID string `json:"voice_id"`
	NewTurn bool   `json:"new_turn"`
}

// sendText sends text for synthesis. The first input of a context resets the
// prosody; the ones after it carry on from it.
func (s *dialogueSynthesizer) sendText(ctx context.Context, text, contextID string) error {
	s.mu.Lock()
	c := s.contexts[contextID]
	if c == nil || !c.registered {
		s.mu.Unlock()
		return nil
	}
	newTurn := c.newTurnPending
	c.newTurnPending = false
	s.mu.Unlock()
	return s.send(ctx, map[string]any{
		keyContextID: contextID,
		"inputs":     []dialogueInput{{Text: text, VoiceID: s.voice(), NewTurn: newTurn}},
	})
}

// FlushAudio forces generation of any text still held in the server-side
// buffer, implementing tts.AudioFlusher. Text accumulates until roughly 40
// characters and 8 words, at which point the server starts generating on its
// own, so a turn is usually under way before the end-of-turn flush covers what
// is left.
func (s *dialogueSynthesizer) FlushAudio(ctx context.Context, contextID string) {
	if contextID == "" {
		contextID = s.svc.ActiveAudioContextID()
	}
	if contextID == "" || !s.Connected() {
		return
	}
	if c := s.context(contextID); c == nil || !c.registered {
		return
	}
	_ = s.send(ctx, map[string]any{keyContextID: contextID, keyFlush: true})
}

// closeContext closes a server-side context to free its slot.
//
// A close generates whatever text the context still holds, streams that audio,
// and ends with is_final. A context closed on an interruption therefore keeps
// producing audio for a while; removing the audio context discards it.
func (s *dialogueSynthesizer) closeContext(ctx context.Context, contextID string) {
	s.mu.Lock()
	c := s.contexts[contextID]
	if c == nil || !c.registered {
		s.mu.Unlock()
		return
	}
	// The entry outlives the close so that alignment still arriving for this
	// context is handled with the right state; is_final removes it.
	c.registered = false
	s.mu.Unlock()
	conn := s.ws.Websocket()
	if conn == nil {
		return
	}
	err := s.writeTo(ctx, conn, map[string]any{keyContextID: contextID, keyCloseContext: true})
	if err != nil && s.host != nil {
		s.host.PushError(ctx, "Unknown error occurred", err)
	}
}

// resetAlignmentState drops the context's word clock.
func (s *dialogueSynthesizer) resetAlignmentState(id string) { s.resetWordClock(id) }

// dialogueMessage is one Text-to-Dialogue server message. Its keys are
// snake_case where the text-to-speech endpoint's are camelCase.
type dialogueMessage struct {
	ContextID           string             `json:"context_id"`
	Audio               string             `json:"audio"`
	IsFinal             bool               `json:"is_final"`
	Alignment           *dialogueAlignment `json:"alignment"`
	NormalizedAlignment *dialogueAlignment `json:"normalized_alignment"`
	Error               json.RawMessage    `json:"error"`
	Message             string             `json:"message"`
}

// dialogueAlignment times each character of a message's audio.
type dialogueAlignment struct {
	Chars            []string  `json:"chars"`
	CharStartTimesMs []float64 `json:"char_start_times_ms"`
	CharDurationsMs  []float64 `json:"char_durations_ms"`
}

// charAlignment converts the alignment to the shape the text-to-speech endpoint
// sends, which the word clock reads.
func (a *dialogueAlignment) charAlignment() *charAlignment {
	return &charAlignment{Chars: a.Chars, CharStartTimesMs: a.CharStartTimesMs, CharDurationsMs: a.CharDurationsMs}
}

// hasError reports whether the message carries an error.
func (m *dialogueMessage) hasError() bool {
	switch string(m.Error) {
	case "", "null", "false", `""`, "0":
		return false
	default:
		return true
	}
}

// handleMessage handles one server message.
func (s *dialogueSynthesizer) handleMessage(data []byte) error {
	var msg dialogueMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return fmt.Errorf("%w: decode message: %w", errRealtimeTTS, err)
	}
	if msg.hasError() {
		s.reportError(&msg, data)
		return nil
	}
	id := msg.ContextID
	if id == "" {
		slog.Debug("elevenlabs text-to-dialogue: ignoring a message with no context", "message", string(data))
		return nil
	}
	if id == dialogueKeepaliveContextID {
		return nil
	}

	// is_final marks the end of a context. is_final_audio_for_turn arrives each
	// time the server finishes a batch of generation, several times within a
	// turn, so it can't be used to end one.
	if msg.IsFinal {
		s.endContext(id)
		return nil
	}

	// An interrupted context keeps producing audio until the server finishes
	// the batch it had started. That audio is discarded, and its alignment must
	// not advance the word clock, which by now belongs to the next turn.
	c := s.context(id)
	if c == nil || s.host == nil || !s.host.AudioContextAvailable(id) {
		return nil
	}
	return s.handleSpeech(id, c, &msg)
}

// reportError reports an error the server sent.
func (s *dialogueSynthesizer) reportError(msg *dialogueMessage, data []byte) {
	detail := msg.Message
	if detail == "" {
		detail = string(data)
	}
	if s.host != nil {
		s.host.PushError(context.Background(), "ElevenLabs Text-to-Dialogue error: "+detail, nil)
	}
}

// endContext forgets a context the server has ended, and closes out its audio.
func (s *dialogueSynthesizer) endContext(id string) {
	s.mu.Lock()
	delete(s.contexts, id)
	s.mu.Unlock()
	if s.host != nil && s.host.AudioContextAvailable(id) {
		s.finishContext(id)
	}
}

// handleSpeech appends the audio a message carries to its context, and
// reports the words its alignment completes.
func (s *dialogueSynthesizer) handleSpeech(id string, c *dialogueContext, msg *dialogueMessage) error {
	if msg.Audio != "" {
		pcm, err := base64.StdEncoding.DecodeString(msg.Audio)
		if err != nil {
			return fmt.Errorf("%w: decode audio: %w", errRealtimeTTS, err)
		}
		f := frames.NewTTSAudioRawFrame(pcm, s.Rate(), 1)
		f.ContextID = id
		s.host.AppendToAudioContext(id, f)
	}

	alignment := msg.Alignment
	if alignment == nil {
		alignment = msg.NormalizedAlignment
	}
	if alignment == nil {
		return nil
	}
	s.mu.Lock()
	leading := !c.alignmentStarted
	c.alignmentStarted = true
	s.mu.Unlock()
	// The audio tags expressive conversation sends mark when its sounds are
	// performed.
	audioTags := s.expressive != nil && s.expressive()
	s.addWordTimestamps(id, s.wordTimesFromAlignment(id, alignment.charAlignment().stripLeadingSpaces(leading), audioTags))
	return nil
}

// RunTTSTimed sends the sentence like RunTTS, implementing tts.WordTimestamps.
// The timings arrive on the receive loop with the audio, so neither callback is
// used here.
func (s *dialogueSynthesizer) RunTTSTimed(
	ctx context.Context,
	text, contextID string,
	yield func(f frames.Frame) error,
	_ func(words []align.WordTiming, opts tts.WordTimingOptions) error,
) error {
	return s.RunTTS(ctx, text, contextID, yield)
}

var (
	_ tts.Synthesizer             = (*dialogueSynthesizer)(nil)
	_ tts.ContextSynthesizer      = (*dialogueSynthesizer)(nil)
	_ tts.WordTimestamps          = (*dialogueSynthesizer)(nil)
	_ tts.WebsocketService        = (*dialogueSynthesizer)(nil)
	_ tts.KeepaliveHandler        = (*dialogueSynthesizer)(nil)
	_ tts.Starter                 = (*dialogueSynthesizer)(nil)
	_ tts.AudioFlusher            = (*dialogueSynthesizer)(nil)
	_ tts.TurnContextCompleter    = (*dialogueSynthesizer)(nil)
	_ tts.AudioContextInterrupter = (*dialogueSynthesizer)(nil)
	_ tts.AudioContextCompleter   = (*dialogueSynthesizer)(nil)
	_ tts.SettingsUpdater         = (*dialogueSynthesizer)(nil)
	_ tts.LanguageNamer           = (*dialogueSynthesizer)(nil)
	_ tts.TrailingSpaceRequirer   = (*dialogueSynthesizer)(nil)
	_ tts.PronunciationFormatter  = (*dialogueSynthesizer)(nil)
)
