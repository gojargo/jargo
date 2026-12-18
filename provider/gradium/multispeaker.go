package gradium

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/text/align"
)

// defaultMultiSpeakerModel is the model a multi-speaker request asks for.
const defaultMultiSpeakerModel = "tts-multistream"

// defaultVoices is the voices of the multi-speaker service's two default
// speakers.
func defaultVoices() []string { return []string{"ShNU5dzYbQnT1B5z", "4SZHfMpw-p46Ywgs"} }

// heldTag is Gradium markup the expression adapter holds in <...> for word
// tracking: a backchannel or a bracketed tag. heldEmphasis is the asterisks
// of emphasis, held the same way.
var heldTag = regexp.MustCompile(`<(\[\[[^\]<>]*\]\]|\[[^\]<>]*\])>`)

const heldEmphasis = "<**>"

// tagPattern is a tag, and tagSpace what stands for a space within one in the
// text tracked: word tracking splits text at spaces, so a tag holding one
// would be cut in two.
var tagPattern = regexp.MustCompile(`<[^<>]*>`)

const tagSpace = "·"

// wordsPattern is the words of a backchannel, to tell it from another
// speaker's word.
var wordsPattern = regexp.MustCompile(`[\p{L}\p{N}_']+`)

// backchannelLookahead is how many words ahead the server can report a
// backchannel.
const backchannelLookahead = 2

// leadingBackchannel is a backchannel opening a turn, which the server fails
// the session on.
var leadingBackchannel = regexp.MustCompile(`^\s*\[\[.*?\]\]\s*`)

// tokenPattern is the tokens of sent text: a backchannel, a bracketed tag,
// other markup, or a word.
var tokenPattern = regexp.MustCompile(`\[\[.*?\]\]|\[[^\[\]]*\]|<[^>]*>|[^\s\[<]+`)

// Markup the server fails the session on: a backchannel holding markup (text
// the LLM made up in three brackets included), a backchannel right after
// another, and a sound with a scale.
var (
	malformedBackchannel = regexp.MustCompile(`\[\[[^\]]*?[\[<>~].*?\]\]\]*`)
	repeatedBackchannel  = regexp.MustCompile(`(\[\[.*?\]\])(?:\s*\[\[.*?\]\])+`)
	scaledSound          = regexp.MustCompile(`\[([\p{L}\p{N}_]+):[^\]]*\]`)
	repeatedSpaces       = regexp.MustCompile(`[ \t]{2,}`)
)

// spokenSounds is the bracketed tags the model speaks, and so reports as
// words.
func spokenSounds() map[string]bool {
	sounds := map[string]bool{}
	for _, term := range (ExpressionAdapter{}).Capabilities().Sounds {
		sounds["["+term.Name+"]"] = true
	}
	return sounds
}

// The kinds of token in sent text.
const (
	// tokenWord is a word spoken by the token's speaker.
	tokenWord = "word"
	// tokenTag is markup the model performs without speaking it, such as an
	// emotion.
	tokenTag = "tag"
	// tokenBackchannel is said by another speaker during the token's
	// speaker's line.
	tokenBackchannel = "backchannel"
)

// speakerToken is a token of sent text, waiting to be heard.
type speakerToken struct {
	kind string
	// text is the token as sent.
	text string
	// speaker is the speaker whose line the token is in.
	speaker int
	// heard is, for a backchannel, whether the server reported it already,
	// ahead of the words before it.
	heard bool
}

// says reports whether the server's word is the backchannel token: the same
// words.
func says(m ttsMessage, token *speakerToken) bool {
	return slices.Equal(wordsPattern.FindAllString(strings.ToLower(m.Text), -1),
		wordsPattern.FindAllString(strings.ToLower(token.text), -1))
}

// backchannelAhead is the backchannel of the line ahead that m says, a word or
// so early.
func backchannelAhead(expected []*speakerToken, m ttsMessage) *speakerToken {
	line := -1
	words := 0
	for _, token := range expected {
		if line < 0 {
			line = token.speaker
		}
		if token.speaker != line || words > backchannelLookahead {
			return nil
		}
		if token.kind == tokenBackchannel && !token.heard && says(m, token) {
			return token
		}
		if token.kind == tokenWord {
			words++
		}
	}
	return nil
}

// tokens splits sent text into the tokens the server's word replies are
// matched to.
func tokens(text string, speaker int, sounds map[string]bool) []*speakerToken {
	var out []*speakerToken
	for _, token := range tokenPattern.FindAllString(text, -1) {
		switch {
		case strings.HasPrefix(token, "[["):
			out = append(out, &speakerToken{kind: tokenBackchannel, text: token, speaker: speaker})
		case strings.HasPrefix(token, "<"):
			// Markup word tracking already passes over.
		case strings.HasPrefix(token, "[") && !sounds[strings.ToLower(token)]:
			out = append(out, &speakerToken{kind: tokenTag, text: token, speaker: speaker})
		default:
			out = append(out, &speakerToken{kind: tokenWord, text: token, speaker: speaker})
		}
	}
	return out
}

// MultiSpeakerTTSConfig configures the Gradium multi-speaker TTS service.
type MultiSpeakerTTSConfig struct {
	// APIKey is the Gradium API key, sent as the x-api-key header. Required.
	APIKey string `validate:"required"`
	// URL overrides the TTS WebSocket endpoint; empty uses the hosted endpoint.
	URL string
	// SpeakerNames is each speaker's name, in the order of Voices: the names
	// the LLM tags its lines with, and clients get the speaker by. Speakers
	// with no name are "Speaker 1", "Speaker 2" and so on.
	SpeakerNames []string
	// Voices is one voice id per speaker, speaker 0 first. Nil uses two
	// default voices; an empty list is not valid.
	Voices []string
	// Model is the model a request asks for; empty uses "tts-multistream".
	Model string
	// Temp is the sampling temperature. Lower is more deterministic, 0.0 fully
	// so. Nil leaves it to the server, whose default is 0.7.
	Temp *float64
	// PaddingBonus is how much a speaker pauses within a turn, from -5 to 5:
	// negative pauses less, positive more. Nil leaves it to the server, whose
	// default is 0.0; -0.75 suits conversation.
	PaddingBonus *float64
	// RewriteRules is the text rewriting applied before synthesis: a language
	// ("en", "fr", "fr-be", "fr-ch", "de", "es", "pt") enables all of its
	// rules, "none" disables rewriting. Empty leaves it to the server, whose
	// default is the voice's language.
	RewriteRules string
	// TurnGap is how long the next speaker may wait after the previous
	// speaker's last word, in 80 ms frames, from 0 to 250. The model picks the
	// moment within that window. Nil leaves it to the server.
	TurnGap *int
	// JSONConfig is model settings that have no setting of their own, as the
	// JSON text of an object, sent with every request. Settings take
	// precedence over the same keys here, and separate_output_streams is
	// always off, so the speakers come back mixed in one stream.
	JSONConfig string
	// LogLevel opts in to the server's log messages, such as a warning about an
	// unknown or deprecated JSONConfig key: the lowest level to receive. They
	// are logged at their own level. Empty asks for none, the default.
	LogLevel LogLevel `validate:"omitempty,oneof=debug info warning error"`
	// Websocket configures the connection: whether and how it reconnects, and
	// how long it waits on a peer that has stopped answering.
	Websocket wsservice.Options
}

// errNoVoices is reported for a configuration whose voice list is empty.
//
//nolint:gochecknoglobals // sentinel error
var errNoVoices = errors.New("gradium tts: voices must name at least one voice")

// Validate reports whether the configuration is usable.
func (c MultiSpeakerTTSConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.Voices != nil && len(c.Voices) == 0 {
		return errNoVoices
	}
	_, err := parseJSONConfig(c.JSONConfig)
	return err
}

// MultiSpeakerTTSSettings is the part of the multi-speaker synthesis
// configuration that can change while the pipeline runs. The settings are sent
// with each request, so a change applies from the next one. The voice is
// unused and has no value: Voices replaces it.
type MultiSpeakerTTSSettings struct {
	settings.TTS

	// Voices is one voice id per speaker, speaker 0 first.
	Voices settings.Opt[[]string] `settings:"voices"`
	// Temp is the sampling temperature, from 0.0, fully deterministic. With no
	// value the server's default, 0.7, applies.
	Temp settings.Opt[float64] `settings:"temp"`
	// PaddingBonus is how much a speaker pauses within a turn, from -5 to 5.
	// With no value the server's default, 0.0, applies.
	PaddingBonus settings.Opt[float64] `settings:"padding_bonus"`
	// RewriteRules is the text rewriting applied before synthesis. With no
	// value the server's default, the voice's language, applies.
	RewriteRules settings.Opt[string] `settings:"rewrite_rules"`
	// TurnGap is how long the next speaker may wait after the previous
	// speaker's last word, in 80 ms frames, from 0 to 250.
	TurnGap settings.Opt[int] `settings:"turn_gap"`
}

// multiSetupFields is the settings the multi-speaker service sends in the
// setup message of each request, so a change to them is acted on.
func multiSetupFields() []string {
	return []string{"model", "voices", keyTemp, keyPaddingBonus, keyRewriteRules, keyTurnGap}
}

// MultiSpeakerTTSService is the Gradium multi-speaker text-to-speech service
// NewMultiSpeakerTTS builds.
//
// One model voices several speakers at once, each with its own voice, so a
// dialogue sounds like a conversation, with the timing, overlap and
// backchannels between speakers the model chooses, rather than turns
// synthesized one by one. The speakers' audio comes back as a single mono
// stream.
//
// The service declares its speakers, by SpeakerNames, one for each of Voices,
// so the LLM is taught to open each line with the speaker's tag, <s0> for the
// first, and the service voices each speaker's part with their voice. Text
// before the first tag is spoken by the first speaker:
//
//	<s0>Welcome back to the show.<s1>Thanks for having me.
//
// With expressive conversation on, the LLM writes its universal tags for
// delivery, sounds, emphasis, pauses and reactions, which [ExpressionAdapter]
// formats in Gradium's markup. A reaction, [[react: oh no]], has another
// speaker say those words while the line goes on, which Gradium calls a
// backchannel.
//
// Each audio context (an LLM response, or a TTSSpeakFrame) is one request to
// the model, so speakers share a conversation only within one, and a settings
// change applies from the next request. Text is reported word by word as it is
// spoken, each word with its speaker; a reaction is reported as backchannel
// text with the speaker who says it, kept out of the context. The service
// needs sentence text aggregation.
type MultiSpeakerTTSService struct {
	*tts.Base
}

// NewMultiSpeakerTTS builds a Gradium multi-speaker TTS service. It holds one
// connection open for the call, restoring it with backoff if it fails, and
// speaks each turn on a request of its own on that connection.
func NewMultiSpeakerTTS(cfg MultiSpeakerTTSConfig) *MultiSpeakerTTSService {
	s := &MultiSpeakerTTSService{}
	s.Base, _ = newMultiSpeakerTTS(cfg, tts.WithSelf(s))
	return s
}

// newMultiSpeakerTTS builds the service and the synthesizer behind it.
func newMultiSpeakerTTS(cfg MultiSpeakerTTSConfig, opts ...tts.Option) (*tts.Base, *multiSpeakerSynthesizer) {
	if cfg.Voices == nil {
		cfg.Voices = defaultVoices()
	}
	if cfg.Model == "" {
		cfg.Model = defaultMultiSpeakerModel
	}
	live := &MultiSpeakerTTSSettings{}
	live.Model = settings.Set(cfg.Model)
	live.Voice = settings.Cleared[string]()
	live.Language = settings.Cleared[string]()
	live.Voices = settings.Set(slices.Clone(cfg.Voices))
	live.Temp = optional(cfg.Temp)
	live.PaddingBonus = optional(cfg.PaddingBonus)
	live.RewriteRules = optionalString(cfg.RewriteRules)
	live.TurnGap = optional(cfg.TurnGap)
	s := &multiSpeakerSynthesizer{live: live, speakerNames: slices.Clone(cfg.SpeakerNames), sounds: spokenSounds()}
	s.ttsConn = newTTSConn(connConfig{
		apiKey: cfg.APIKey, url: cfg.URL, jsonConfig: cfg.JSONConfig, logLevel: cfg.LogLevel, websocket: cfg.Websocket,
	}, s)
	b := s.build("GradiumMultiSpeakerTTS", s, opts)
	return b, s
}

// multiSpeakerSynthesizer voices several speakers with Gradium's multi-stream
// model, over the connection the Gradium TTS services share.
type multiSpeakerSynthesizer struct {
	*ttsConn

	// live is what a caller may change while the pipeline runs, and what every
	// request is set up with.
	live         *MultiSpeakerTTSSettings
	speakerNames []string
	// sounds is the bracketed tags the model speaks.
	sounds map[string]bool
}

// Metadata reports the model synthesis is billed against.
func (s *multiSpeakerSynthesizer) Metadata() tts.Metadata {
	return tts.Metadata{Model: s.live.Model.Or(defaultMultiSpeakerModel)}
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing tts.SettingsHolder.
func (s *multiSpeakerSynthesizer) Settings() any { return s.live }

// UpdateSettings acts on a change, implementing tts.SettingsUpdater: every
// setting applies from the next request, and one Gradium is never sent is
// stored and warned about.
func (s *multiSpeakerSynthesizer) UpdateSettings(ctx context.Context, changed settings.Changed) error {
	s.warnUnhandled(ctx, changed, multiSetupFields())
	return nil
}

// voices is the voice of each speaker.
func (s *multiSpeakerSynthesizer) voices() []string {
	voices, _ := s.live.Voices.Value()
	return voices
}

// Speakers implements tts.MultiSpeaker: one name for each voice, or nil for a
// single voice.
func (s *multiSpeakerSynthesizer) Speakers() []string {
	voices := s.voices()
	if len(voices) < 2 {
		return nil
	}
	names := slices.Clone(s.speakerNames[:min(len(s.speakerNames), len(voices))])
	for i := len(names); i < len(voices); i++ {
		names = append(names, "Speaker "+strconv.Itoa(i+1))
	}
	return names
}

// ExpressionAdapter implements tts.ExpressionAdapterProvider: the Gradium
// adapter, with reactions only when another speaker can react.
func (s *multiSpeakerSynthesizer) ExpressionAdapter() expressive.ExpressionAdapter {
	return ExpressionAdapter{NoReactions: len(s.Speakers()) == 0}
}

// OnAudioContextInterrupted ends the interrupted request on Gradium by
// reconnecting, implementing tts.AudioContextInterrupter.
//
// Gradium has no message that cancels a request, and ends one only after
// speaking all of its text, so an interrupted request would hold one of the
// model's few concurrent sessions, and the next request could be refused.
// Closing the connection ends it at once.
func (s *multiSpeakerSynthesizer) OnAudioContextInterrupted(ctx context.Context, contextID string) {
	s.ttsConn.OnAudioContextInterrupted(ctx, contextID)
	s.mu.Lock()
	_, open := s.requests[contextID]
	s.mu.Unlock()
	if open {
		s.Disconnect(ctx)
		s.Connect(ctx)
	}
}

// PrepareTextForTTS keeps each tag whole for word tracking, held markup
// attached to the word after it, implementing tts.TextPreparer.
//
// Word tracking splits text at spaces, so a space within a tag, as in
// <[[oh no]]>, is written as a middle dot, and the markup the expression
// adapter holds is attached to the word after it, which word tracking crosses
// it with. textMessages writes both back for Gradium.
func (s *multiSpeakerSynthesizer) PrepareTextForTTS(text string) string {
	text = tagPattern.ReplaceAllStringFunc(text, func(tag string) string {
		return strings.ReplaceAll(tag, " ", tagSpace)
	})
	return attachHeldMarkup(text)
}

// setupMessage implements ttsVariant: the request is set up with every
// speaker's voice.
func (s *multiSpeakerSynthesizer) setupMessage(contextID string) map[string]any {
	msg := s.ttsConn.setupMessage(contextID, s.live.Model.Or(""), map[string]any{
		keyTemp:         s.live.Temp.AsAny(),
		keyPaddingBonus: s.live.PaddingBonus.AsAny(),
		keyRewriteRules: s.live.RewriteRules.AsAny(),
		keyTurnGap:      s.live.TurnGap.AsAny(),
	})
	voices := s.voices()
	if len(voices) > 0 {
		msg["voice_id"] = voices[0]
	}
	// The pipeline plays one stream, so the server mixes the speakers.
	jsonConfig, _ := msg["json_config"].(map[string]any)
	if jsonConfig == nil {
		jsonConfig = map[string]any{}
	}
	jsonConfig["separate_output_streams"] = false
	msg["json_config"] = jsonConfig
	if len(voices) > 1 {
		msg["additional_voice_ids"] = slices.Clone(voices[1:])
	}
	return msg
}

// textMessages implements ttsVariant: the text message for one speaker's part,
// with the speaker's id. The caller holds mu.
func (s *multiSpeakerSynthesizer) textMessages(text, contextID string, req *ttsRequest) []map[string]any {
	text = strings.ReplaceAll(text, tagSpace, " ")
	text = strings.ReplaceAll(heldTag.ReplaceAllString(text, "${1} "), heldEmphasis, "**")
	text = spaceAttachedPauses(text)
	text = repeatedSpaces.ReplaceAllString(text, " ")

	speakerID := 0
	if speaker := s.base.CurrentSpeaker(contextID); speaker != nil {
		speakerID = ttstext.SpeakerIndex(speaker)
		if speakerID >= req.voices {
			// The voices changed since the request opened with fewer.
			slog.Warn("gradium tts: no voice for the speaker in this request, using the first",
				"speaker", speaker.Label)
			speakerID = 0
		}
	}
	piece := s.cleanMarkup(strings.TrimSpace(text))
	if req.sentSpeaker != speakerID {
		piece = leadingBackchannel.ReplaceAllString(piece, "")
	}
	if piece == "" {
		return nil
	}
	msg := textMessage(piece, contextID)
	msg["speaker_id"] = speakerID
	req.expected = append(req.expected, tokens(piece, speakerID, s.sounds)...)
	req.sentSpeaker = speakerID
	return []map[string]any{msg}
}

// cleanMarkup removes or fixes markup the server fails the session on, with a
// warning for each.
func (s *multiSpeakerSynthesizer) cleanMarkup(text string) string {
	scaled := func(t string) string {
		return scaledSound.ReplaceAllStringFunc(t, func(match string) string {
			sound := "[" + scaledSound.FindStringSubmatch(match)[1] + "]"
			if s.sounds[strings.ToLower(sound)] {
				return sound
			}
			return match
		})
	}
	fixes := []struct {
		fix     func(string) string
		problem string
	}{
		{func(t string) string { return malformedBackchannel.ReplaceAllString(t, "") }, "a backchannel holding markup"},
		{
			func(t string) string { return repeatedBackchannel.ReplaceAllString(t, "${1}") },
			"a backchannel right after another",
		},
		{scaled, "a sound with a scale"},
	}
	for _, f := range fixes {
		if cleaned := f.fix(text); cleaned != text {
			slog.Warn("gradium tts: removed "+f.problem+", which Gradium rejects", "text", text)
			text = repeatedSpaces.ReplaceAllString(cleaned, " ")
		}
	}
	return text
}

// reportWord implements ttsVariant: a spoken word is reported as the text sent
// for it, and a backchannel as text of its own.
//
// The server's words don't line up with the text sent: tags it performs never
// come back, and a backchannel comes back as another speaker's word in the
// middle of a line. Each word is reported as the token it stands for, with any
// tags before it, so word tracking lines up with the text sent. A backchannel
// is reported as backchannel text, which clients show apart from the line;
// word tracking passes over the reaction it was written as.
func (s *multiSpeakerSynthesizer) reportWord(_ context.Context, m ttsMessage, contextID string) {
	s.mu.Lock()
	req := s.requests[contextID]
	if req == nil || len(req.expected) == 0 {
		s.mu.Unlock()
		s.reportSpokenWord(m, contextID)
		return
	}
	words, backchannel := s.matchWord(req, m)
	s.mu.Unlock()

	if len(words) > 0 {
		s.host.AddWordTimestamps(contextID, words, tts.WordTimingOptions{})
	}
	if backchannel == "" {
		return
	}
	f := frames.NewTTSTextFrame(backchannel, frames.TextTypeBackchannel)
	if speakers := s.Speakers(); m.StreamID < len(speakers) {
		f.Speaker = ttstext.TTSSpeaker(speakers, m.StreamID)
	}
	f.ContextID = contextID
	f.WillBeSpoken = true
	f.AppendToContext = false
	s.host.AppendToAudioContext(contextID, f)
}

// matchWord matches the server's word to the tokens of the request waiting to
// be heard: the words to report, and the backchannel it is, if one. The caller
// holds mu.
func (s *multiSpeakerSynthesizer) matchWord(req *ttsRequest, m ttsMessage) ([]align.WordTiming, string) {
	var words []align.WordTiming
	speaker := m.StreamID
	for len(req.expected) > 0 {
		token := req.expected[0]
		switch {
		case token.kind == tokenTag:
			// Word tracking passes over the tag, held in <...> or written as
			// one.
			req.expected = req.expected[1:]
		case token.kind == tokenBackchannel:
			// Word tracking passes over the reaction tag it stands for.
			req.expected = req.expected[1:]
			if speaker != token.speaker && !token.heard && says(m, token) {
				return words, m.Text
			}
			// Heard already, or left out by the model: go on to the word.
		case speaker == token.speaker:
			req.expected = req.expected[1:]
			// A sound is held in <...> too; a stressed word is reported
			// without its asterisks.
			if !s.sounds[strings.ToLower(token.text)] {
				words = append(words, align.WordTiming{Word: strings.ReplaceAll(token.text, "**", ""), Offset: m.StartS})
			}
			return words, ""
		default:
			// Another speaker's word: a backchannel of this line heard a word
			// or so early, or nothing written here.
			if ahead := backchannelAhead(req.expected, m); ahead != nil {
				ahead.heard = true
				return words, m.Text
			}
			return words, ""
		}
	}
	return words, ""
}

// attachHeldMarkup takes out the spaces around held markup that word tracking
// crosses with it: after it, before the word it is attached to, and between a
// tag, a pause included, and markup after it. Emphasis opens and closes with
// the same asterisks, and only the opening ones, at the start or after a space
// or tag, are attached to the word after them.
func attachHeldMarkup(text string) string {
	var b strings.Builder
	for i := 0; i < len(text); {
		// Held markup followed by spaces: the markup alone.
		if end := heldMarkupEnd(text, i); end > i {
			if after := skipBlanks(text, end); after > end {
				b.WriteString(text[i:end])
				i = after
				continue
			}
		}
		// Spaces right after a tag, before held markup.
		if after := skipBlanks(text, i); after > i && spaceBeforeHeldMarkup(text, i, after) {
			i = after
			continue
		}
		b.WriteByte(text[i])
		i++
	}
	return b.String()
}

// heldMarkupEnd is the end of the held tag, or of the opening held emphasis,
// at i, or i when there is none.
func heldMarkupEnd(text string, i int) int {
	if strings.HasPrefix(text[i:], heldEmphasis) {
		if i == 0 || strings.IndexByte(" \t>", text[i-1]) >= 0 {
			return i + len(heldEmphasis)
		}
		return i
	}
	return heldTagEnd(text, i)
}

// heldTagEnd is the end of the held tag at i, a bracketed tag or a
// backchannel, or i when there is none.
func heldTagEnd(text string, i int) int {
	if !strings.HasPrefix(text[i:], "<[") {
		return i
	}
	j := i + 2
	if j < len(text) && text[j] == '[' {
		j++
	}
	for j < len(text) && strings.IndexByte("]<>", text[j]) < 0 {
		j++
	}
	if j >= len(text) || text[j] != ']' {
		return i
	}
	j++
	if j+1 < len(text) && text[j] == ']' && text[j+1] == '>' {
		return j + 2
	}
	if j < len(text) && text[j] == '>' {
		return j + 1
	}
	return i
}

// spaceBeforeHeldMarkup reports whether the spaces from start to end follow a
// tag, other than a closing held emphasis, and come before a held tag or held
// emphasis.
func spaceBeforeHeldMarkup(text string, start, end int) bool {
	if start == 0 || text[start-1] != '>' {
		return false
	}
	// Closing emphasis: asterisks right after a word.
	if start > len(heldEmphasis) && text[start-len(heldEmphasis):start] == heldEmphasis &&
		strings.IndexByte(" \t>", text[start-len(heldEmphasis)-1]) < 0 {
		return false
	}
	return strings.HasPrefix(text[end:], "<[") || strings.HasPrefix(text[end:], heldEmphasis)
}

// skipBlanks is the index past the spaces and tabs at i.
func skipBlanks(text string, i int) int {
	for i < len(text) && (text[i] == ' ' || text[i] == '\t') {
		i++
	}
	return i
}

// spaceAttachedPauses gives a pause attached to the markup after it its space
// back, for Gradium.
func spaceAttachedPauses(text string) string {
	var b strings.Builder
	for {
		i := strings.Index(text, "/>")
		if i < 0 {
			b.WriteString(text)
			return b.String()
		}
		b.WriteString(text[:i+2])
		text = text[i+2:]
		if r, _ := utf8.DecodeRuneInString(text); text != "" && !unicode.IsSpace(r) {
			b.WriteByte(' ')
		}
	}
}

// Compile-time checks that the synthesizer answers to everything the base asks
// of a multi-speaker provider whose audio arrives on a receive loop of its own.
var (
	_ tts.ContextSynthesizer        = (*multiSpeakerSynthesizer)(nil)
	_ tts.AudioFlusher              = (*multiSpeakerSynthesizer)(nil)
	_ tts.AudioContextInterrupter   = (*multiSpeakerSynthesizer)(nil)
	_ tts.Starter                   = (*multiSpeakerSynthesizer)(nil)
	_ tts.Describer                 = (*multiSpeakerSynthesizer)(nil)
	_ tts.SettingsUpdater           = (*multiSpeakerSynthesizer)(nil)
	_ tts.WebsocketService          = (*multiSpeakerSynthesizer)(nil)
	_ tts.MultiSpeaker              = (*multiSpeakerSynthesizer)(nil)
	_ tts.ExpressionAdapterProvider = (*multiSpeakerSynthesizer)(nil)
	_ tts.TextPreparer              = (*multiSpeakerSynthesizer)(nil)
	_ ttsVariant                    = (*multiSpeakerSynthesizer)(nil)
)
