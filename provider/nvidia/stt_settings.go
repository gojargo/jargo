package nvidia

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/provider/nvidia/internal/rivapb"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
)

// defaultBoostedLMScore is how much the boosted words are boosted unless
// configured otherwise.
const defaultBoostedLMScore = 4.0

// fieldMaxSpeakers is the setting the deprecated diarization_max_speakers
// stands for.
const (
	fieldMaxSpeakers = "max_speakers"
	// fieldFormerMaxSpeakers is the former name of max_speakers.
	fieldFormerMaxSpeakers = "diarization_max_speakers"
)

// STTSettings is the part of the streaming recognition configuration that can
// change while the pipeline runs. The stream is configured when it opens, so a
// change to anything but SpeakerFormat reopens it, once the user has stopped
// speaking.
type STTSettings struct {
	settings.STT

	// ProfanityFilter masks profanities in the transcript.
	ProfanityFilter settings.Opt[bool] `settings:"profanity_filter"`
	// AutomaticPunctuation adds punctuation to results.
	AutomaticPunctuation settings.Opt[bool] `settings:"automatic_punctuation"`
	// VerbatimTranscripts disables inverse text normalization.
	VerbatimTranscripts settings.Opt[bool] `settings:"verbatim_transcripts"`
	// BoostedLMWords are words boosted in the language model.
	BoostedLMWords settings.Opt[[]string] `settings:"boosted_lm_words"`
	// BoostedLMScore is how much the boosted words are boosted.
	BoostedLMScore settings.Opt[float64] `settings:"boosted_lm_score"`
	// MaxAlternatives caps the hypotheses returned per result.
	MaxAlternatives settings.Opt[int] `settings:"max_alternatives"`
	// InterimResults requests tentative partial transcripts. They carry no
	// word information, so they are never split by speaker.
	InterimResults settings.Opt[bool] `settings:"interim_results"`
	// WordTimeOffsets includes word-level time offsets in the results.
	WordTimeOffsets settings.Opt[bool] `settings:"word_time_offsets"`
	// SpeakerDiarization tags each word with its speaker. Each contiguous
	// speaker run of a final result is then pushed as a transcript of its own,
	// with NVIDIA's speaker tag (numbered from 1) as its label. A result with
	// an untagged word, no word information, or words that cannot be located
	// in its transcript is pushed whole, with no label.
	SpeakerDiarization settings.Opt[bool] `settings:"speaker_diarization"`
	// MaxSpeakers caps the speakers diarization tells apart; 0 lets the server
	// decide. An update may also name it diarization_max_speakers, its former
	// name.
	MaxSpeakers settings.Opt[int] `settings:"max_speakers"`
	// SpeakerFormat formats each diarized speaker run: {speaker} is the speaker
	// tag, {text} the transcript text, and {speaker_number} the speaker's order
	// of first appearance in the session (1, 2, ...). No value leaves the text
	// as it is. Applied locally, so changing it does not reopen the stream.
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// Aliases maps the former name of max_speakers onto it.
func (STTSettings) Aliases() map[string]string {
	return map[string]string{fieldFormerMaxSpeakers: fieldMaxSpeakers}
}

// SegmentedSTTSettings is the part of the batch recognition configuration that
// can change while the pipeline runs. Every utterance is its own request, so a
// change applies from the next one.
type SegmentedSTTSettings struct {
	settings.STT

	// ProfanityFilter masks profanities in the transcript.
	ProfanityFilter settings.Opt[bool] `settings:"profanity_filter"`
	// AutomaticPunctuation adds punctuation to results.
	AutomaticPunctuation settings.Opt[bool] `settings:"automatic_punctuation"`
	// VerbatimTranscripts disables inverse text normalization.
	VerbatimTranscripts settings.Opt[bool] `settings:"verbatim_transcripts"`
	// BoostedLMWords are words boosted in the language model.
	BoostedLMWords settings.Opt[[]string] `settings:"boosted_lm_words"`
	// BoostedLMScore is how much the boosted words are boosted.
	BoostedLMScore settings.Opt[float64] `settings:"boosted_lm_score"`
	// MaxAlternatives caps the hypotheses returned per result.
	MaxAlternatives settings.Opt[int] `settings:"max_alternatives"`
	// WordTimeOffsets includes word-level time offsets in the results.
	WordTimeOffsets settings.Opt[bool] `settings:"word_time_offsets"`
	// SpeakerDiarization tags each word with its speaker, pushing each
	// contiguous speaker run of a result as a transcript of its own (see
	// STTSettings.SpeakerDiarization).
	SpeakerDiarization settings.Opt[bool] `settings:"speaker_diarization"`
	// MaxSpeakers caps the speakers diarization tells apart; 0 lets the server
	// decide. An update may also name it diarization_max_speakers.
	MaxSpeakers settings.Opt[int] `settings:"max_speakers"`
	// SpeakerFormat formats each diarized speaker run (see
	// STTSettings.SpeakerFormat).
	SpeakerFormat settings.Opt[string] `settings:"speaker_format"`
}

// Aliases maps the former name of max_speakers onto it.
func (SegmentedSTTSettings) Aliases() map[string]string {
	return map[string]string{fieldFormerMaxSpeakers: fieldMaxSpeakers}
}

// FromMap fills the update from plain names, implementing settings.Mapper. A
// max_speakers given beside its former name wins.
func (s *STTSettings) FromMap(values map[string]any) error {
	return settings.FromMapFields(s, withoutFormerMaxSpeakers(values))
}

// FromMap fills the update from plain names, implementing settings.Mapper. A
// max_speakers given beside its former name wins.
func (s *SegmentedSTTSettings) FromMap(values map[string]any) error {
	return settings.FromMapFields(s, withoutFormerMaxSpeakers(values))
}

// withoutFormerMaxSpeakers drops diarization_max_speakers from values when
// max_speakers is given too.
func withoutFormerMaxSpeakers(values map[string]any) map[string]any {
	if _, ok := values[fieldMaxSpeakers]; !ok {
		return values
	}
	out := make(map[string]any, len(values))
	for k, v := range values {
		if k != fieldFormerMaxSpeakers {
			out[k] = v
		}
	}
	return out
}

// localSTTFields are the settings applied locally to transcripts. They are not
// part of the stream's configuration, so changing them needs no new stream.
//
//nolint:gochecknoglobals // read-only list
var localSTTFields = []string{"speaker_format"}

// recognition is what both services configure a request with, read from their
// settings.
type recognition struct {
	language             string
	model                string
	profanityFilter      bool
	automaticPunctuation bool
	verbatimTranscripts  bool
	boostedWords         []string
	boostedScore         float64
	maxAlternatives      int
	wordTimeOffsets      bool
	diarization          bool
	maxSpeakers          int
}

// apply writes the recognition options into a Riva configuration: word
// boosting as a speech context, and diarization as its own configuration.
// Diarization leaves the word time offsets as they were asked for.
func (r recognition) apply(rc *rivapb.RecognitionConfig) {
	rc.LanguageCode = r.language
	rc.Model = r.model
	rc.ProfanityFilter = r.profanityFilter
	rc.EnableAutomaticPunctuation = r.automaticPunctuation
	rc.VerbatimTranscripts = r.verbatimTranscripts
	rc.MaxAlternatives = int32(r.maxAlternatives) //nolint:gosec // a small bounded count
	rc.EnableWordTimeOffsets = r.wordTimeOffsets
	if len(r.boostedWords) > 0 {
		rc.SpeechContexts = append(rc.SpeechContexts, &rivapb.SpeechContext{
			Phrases: r.boostedWords, Boost: float32(r.boostedScore),
		})
	}
	if r.diarization {
		rc.DiarizationConfig = &rivapb.SpeakerDiarizationConfig{
			EnableSpeakerDiarization: true,
			MaxSpeakerCount:          int32(r.maxSpeakers), //nolint:gosec // a small bounded count
		}
	}
}

// speakerWords is an alternative's words with the speaker each was tagged
// with, or nil when it carries no words (models such as canary-1b-asr return
// none, so there is nothing to split). NVIDIA numbers speakers from 1; 0 is a
// word the server did not tag.
func speakerWords(alt *rivapb.SpeechRecognitionAlternative) []stt.SpeakerWord {
	words := alt.GetWords()
	if len(words) == 0 {
		return nil
	}
	out := make([]stt.SpeakerWord, 0, len(words))
	for _, w := range words {
		var speaker any
		if tag := w.GetSpeakerTag(); tag != 0 {
			speaker = tag
		}
		out = append(out, stt.SpeakerWord{Text: w.GetWord(), Speaker: speaker})
	}
	return out
}

// finalResults is a final transcript as results: one per speaker run when
// diarization split it, each labeled with the speaker tag. Only the last ends
// the utterance, since a finalized transcript ends the user's turn.
func finalResults(text, lang string, words []stt.SpeakerWord) []stt.Result {
	whole := []stt.Result{{Text: text, Final: true, EndOfTurn: true, Language: lang}}
	if words == nil {
		return whole
	}
	runs := stt.SpeakerRuns(text, words)
	if len(runs) == 0 {
		slog.Debug("nvidia stt: could not split the result by speaker, emitting it unsplit")
		return whole
	}
	out := make([]stt.Result, 0, len(runs))
	for i, r := range runs {
		out = append(out, stt.Result{
			Text: r.Text, Final: true, EndOfTurn: i == len(runs)-1, Language: lang, Speaker: fmt.Sprint(r.Speaker),
		})
	}
	return out
}

// newSTTSettings is the starting state of the streaming service, taken from
// what it was built with once its defaults are applied.
func newSTTSettings(cfg STTConfig) *STTSettings {
	s := &STTSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Set(nvidiaLanguage(cfg.Language))
	s.ProfanityFilter = settings.Set(cfg.ProfanityFilter)
	s.AutomaticPunctuation = settings.Set(boolOrTrue(cfg.AutomaticPunctuation))
	s.VerbatimTranscripts = settings.Set(boolOrTrue(cfg.VerbatimTranscripts))
	s.BoostedLMWords = settings.Set(cfg.BoostedLMWords)
	s.BoostedLMScore = settings.Set(floatOr(cfg.BoostedLMScore, defaultBoostedLMScore))
	s.MaxAlternatives = settings.Set(cfg.MaxAlternatives)
	s.InterimResults = settings.Set(boolOrTrue(cfg.InterimResults))
	s.WordTimeOffsets = settings.Set(cfg.WordTimeOffsets)
	s.SpeakerDiarization = settings.Set(cfg.SpeakerDiarization)
	s.MaxSpeakers = settings.Set(cfg.MaxSpeakers)
	if cfg.SpeakerFormat != "" {
		s.SpeakerFormat = settings.Set(cfg.SpeakerFormat)
	}
	return s
}

// recognition is the recognition the settings ask for.
func (s *STTSettings) recognition() recognition {
	return recognition{
		language:             s.Language.Or(""),
		model:                s.Model.Or(""),
		profanityFilter:      s.ProfanityFilter.Or(false),
		automaticPunctuation: s.AutomaticPunctuation.Or(true),
		verbatimTranscripts:  s.VerbatimTranscripts.Or(true),
		boostedWords:         s.BoostedLMWords.Or(nil),
		boostedScore:         s.BoostedLMScore.Or(defaultBoostedLMScore),
		maxAlternatives:      s.MaxAlternatives.Or(1),
		wordTimeOffsets:      s.WordTimeOffsets.Or(false),
		diarization:          s.SpeakerDiarization.Or(false),
		maxSpeakers:          s.MaxSpeakers.Or(0),
	}
}

// newSegmentedSTTSettings is the starting state of the batch service, taken
// from what it was built with once its defaults are applied.
func newSegmentedSTTSettings(cfg SegmentedSTTConfig) *SegmentedSTTSettings {
	s := &SegmentedSTTSettings{}
	s.Model = settings.Set(cfg.Model)
	s.Language = settings.Set(nvidiaLanguage(cfg.Language))
	s.ProfanityFilter = settings.Set(cfg.ProfanityFilter)
	s.AutomaticPunctuation = settings.Set(boolOrTrue(cfg.AutomaticPunctuation))
	s.VerbatimTranscripts = settings.Set(cfg.VerbatimTranscripts != nil && *cfg.VerbatimTranscripts)
	s.BoostedLMWords = settings.Set(cfg.BoostedLMWords)
	s.BoostedLMScore = settings.Set(floatOr(cfg.BoostedLMScore, defaultBoostedLMScore))
	s.MaxAlternatives = settings.Set(cfg.MaxAlternatives)
	s.WordTimeOffsets = settings.Set(cfg.WordTimeOffsets)
	s.SpeakerDiarization = settings.Set(cfg.SpeakerDiarization)
	s.MaxSpeakers = settings.Set(cfg.MaxSpeakers)
	if cfg.SpeakerFormat != "" {
		s.SpeakerFormat = settings.Set(cfg.SpeakerFormat)
	}
	return s
}

// recognition is the recognition the settings ask for.
func (s *SegmentedSTTSettings) recognition() recognition {
	return recognition{
		language:             s.Language.Or(""),
		model:                s.Model.Or(""),
		profanityFilter:      s.ProfanityFilter.Or(false),
		automaticPunctuation: s.AutomaticPunctuation.Or(true),
		verbatimTranscripts:  s.VerbatimTranscripts.Or(false),
		boostedWords:         s.BoostedLMWords.Or(nil),
		boostedScore:         s.BoostedLMScore.Or(defaultBoostedLMScore),
		maxAlternatives:      s.MaxAlternatives.Or(1),
		wordTimeOffsets:      s.WordTimeOffsets.Or(false),
		diarization:          s.SpeakerDiarization.Or(false),
		maxSpeakers:          s.MaxSpeakers.Or(0),
	}
}

// floatOr returns *p, or def when p is nil.
func floatOr(p *float64, def float64) float64 {
	if p == nil {
		return def
	}
	return *p
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (c *sttConnector) Settings() any { return c.live }

// ServiceLanguage names a language the way Riva does, implementing
// stt.LanguageNamer.
func (c *sttConnector) ServiceLanguage(l language.Language) string { return nvidiaLanguage(l) }

// UpdateSettings asks for the stream to be reopened whenever anything but the
// locally applied speaker format changed, implementing stt.SettingsUpdater: the
// stream reads its configuration once, when it opens. The base defers the
// reopen until the user stops speaking, so it does not cut into a turn.
func (c *sttConnector) UpdateSettings(_ context.Context, changed settings.Changed) (bool, error) {
	return len(changed.Except(localSTTFields...)) > 0, nil
}

// Settings is the configuration a caller may change while the pipeline runs,
// implementing stt.SettingsHolder.
func (t *segmentedTranscriber) Settings() any { return t.live }

// ServiceLanguage names a language the way Riva does, implementing
// stt.LanguageNamer.
func (t *segmentedTranscriber) ServiceLanguage(l language.Language) string { return nvidiaLanguage(l) }

var (
	_ stt.SettingsUpdater = (*sttConnector)(nil)
	_ stt.LanguageNamer   = (*sttConnector)(nil)
	_ stt.SettingsHolder  = (*segmentedTranscriber)(nil)
	_ stt.LanguageNamer   = (*segmentedTranscriber)(nil)
	_ stt.SegmentRunner   = (*segmentedTranscriber)(nil)
)
