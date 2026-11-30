package polly

import (
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/polly/types"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/service/settings"
)

// TestUpdatedSettingsApplyToTheNextRequest checks a change made while the
// pipeline runs reaches the request that follows it.
func TestUpdatedSettingsApplyToTheNextRequest(t *testing.T) {
	live := newTTSSettings(Config{Voice: defaultVoice, Language: defaultLanguage})
	delta := &TTSSettings{
		Engine:       settings.Set("standard"),
		Pitch:        settings.Set("high"),
		LexiconNames: settings.Set([]string{"names"}),
	}
	delta.Voice = settings.Set("Matthew")
	delta.Language = settings.Set("en-GB")
	if _, err := settings.Apply(live, delta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	in := live.request("hi", 16000)
	if in.VoiceId != types.VoiceId("Matthew") || in.Engine != types.EngineStandard {
		t.Errorf("voice = %q, engine = %q, want the updated ones", in.VoiceId, in.Engine)
	}
	if !slices.Equal(in.LexiconNames, []string{"names"}) {
		t.Errorf("lexicons = %v, want the updated list", in.LexiconNames)
	}
	text := aws.ToString(in.Text)
	if !strings.Contains(text, "xml:lang='en-GB'") || !strings.Contains(text, "pitch='high'") {
		t.Errorf("ssml = %s, want the updated language and pitch", text)
	}
}

func TestPollyLanguage(t *testing.T) {
	for l, want := range map[language.Language]string{
		language.English:      "en-US",
		language.Chinese:      "cmn-CN",
		language.Arabic:       "arb",
		language.PortugueseBR: "pt-BR",
		language.Norwegian:    "nb-NO",
	} {
		if got := pollyLanguage(l); got != want {
			t.Errorf("pollyLanguage(%s) = %q, want %q", l, got, want)
		}
	}
}
