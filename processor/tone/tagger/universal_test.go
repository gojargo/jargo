package tagger_test

// Tests for the names the tagger writes its labels as, on each service.

import (
	"maps"
	"testing"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/processor/tone/tagger"
	"github.com/gojargo/jargo/provider/azure/speech"
	"github.com/gojargo/jargo/provider/camb"
	"github.com/gojargo/jargo/provider/cartesia"
	"github.com/gojargo/jargo/provider/elevenlabs"
	"github.com/gojargo/jargo/provider/fish"
	"github.com/gojargo/jargo/provider/google/gemini"
	"github.com/gojargo/jargo/provider/gradium"
	"github.com/gojargo/jargo/provider/inworld"
	"github.com/gojargo/jargo/provider/minimax"
	"github.com/gojargo/jargo/provider/mistral"
	"github.com/gojargo/jargo/provider/soniox"
)

func adapters() map[string]expressive.ExpressionAdapter {
	return map[string]expressive.ExpressionAdapter{
		"azure":         speech.HDExpressionAdapter{},
		"camb":          camb.ExpressionAdapter{},
		"cartesia":      cartesia.ExpressionAdapter{},
		"elevenlabs":    elevenlabs.AudioTagExpressionAdapter{},
		"fish":          fish.S2ExpressionAdapter{},
		"gradium":       gradium.ExpressionAdapter{},
		"gemini":        gemini.TTSExpressionAdapter{},
		"inworld":       inworld.ExpressionAdapter{},
		"inworld flash": inworld.FlashExpressionAdapter{},
		"minimax":       minimax.ExpressionAdapter{},
		"mistral":       mistral.ExpressionAdapter{},
		"soniox":        soniox.ExpressionAdapter{},
	}
}

// breathing is a policy that breathes and offers offered, or every name when
// offered is nil.
func breathing(offered []string) expressive.ExpressionPolicy {
	policy := expressive.ExpressionPolicy{Guidance: []expressive.Guidance{expressive.GuidanceBreathe}}
	if offered != nil {
		policy.Delivery = []expressive.ExpressionDelivery{}
		policy.Sounds = []expressive.ExpressionSound{}
		for _, name := range offered {
			policy.Delivery = append(policy.Delivery, expressive.ExpressionDelivery(name))
			policy.Sounds = append(policy.Sounds, expressive.ExpressionSound(name))
		}
	}
	return policy
}

// taggerName is the name the tagger writes a label as, with a policy that
// breathes and offers offered, and empty when it writes none.
func taggerName(c *expressive.ExpressionCapabilities, label string, offered []string) string {
	space := tagger.ResolveLabelSpace(c, breathing(offered), "", nil)
	for _, names := range []tagger.Names{space.Breaths, space.Sounds, space.Deliveries} {
		if name, ok := names.Name(label); ok {
			return name
		}
	}
	return ""
}

func asMap(names tagger.Names) map[string]string {
	out := map[string]string{}
	for _, n := range names {
		out[n.Label] = n.Name
	}
	return out
}

func identity(kinds ...string) map[string]string {
	out := map[string]string{}
	for _, k := range kinds {
		out[k] = k
	}
	return out
}

func TestTheTaggerWritesEachCoreNameTheServicePerformsAsItself(t *testing.T) {
	for service, a := range adapters() {
		c := a.Capabilities()
		for _, name := range expressive.CoreDelivery() {
			want := ""
			if performed, _ := c.DeliveryName(string(name)); performed != "" {
				want = string(name)
			}
			if got := taggerName(c, string(name), nil); got != want {
				t.Errorf("%s: delivery %q is written %q, want %q", service, name, got, want)
			}
		}
		for _, name := range expressive.CoreSounds() {
			want := ""
			if performed, _ := c.SoundName(string(name)); performed != "" {
				want = string(name)
			}
			if got := taggerName(c, string(name), nil); got != want {
				t.Errorf("%s: sound %q is written %q, want %q", service, name, got, want)
			}
		}
	}
}

func TestEachKindOfBreathTheServicePerformsIsOffered(t *testing.T) {
	for service, kinds := range map[string][]string{
		"azure":         {"light breath"},
		"camb":          {},
		"cartesia":      {},
		"elevenlabs":    {"light breath", "deep breath", "exhale"},
		"fish":          {"light breath", "deep breath", "exhale"},
		"gemini":        {"light breath", "deep breath", "exhale"},
		"gradium":       {},
		"inworld":       {"light breath"},
		"inworld flash": {"light breath"},
		"minimax":       {"light breath", "deep breath", "exhale"},
		"mistral":       {"light breath"},
		"soniox":        {"exhale"},
	} {
		space := tagger.ResolveLabelSpace(adapters()[service].Capabilities(), breathing(nil), "", nil)
		if got := asMap(space.Breaths); !maps.Equal(got, identity(kinds...)) {
			t.Errorf("%s: breaths %v, want %v", service, got, identity(kinds...))
		}
	}
}

func TestAPolicyThatNamesOnlyAKindOfBreathStillBreathes(t *testing.T) {
	for _, tt := range []struct {
		offered []string
		kinds   []string
	}{
		{[]string{"deep breath"}, []string{"deep breath"}},
		{[]string{"sigh", "deep breath"}, []string{"deep breath"}},
		{[]string{"light breath", "exhale"}, []string{"light breath", "exhale"}},
	} {
		policy := expressive.ExpressionPolicy{Guidance: []expressive.Guidance{expressive.GuidanceBreathe}}
		for _, name := range tt.offered {
			policy.Sounds = append(policy.Sounds, expressive.ExpressionSound(name))
		}

		space := tagger.ResolveLabelSpace(elevenlabs.AudioTagExpressionAdapter{}.Capabilities(), policy, "", nil)

		if got := asMap(space.Breaths); !maps.Equal(got, identity(tt.kinds...)) {
			t.Errorf("offering %q: breaths %v, want %v", tt.offered, got, identity(tt.kinds...))
		}
		if got, _ := space.Sounds.Name("breath"); got != tt.kinds[0] {
			t.Errorf("offering %q: a breath is written %q, want %q", tt.offered, got, tt.kinds[0])
		}
	}
}

func TestALabelIsWrittenAsItselfWhereTheServicePerformsIt(t *testing.T) {
	c := &expressive.ExpressionCapabilities{
		Sounds:   []expressive.ExpressionTerm{{Name: "laughter"}},
		Delivery: []expressive.ExpressionTerm{{Name: "happy"}},
		ServiceVocabulary: map[expressive.UniversalName][]string{
			expressive.DeliveryWarm: {"content", "happy"},
			expressive.SoundLaugh:   {"laughter"},
		},
	}

	for label, want := range map[string]string{"warm": "warm", "laugh": "laugh", "sad": "", "sigh": ""} {
		if got := taggerName(c, label, nil); got != want {
			t.Errorf("%q is written %q, want %q", label, got, want)
		}
	}
}

func TestADevelopersNameForALabelIsWrittenWhereThePolicyOffersIt(t *testing.T) {
	c := &expressive.ExpressionCapabilities{
		Delivery: []expressive.ExpressionTerm{{Name: "calm"}, {Name: "reassuring"}},
	}
	vocabulary := map[string][]string{"calm": {"reassuring"}}
	written := func(offered []expressive.ExpressionDelivery) string {
		space := tagger.ResolveLabelSpace(c, expressive.ExpressionPolicy{Delivery: offered}, "", vocabulary)
		name, _ := space.Deliveries.Name("calm")
		return name
	}

	for _, tt := range []struct {
		offered []expressive.ExpressionDelivery
		want    string
	}{
		{nil, "reassuring"},
		{[]expressive.ExpressionDelivery{expressive.DeliveryCalm}, "calm"},
		{[]expressive.ExpressionDelivery{expressive.DeliveryHappy}, ""},
	} {
		if got := written(tt.offered); got != tt.want {
			t.Errorf("offering %q: calm is written %q, want %q", tt.offered, got, tt.want)
		}
	}
}
