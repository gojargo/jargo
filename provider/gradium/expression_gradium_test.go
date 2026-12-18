package gradium_test

import (
	"testing"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/provider/gradium"
)

func TestGradiumExpressionAdapterCapabilities(t *testing.T) {
	c := gradium.ExpressionAdapter{}.Capabilities()
	if c.AllowsFreeTextSounds || c.AllowsFreeTextDelivery {
		t.Error("free text allowed")
	}
	if !c.Emphasis || !c.Reactions {
		t.Errorf("emphasis %v, reactions %v, want both", c.Emphasis, c.Reactions)
	}
	if c.PauseRangeMS == nil || *c.PauseRangeMS != [2]int{100, 2000} {
		t.Errorf("pause range %v, want 100 to 2000", c.PauseRangeMS)
	}
	if c.DeliveryScope != "" && c.DeliveryScope != expressive.DeliveryScopeAnywhere {
		t.Errorf("delivery scope %q, want anywhere", c.DeliveryScope)
	}
	names := []struct {
		got  func(string) (string, bool)
		name string
		want string
	}{
		{c.SoundName, "laugh", "laughter"},
		{c.SoundName, "clear throat", "throatclearing"},
		{c.DeliveryName, "amused", "amused"},
		{c.DeliveryName, "reassuring", "soothing"},
	}
	for _, n := range names {
		if got, ok := n.got(n.name); !ok || got != n.want {
			t.Errorf("%q is performed as %q (%v), want %q", n.name, got, ok, n.want)
		}
	}
	// A name Gradium doesn't perform isn't sent.
	if got, ok := c.DeliveryName("warm"); ok {
		t.Errorf("warm is performed as %q, want not at all", got)
	}
}

func TestTheDeliveryIsHeldWhereItChangesAndWhereASentenceStarts(t *testing.T) {
	a := gradium.ExpressionAdapter{}
	cases := []struct {
		text               string
		delivery, previous []string
		want               string
	}{
		{"Hi.", []string{"amused"}, nil, "<[amused]> Hi."},
		{"Hi.", []string{"amused"}, []string{"amused"}, "Hi."},
		{"Hi.", []string{"sad"}, []string{"amused"}, "<[sad]> Hi."},
		// Gradium keeps a delivery between messages, so the baseline is stated.
		{"Bye.", []string{}, []string{"amused"}, "<[none]> Bye."},
		{"Bye.", []string{}, nil, "<[none]> Bye."},
		{"Bye.", []string{}, []string{}, "Bye."},
	}
	for _, tc := range cases {
		if got := a.FormatText(tc.text, tc.delivery, tc.previous); got != tc.want {
			t.Errorf("FormatText(%q, %v, %v) = %q, want %q", tc.text, tc.delivery, tc.previous, got, tc.want)
		}
	}
}

func TestGradiumSoundsPausesAndEmphasis(t *testing.T) {
	a := gradium.ExpressionAdapter{}
	if got := a.FormatSound("laughter"); got != " <[laughter]> " {
		t.Errorf("sound %q", got)
	}
	if got := a.FormatPause(800); got != ` <break time="0.8s"/> ` {
		t.Errorf("pause %q", got)
	}
	// A backchannel holding a tilde fails Gradium's session.
	if got := a.FormatReaction("oh~ no"); got != " <[[oh no]]> " {
		t.Errorf("reaction %q", got)
	}
	if got := a.FormatText("really.", []string{"emphasis"}, []string{"emphasis"}); got != "<**>really<**>." {
		t.Errorf("emphasis %q", got)
	}
}
