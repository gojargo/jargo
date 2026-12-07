package camb

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/expressive/formatter"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/workers"
)

func same(words string, _ frames.TextType) (string, bool) { return words, true }

func asIs(words string) (string, bool) { return words, true }

// formatted is the request a unit written by the LLM becomes for Camb.
func formatted(unit string) string {
	f := formatter.NewExpressionFormatter(func() expressive.ExpressionAdapter { return ExpressionAdapter{} }, "tts")
	return f.Format(f.Parse(unit, true), frames.TextTypeSentence, same, asIs).Text
}

func expect(t *testing.T, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestTheAdaptersCapabilities(t *testing.T) {
	c := ExpressionAdapter{}.Capabilities()
	if c.AllowsFreeTextSounds || c.AllowsFreeTextDelivery || c.Emphasis {
		t.Errorf("capabilities = %+v", c)
	}
	// The empty scope reads as anywhere.
	if c.DeliveryScope != "" && c.DeliveryScope != expressive.DeliveryScopeAnywhere {
		t.Errorf("delivery scope = %q, want anywhere", c.DeliveryScope)
	}
	for _, tt := range []struct {
		name  func(string) (string, bool)
		label string
		want  string
	}{
		{c.SoundName, "laugh", "laughing"},
		{c.SoundName, "sigh", "sighing"},
		{c.DeliveryName, "warm", "warm"},
		{c.DeliveryName, "sympathetic", "empathetic"},
		// A name the adapter doesn't declare isn't performed.
		{c.SoundName, "beatbox", ""},
		{c.DeliveryName, "british accent", ""},
	} {
		if got, _ := tt.name(tt.label); got != tt.want {
			t.Errorf("%q is performed as %q, want %q", tt.label, got, tt.want)
		}
	}
}

func TestATagWhereTheDeliveryChanges(t *testing.T) {
	a := ExpressionAdapter{}
	expect(t, a.FormatText("Hi.", []string{"happy"}, nil), "[happy] Hi.")
	expect(t, a.FormatText("Hi.", []string{"happy"}, []string{"happy"}), "Hi.")
	expect(t, a.FormatText("Hi.", []string{"sad"}, []string{"happy"}), "[sad] Hi.")
}

func TestSeveralDeliveriesAreOneCommaSeparatedTag(t *testing.T) {
	a := ExpressionAdapter{}
	// Camb's guide combines deliveries as "[happy, excited] We're going to Paris!".
	expect(t, a.FormatText("Hi.", []string{"happy", "excited"}, nil), "[happy, excited] Hi.")
	expect(t, a.FormatText("Hi.", []string{"happy", "excited"}, []string{"happy"}), "[happy, excited] Hi.")
}

func TestAReturnToTheBaselineWritesNoTag(t *testing.T) {
	a := ExpressionAdapter{}
	expect(t, a.FormatText("Bye.", []string{}, []string{"happy"}), "Bye.")
	expect(t, a.FormatText("Bye.", []string{}, nil), "Bye.")
	expect(t, a.FormatEnd([]string{"happy"}), "")
}

func TestSoundsAndPauses(t *testing.T) {
	a := ExpressionAdapter{}
	expect(t, a.FormatSound("laughing"), " [laughing] ")
	// The break as Camb's emotional voice control guide writes it, spaced apart.
	expect(t, a.FormatPause(600), " <break time='600ms'/> ")
}

func TestExpressionAdapterFollowsTheModel(t *testing.T) {
	for _, tt := range []struct {
		model   string
		adapter expressive.ExpressionAdapter
	}{
		{"mars-instruct", ExpressionAdapter{}},
		{"mars-flash", expressive.BaseExpressionAdapter{}},
		{"mars-pro", expressive.BaseExpressionAdapter{}},
		// The 8.1 beta models take a different, smaller tag set.
		{"mars-8.1-flash-beta", expressive.BaseExpressionAdapter{}},
	} {
		s := newSynthesizer(Config{Model: tt.model}, nil)
		if got := s.ExpressionAdapter(); reflect.TypeOf(got) != reflect.TypeOf(tt.adapter) {
			t.Errorf("%s: adapter %T, want %T", tt.model, got, tt.adapter)
		}
	}
}

func TestADeliveryIsWrittenAsCambTagsItPerforms(t *testing.T) {
	expect(t, formatted("<<warm>> It's [[laugh]] back. [[pause 600]]"),
		"[warm] It's [laughing] back. <break time='600ms'/>")
}

func TestSympatheticIsWrittenAsTheTagCambPerforms(t *testing.T) {
	// Camb performs the delivery as "[empathetic]", the name its guide lists.
	expect(t, formatted("<<sympathetic>> I'm sorry about the wait."), "[empathetic] I'm sorry about the wait.")
}

func TestAPauseIsClampedIntoTheRangeOffered(t *testing.T) {
	for _, tt := range []struct{ written, sent int }{{5, 100}, {600, 600}, {20000, 10000}} {
		expect(t, formatted(fmt.Sprintf("Hi. [[pause %d]]", tt.written)),
			fmt.Sprintf("Hi. <break time='%dms'/>", tt.sent))
	}
}

func TestAnUnknownDeliveryLeavesTheWordsSpoken(t *testing.T) {
	// The delivery isn't performed, but the words still are.
	expect(t, formatted("<<british accent>> Hello there."), "Hello there.")
}

func TestTheTagsAreSentInTheTextTheVendorReads(t *testing.T) {
	var mu sync.Mutex
	var texts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		text, _ := body["text"].(string)
		texts = append(texts, text)
		mu.Unlock()
		_, _ = w.Write(make([]byte, 200))
	}))
	t.Cleanup(srv.Close)

	task := pipeline.NewWorker(pipeline.New(NewTTS(Config{APIKey: "key", URL: srv.URL, Model: "mars-instruct"})),
		pipeline.WorkerConfig{Params: pipeline.Params{EnableExpressiveConversation: true}})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrames([]frames.Frame{
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame("<<warm>> It's [[laugh]] back."),
		frames.NewLLMFullResponseEndFrame(),
	})
	time.Sleep(200 * time.Millisecond)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	// mars-instruct reads the tags in the text, so the service sends them as
	// written.
	if want := []string{"[warm] It's [laughing] back."}; !slices.Equal(texts, want) {
		t.Fatalf("requests = %q, want %q", texts, want)
	}
}
