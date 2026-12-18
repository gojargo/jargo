package nemotron

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"reflect"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor/voicemail"
)

// verdictSettle is long enough for the detector's silence timer and its
// voicemail handler to fire.
const verdictSettle = time.Second

func said(text string) frames.Frame { return frames.NewTranscriptionFrame(text, "", "") }

// voicemailServer answers the voicemail question with replies, one per request,
// adding each request's body to asked. A reply is the option to choose, or a
// handler that answers in its place.
func voicemailServer(asked *[]map[string]any, replies ...any) handler {
	var mu sync.Mutex
	return func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			return models(r)
		}
		mu.Lock()
		defer mu.Unlock()
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(data, &body)
		*asked = append(*asked, body)
		next := replies[0]
		replies = replies[1:]
		if answer, ok := next.(handler); ok {
			return answer(r)
		}
		chosen, _ := next.(string)
		probabilities := map[string]any{}
		for _, option := range voicemail.Question().OptionNames() {
			probabilities[option] = 0.0
			if option == chosen {
				probabilities[option] = 1.0
			}
		}
		return reply(map[string]any{"voicemail": map[string]any{
			"type": "choice", "choice": chosen, "probabilities": probabilities, "confidence": 1.0,
		}}, usage), nil
	}
}

// verdicts counts the verdicts a detector fired.
type verdicts struct {
	mu                      sync.Mutex
	voicemail, conversation int
}

func (v *verdicts) get() (voicemailCount, conversationCount int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.voicemail, v.conversation
}

// voicemailDetector is a detector asking Nemotron through handle, and the
// verdicts it fires.
func voicemailDetector(t *testing.T, handle handler) (*voicemail.Detector, *verdicts) {
	t.Helper()
	client, _ := stub(t, handle)
	d, err := voicemail.New(voicemail.Config{
		Classifier:             newNemotron(t, client),
		DecisionTimeout:        new(200 * time.Millisecond),
		VoicemailResponseDelay: new(100 * time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}
	return d, countVerdicts(d)
}

func countVerdicts(d *voicemail.Detector) *verdicts {
	v := &verdicts{}
	d.Events().Add(voicemail.EventVoicemailDetected, func(context.Context, any, ...any) {
		v.mu.Lock()
		v.voicemail++
		v.mu.Unlock()
	})
	d.Events().Add(voicemail.EventConversationDetected, func(context.Context, any, ...any) {
		v.mu.Lock()
		v.conversation++
		v.mu.Unlock()
	})
	return v
}

func runDetector(t *testing.T, d *voicemail.Detector, script ...frames.Frame) {
	t.Helper()
	pipelinetest.RunTest(t, d, pipelinetest.Options{FramesToSend: script, StartTimeout: 5 * time.Second})
}

// The voicemail detector deciding with Nemotron, from what speech-to-text
// heard.

func TestVoicemailDetectsAVoicemailGreetingFromTheTranscript(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var asked []map[string]any
		greeting := "Hi, you've reached Dana. Please leave a message after the beep."
		d, fired := voicemailDetector(t, voicemailServer(&asked, "voicemail"))
		runDetector(t, d, said(greeting), pipelinetest.NewSleepFrame(verdictSettle))

		if v, c := fired.get(); v != 1 || c != 0 {
			t.Fatalf("fired %d voicemail and %d conversation, want one voicemail", v, c)
		}
		question := voicemail.Question()
		criteria := map[string]any{}
		for _, o := range question.Options {
			criteria[o.Name] = o.Description
		}
		want := []map[string]any{{
			"model": DefaultModel,
			"state": greeting,
			"questions": map[string]any{"voicemail": map[string]any{
				"type": "choice", "instructions": question.Instructions, "criteria": criteria,
			}},
		}}
		if !reflect.DeepEqual(asked, want) {
			t.Fatalf("asked %v\nwant %v", asked, want)
		}
	})
}

func TestVoicemailDetectsAPerson(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var asked []map[string]any
		d, fired := voicemailDetector(t, voicemailServer(&asked, "conversation"))
		runDetector(t, d, said("Hello? Who's calling?"), pipelinetest.NewSleepFrame(verdictSettle))
		if v, c := fired.get(); v != 0 || c != 1 {
			t.Fatalf("fired %d voicemail and %d conversation, want one conversation", v, c)
		}
	})
}

func TestVoicemailAsksAgainAsTheGreetingGoesOn(t *testing.T) {
	t.Parallel()
	// "Hi, this is Sam" could be a person; the rest of the greeting decides.
	synctest.Test(t, func(t *testing.T) {
		var asked []map[string]any
		d, fired := voicemailDetector(t, voicemailServer(&asked, "conversation", "voicemail"))
		runDetector(t, d,
			frames.NewUserStartedSpeakingFrame(),
			said("Hi, this is Sam."),
			pipelinetest.NewSleepFrame(200*time.Millisecond),
			said("I'm not available right now. Leave a message."),
			frames.NewUserStoppedSpeakingFrame(),
			pipelinetest.NewSleepFrame(verdictSettle),
		)
		var states []any
		for _, body := range asked {
			states = append(states, body["state"])
		}
		want := []any{"Hi, this is Sam.", "Hi, this is Sam. I'm not available right now. Leave a message."}
		if !slices.Equal(states, want) {
			t.Fatalf("asked about %q, want %q", states, want)
		}
		if v, c := fired.get(); v != 1 || c != 0 {
			t.Fatalf("fired %d voicemail and %d conversation, want one voicemail", v, c)
		}
	})
}

func TestVoicemailARejectedRequestLetsTheCallGoOn(t *testing.T) {
	t.Parallel()
	// With no answer, the detector assumes a person, so the bot still speaks.
	synctest.Test(t, func(t *testing.T) {
		var asked []map[string]any
		d, fired := voicemailDetector(t, voicemailServer(&asked, failing(500, "internal error")))
		runDetector(t, d, said("Hello?"), pipelinetest.NewSleepFrame(verdictSettle))
		if len(asked) != 1 {
			t.Fatalf("asked %d times, want once", len(asked))
		}
		if v, c := fired.get(); v != 0 || c != 1 {
			t.Fatalf("fired %d voicemail and %d conversation, want one conversation", v, c)
		}
	})
}

// Live: NVIDIA's API catalog, or the self-hosted server named in the
// environment.

// liveClassifier is a classifier asking NVIDIA's API catalog, or the
// self-hosted server NEMOTRON_DECISION_BASE_URL names. It skips the test when
// neither is set up.
func liveClassifier(t *testing.T) *Classifier {
	t.Helper()
	key, baseURL := os.Getenv("NVIDIA_API_KEY"), os.Getenv("NEMOTRON_DECISION_BASE_URL")
	if key == "" && baseURL == "" {
		t.Skip("NVIDIA_API_KEY or NEMOTRON_DECISION_BASE_URL not set")
	}
	cfg := Config{APIKey: key}
	if baseURL != "" {
		cfg.BaseURL = baseURL
		cfg.Model = os.Getenv("NEMOTRON_DECISION_MODEL")
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Cleanup(context.Background()) })
	return c
}

func TestLiveThreeQuestions(t *testing.T) {
	c := liveClassifier(t)
	if err := c.Client().Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	results, err := c.Ask(t.Context(),
		"Hi, you've reached Sam. I can't take your call right now, leave a message.",
		[]classifier.Named[classifier.Question]{
			{Name: "voicemail", Question: classifier.YesNoQuestion{Instructions: "Is this a voicemail greeting?"}},
			{Name: "turn", Question: classifier.ChoiceQuestion{
				Instructions: "Is the speaker's turn over?",
				Options: []classifier.Option{
					{Name: "complete", Description: "finished"}, {Name: "short", Description: "a brief pause"},
				},
			}},
			{Name: "mood", Question: classifier.ScoreQuestion{
				Instructions: "How upset is the speaker?", Levels: []any{"calm", "impatient", "angry"},
			}},
		})
	if err != nil {
		t.Fatal(err)
	}
	voicemailResult, _ := results["voicemail"].(classifier.YesNoResult)
	turn, _ := results["turn"].(classifier.ChoiceResult)
	mood, _ := results["mood"].(classifier.ScoreResult)
	var total float64
	for _, p := range turn.Probabilities {
		total += p
	}
	calm, _ := mood.Probability("calm")
	angry, _ := mood.Probability("angry")
	if voicemailResult.Probability <= 0.5 || !slices.Contains([]string{"complete", "short"}, turn.Choice) ||
		math.Abs(total-1) >= 0.05 || mood.Score < 0 || mood.Score > 2 || calm <= angry {
		t.Fatalf("got %+v", results)
	}
	if c.Client().Usage().InputTokens == 0 {
		t.Fatal("no tokens counted")
	}
}

func TestLiveRoutesASupportCall(t *testing.T) {
	c := liveClassifier(t)
	transcript := []any{
		map[string]any{"role": "assistant", "content": "Thanks for calling Acme. How can I help?"},
		map[string]any{"role": "user", "content": "I was charged twice for March. I want my money back."},
	}
	results, err := c.Ask(t.Context(), transcript, []classifier.Named[classifier.Question]{
		{Name: "department", Question: classifier.ChoiceQuestion{
			Instructions: "Which team should take this call?",
			Options: []classifier.Option{
				{Name: "billing", Description: "invoices, payments, refunds"},
				{Name: "technical", Description: "bugs, outages, errors"},
				{Name: "sales", Description: "pricing, new contracts"},
			},
		}},
		{Name: "refund", Question: classifier.YesNoQuestion{
			Instructions: "Does the customer want money back?",
			Yes:          "asks for a refund, a credit, or a charge to be reversed",
			No:           "anything else",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	department, _ := results["department"].(classifier.ChoiceResult)
	refund, _ := results["refund"].(classifier.YesNoResult)
	if department.Choice != "billing" || !refund.IsYes() {
		t.Fatalf("got %+v", results)
	}
}

func liveVoicemailVerdict(t *testing.T, c *Classifier, heard string) classifier.ChoiceResult {
	t.Helper()
	results, err := c.Choice(t.Context(), heard, choice("voicemail", voicemail.Question()))
	if err != nil {
		t.Fatal(err)
	}
	return results["voicemail"]
}

func TestLiveAnswersTheVoicemailQuestion(t *testing.T) {
	for _, tc := range []struct{ heard, want string }{
		{"Hi, you've reached Dana. Please leave a message after the beep.", "voicemail"},
		{"The mailbox is full and cannot accept any messages at this time.", "voicemail"},
		{"The number you have dialed is not in service.", "voicemail"},
		{"Thank you for calling. Our office is currently closed.", "voicemail"},
		{"Hello?", "conversation"},
		{"Yeah, this is Dana, who's calling?", "conversation"},
		{"Bright Smile Dental, this is Karen, how can I help you?", "conversation"},
	} {
		t.Run(tc.heard, func(t *testing.T) {
			if got := liveVoicemailVerdict(t, liveClassifier(t), tc.heard).Choice; got != tc.want {
				t.Fatalf("chose %s, want %s", got, tc.want)
			}
		})
	}
}

func TestLiveAGreetingReadsAsVoicemailOnceItSaysSo(t *testing.T) {
	c := liveClassifier(t)
	var answers []classifier.ChoiceResult
	for _, heard := range []string{
		"Hi, this is Sam.",
		"Hi, this is Sam. I'm not available right now.",
		"Hi, this is Sam. I'm not available right now. Leave a message and I'll call you back.",
	} {
		answers = append(answers, liveVoicemailVerdict(t, c, heard))
	}
	first, last := answers[0], answers[len(answers)-1]
	if first.Choice != "conversation" || last.Choice != "voicemail" ||
		first.Probabilities["voicemail"] >= last.Probabilities["voicemail"] {
		t.Fatalf("got %+v", answers)
	}
}

func TestLiveVoicemailDetectorDecides(t *testing.T) {
	for _, tc := range []struct{ heard, verdict string }{
		{"Hi, you've reached Dana. Please leave a message after the beep.", "voicemail"},
		{"Hello? Who's this?", "conversation"},
	} {
		t.Run(tc.verdict, func(t *testing.T) {
			d, err := voicemail.New(voicemail.Config{
				Classifier:             liveClassifier(t),
				DecisionTimeout:        new(500 * time.Millisecond),
				VoicemailResponseDelay: new(100 * time.Millisecond),
			})
			if err != nil {
				t.Fatal(err)
			}
			fired := countVerdicts(d)
			pipelinetest.RunTest(t, d, pipelinetest.Options{
				FramesToSend: []frames.Frame{said(tc.heard), pipelinetest.NewSleepFrame(3 * time.Second)},
				StartTimeout: 10 * time.Second,
			})
			v, c := fired.get()
			if want := tc.verdict == "voicemail"; (v == 1 && c == 0) != want || v+c != 1 {
				t.Fatalf("fired %d voicemail and %d conversation, want one %s", v, c, tc.verdict)
			}
		})
	}
}
