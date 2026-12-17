package rtvi_test

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/rtvi"
)

// texts returns the text of every message of the given type, in order.
func textsOf(msgs []rtvi.Message, msgType string) []string {
	var out []string
	for _, m := range msgs {
		if m.Type != msgType {
			continue
		}
		if d, ok := m.Data.(rtvi.TextData); ok {
			out = append(out, d.Text)
		}
	}
	return out
}

// A conversation frame carries what the user said as the model is about to read
// it, which is not always what the transcription service heard: the turn may
// have been assembled from several transcripts, or written by the client.
func TestUserLLMTextReportsTheMessagePutToTheModel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("you are a bot")
		convo.AddUserMessage("what is the weather")

		msgs := observerHarness(t, rtvi.DefaultObserverParams(), frames.NewLLMContextFrame(convo))

		if got := textsOf(msgs, rtvi.TypeUserLLMText); len(got) != 1 || got[0] != "what is the weather" {
			t.Errorf("user-llm-text = %v, want the user's message", got)
		}
	})
}

// A conversation whose last message is not the user's is not the user being put
// to the model, so nothing is reported for it.
func TestUserLLMTextIgnoresAConversationNotEndingOnTheUser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("you are a bot")
		convo.AddUserMessage("what is the weather")
		convo.AddMessage(frames.Message{Role: frames.RoleAssistant, Text: "sunny"})

		msgs := observerHarness(t, rtvi.DefaultObserverParams(), frames.NewLLMContextFrame(convo))

		if got := textsOf(msgs, rtvi.TypeUserLLMText); len(got) != 0 {
			t.Errorf("user-llm-text = %v, want nothing: the model is not answering the user", got)
		}
	})
}

// A user message made of content parts, such as a file with a question about
// it, is reported by the text of its parts.
func TestUserLLMTextReportsTheTextOfContentParts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("you are a bot")
		convo.AddMessage(frames.CreateImageURLMessage(frames.RoleUser, "https://example.com/a.png", "What is in this image?"))

		msgs := observerHarness(t, rtvi.DefaultObserverParams(), frames.NewLLMContextFrame(convo))

		if got := textsOf(msgs, rtvi.TypeUserLLMText); len(got) != 1 || got[0] != "What is in this image?" {
			t.Errorf("user-llm-text = %q, want the text part", got)
		}
	})
}

// An empty user message is still the user's message put to the model.
func TestUserLLMTextReportsAnEmptyMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("you are a bot")
		convo.AddUserMessage("")

		msgs := observerHarness(t, rtvi.DefaultObserverParams(), frames.NewLLMContextFrame(convo))

		if got := textsOf(msgs, rtvi.TypeUserLLMText); len(got) != 1 || got[0] != "" {
			t.Errorf("user-llm-text = %q, want one empty text", got)
		}
	})
}

// Tool results are the tool's message, not the user's.
func TestUserLLMTextIgnoresToolResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("you are a bot")
		results := []frames.ToolResult{{ID: "c1", Content: "sunny"}}
		convo.AddMessage(frames.Message{Role: frames.RoleUser, ToolResults: results})

		msgs := observerHarness(t, rtvi.DefaultObserverParams(), frames.NewLLMContextFrame(convo))

		if got := textsOf(msgs, rtvi.TypeUserLLMText); len(got) != 0 {
			t.Errorf("user-llm-text = %q, want nothing for tool results", got)
		}
	})
}

func TestUserLLMCategoryCanBeTurnedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("you are a bot")
		convo.AddUserMessage("what is the weather")
		params := rtvi.DefaultObserverParams()
		params.UserLLMEnabled = off()

		msgs := observerHarness(t, params, frames.NewLLMContextFrame(convo))

		if sent(msgs, rtvi.TypeUserLLMText) {
			t.Errorf("user-llm-text was sent with the category off, got %v", types(msgs))
		}
	})
}

// The user's input being suppressed and released again is reported, so a client
// can show that it is not being listened to.
func TestUserMuteIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := observerHarness(t, rtvi.DefaultObserverParams(),
			frames.NewUserMuteStartedFrame(), frames.NewUserMuteStoppedFrame())

		for _, want := range []string{rtvi.TypeUserMuteStarted, rtvi.TypeUserMuteStopped} {
			if !sent(msgs, want) {
				t.Errorf("no %s message, got %v", want, types(msgs))
			}
		}
	})
}

func TestUserMuteCategoryCanBeTurnedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.UserMuteEnabled = off()

		msgs := observerHarness(t, params,
			frames.NewUserMuteStartedFrame(), frames.NewUserMuteStoppedFrame())

		if sent(msgs, rtvi.TypeUserMuteStarted) || sent(msgs, rtvi.TypeUserMuteStopped) {
			t.Errorf("mute was reported with the category off, got %v", types(msgs))
		}
	})
}

// The bot transcription says the same thing as the model's tokens, a sentence at
// a time, for a client rendering whole sentences rather than a growing stream.
func TestBotTranscriptionIsAssembledFromTheModelsTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msgs := observerHarness(t, rtvi.DefaultObserverParams(),
			frames.NewLLMTextFrame("Hello"),
			frames.NewLLMTextFrame(" there."),
			// A sentence boundary is only confirmed by what follows it.
			frames.NewLLMTextFrame(" Next"),
			frames.NewLLMTextFrame(" one."),
			frames.NewLLMTextFrame(" X"),
		)

		if got := textsOf(msgs, rtvi.TypeBotTranscription); len(got) != 2 ||
			got[0] != "Hello there." || got[1] != " Next one." {
			t.Errorf("bot-transcription = %q, want one message per sentence", got)
		}
		// Every token still goes out on its own channel.
		if got := len(textsOf(msgs, rtvi.TypeBotLLMText)); got != 5 {
			t.Errorf("got %d bot-llm-text messages, want one per token", got)
		}
	})
}

// Turning off what the model produced silences the sentences assembled from it
// as well as the tokens themselves.
func TestBotTranscriptionIsSilencedWithTheModelsText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := rtvi.DefaultObserverParams()
		params.BotLLMEnabled = off()

		msgs := observerHarness(t, params,
			frames.NewLLMTextFrame("Hello there."), frames.NewLLMTextFrame(" X"))

		if sent(msgs, rtvi.TypeBotTranscription) || sent(msgs, rtvi.TypeBotLLMText) {
			t.Errorf("the model's text was reported with the category off, got %v", types(msgs))
		}
	})
}
