package aggregators_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/aggregators"
)

// userFile is a PDF from the user, asked to go into the conversation.
func userFile() *frames.UserFileRawFrame {
	f := frames.NewUserFileRawFrame("", "data:application/pdf;base64,abc123", frames.FileSourceBytes,
		"doc.pdf", "application/pdf")
	f.AppendToContext = true
	return f
}

func TestUserFileFrameRunLLMFalseDoesNotRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		task, count, stop := assistantUpstream(t, convo)

		f := userFile()
		f.RunLLM = new(false)
		task.QueueFrame(f)
		time.Sleep(200 * time.Millisecond)
		stop()

		if got := count(); got != 0 {
			t.Errorf("generation ran %d times, want 0", got)
		}
		if msgs := convo.Messages(); len(msgs) != 1 {
			t.Errorf("messages %+v, want the file", msgs)
		}
	})
}

func TestUserFileFrameRunLLMDefaultRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		task, count, stop := assistantUpstream(t, convo)

		task.QueueFrame(userFile())
		awaitCount(t, count, 1, "a file appended to the conversation")
		stop()

		if msgs := convo.Messages(); len(msgs) != 1 {
			t.Errorf("messages %+v, want the file", msgs)
		}
	})
}

// TestUserFileFrameLandsAfterInProgressAssistantText checks a file arriving
// mid-reply commits the partial reply first. Beyond the order of events, it is
// what lets RemoveInvalidFileMessage, which only looks after the last
// assistant message, reach the file.
func TestUserFileFrameLandsAfterInProgressAssistantText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("")
		pair := aggregators.New(convo)
		task, seen, runDone := runPair(t, pair.Assistant())

		task.QueueFrame(frames.NewLLMFullResponseStartFrame())
		task.QueueFrame(frames.NewLLMTextFrame("I was saying..."))
		// The file is a system frame and would overtake the text; the pause lets
		// the text land first, as it would have in a real mid-reply arrival.
		time.Sleep(100 * time.Millisecond)
		f := userFile()
		f.RunLLM = new(false)
		task.QueueFrame(f)

		// Committing the reply ahead of the file is for the conversation only: the
		// turn's context and timestamp frames belong to its real end.
		if n := drainCount(seen, func(f frames.Frame) bool {
			switch f.(type) {
			case *frames.LLMContextFrame, *frames.LLMContextAssistantTimestampFrame:
				return true
			}
			return false
		}); n != 0 {
			t.Errorf("the mid-turn commit pushed %d context or timestamp frames, want none", n)
		}
		task.StopWhenDone()
		<-runDone

		msgs := convo.Messages()
		if len(msgs) != 2 || msgs[0].Role != frames.RoleAssistant || msgs[1].Role != frames.RoleUser {
			t.Fatalf("messages %+v, want the reply then the file", msgs)
		}
		if msgs[0].Text != "I was saying..." {
			t.Errorf("reply = %q, want the text said so far", msgs[0].Text)
		}
		if c := msgs[1].Content; len(c) != 1 || c[0].Type != frames.ContentPartFileBase64 {
			t.Errorf("file message content = %+v, want one inline file", c)
		}
	})
}
