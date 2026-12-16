package pipeline_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/pipeline/pipelinetest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
)

// answeringLLM answers each conversation with its name, or fails on it.
//
// fail is how it fails: "before" the response, "afterText" once part of it is
// out, or "" not at all. Like a real service, it ends its response even when it
// fails, endDelay after the error. It passes other frames on passDelay after
// they arrive.
type answeringLLM struct {
	*fakeLLM
	name      string
	fail      string
	endDelay  time.Duration
	passDelay time.Duration

	mu       sync.Mutex
	contexts []*frames.LLMContext
}

func newAnsweringLLM(name, fail string) *answeringLLM {
	l := &answeringLLM{fakeLLM: &fakeLLM{}, name: name, fail: fail}
	l.Base = processor.New(name, l)
	return l
}

func (l *answeringLLM) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := l.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	cf, ok := f.(*frames.LLMContextFrame)
	if !ok {
		_ = tasks.Sleep(ctx, l.passDelay)
		return l.PushFrame(ctx, f, dir)
	}
	l.mu.Lock()
	l.contexts = append(l.contexts, cf.Context)
	l.mu.Unlock()
	if err := l.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), processor.Downstream); err != nil {
		return err
	}
	if l.fail == "afterText" {
		if err := l.PushFrame(ctx, frames.NewLLMTextFrame("Hel"), processor.Downstream); err != nil {
			return err
		}
	}
	if l.fail != "" {
		l.PushError(ctx, "connection lost", nil, processor.ForceTreatAsPermanent())
		_ = tasks.Sleep(ctx, l.endDelay)
	} else if err := l.PushFrame(ctx, frames.NewLLMTextFrame(l.name), processor.Downstream); err != nil {
		return err
	}
	return l.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), processor.Downstream)
}

func (l *answeringLLM) answered() []*frames.LLMContext {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.contexts)
}

// retrySwitcher is a failover switcher over llms.
func retrySwitcher(t *testing.T, retry bool, llms ...*answeringLLM) *pipeline.LLMSwitcher {
	t.Helper()
	members := make([]pipeline.LLMMember, len(llms))
	for i, l := range llms {
		members[i] = l
	}
	var opts []pipeline.LLMSwitcherOption
	if retry {
		opts = append(opts, pipeline.WithRetryOnFailover())
	}
	s, err := pipeline.NewLLMSwitcher(members, pipeline.NewFailoverStrategy, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func hiContext() *frames.LLMContext {
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleUser, Text: "Hi"})
	return convo
}

func llmTexts(down []frames.Frame) []string {
	var out []string
	for _, f := range down {
		if tf, ok := f.(*frames.LLMTextFrame); ok {
			out = append(out, tf.Text)
		}
	}
	return out
}

func TestLLMSwitcherBackupAnswersTheRequestThatFailed(t *testing.T) {
	// The failed LLM ends its response a while after the error, so the retry
	// has to wait for it.
	primary := newAnsweringLLM("primary", "before")
	primary.endDelay = 100 * time.Millisecond
	backup := newAnsweringLLM("backup", "")
	s := retrySwitcher(t, true, primary, backup)
	convo := hiContext()

	down, _ := pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMContextFrame(convo), pipelinetest.NewSleepFrame(300 * time.Millisecond),
		},
	})

	if s.ActiveLLM() != backup {
		t.Errorf("active LLM = %v, want the backup", s.ActiveLLM())
	}
	if got := backup.answered(); len(got) != 1 || got[0] != convo {
		t.Errorf("backup answered %d conversations, want the one that failed", len(got))
	}
	if got := llmTexts(down); !slices.Equal(got, []string{"backup"}) {
		t.Errorf("texts = %q, want [backup]", got)
	}
	// The failed response ends before the backup's starts.
	var kinds []string
	for _, f := range down {
		switch f.(type) {
		case *frames.LLMFullResponseStartFrame:
			kinds = append(kinds, "start")
		case *frames.LLMFullResponseEndFrame:
			kinds = append(kinds, "end")
		}
	}
	if want := []string{"start", "end", "start", "end"}; !slices.Equal(kinds, want) {
		t.Errorf("responses = %v, want %v", kinds, want)
	}
}

func TestLLMSwitcherARequestAlreadyAnsweredIsNotSentAgain(t *testing.T) {
	primary, backup := newAnsweringLLM("primary", "afterText"), newAnsweringLLM("backup", "")
	s := retrySwitcher(t, true, primary, backup)
	pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMContextFrame(hiContext()), pipelinetest.NewSleepFrame(100 * time.Millisecond),
		},
	})
	if s.ActiveLLM() != backup {
		t.Errorf("active LLM = %v, want the backup", s.ActiveLLM())
	}
	if got := backup.answered(); len(got) != 0 {
		t.Errorf("backup answered %d conversations, want none", len(got))
	}
}

func TestLLMSwitcherRetryIsOffByDefault(t *testing.T) {
	primary, backup := newAnsweringLLM("primary", "before"), newAnsweringLLM("backup", "")
	s := retrySwitcher(t, false, primary, backup)
	pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMContextFrame(hiContext()), pipelinetest.NewSleepFrame(100 * time.Millisecond),
		},
	})
	if s.ActiveLLM() != backup {
		t.Errorf("active LLM = %v, want the backup", s.ActiveLLM())
	}
	if got := backup.answered(); len(got) != 0 {
		t.Errorf("backup answered %d conversations, want none", len(got))
	}
}

func TestLLMSwitcherAnInterruptionDropsTheRetry(t *testing.T) {
	// The interruption arrives after the failure, while the failed LLM is still
	// finishing its response.
	primary := newAnsweringLLM("primary", "before")
	primary.endDelay = 100 * time.Millisecond
	backup := newAnsweringLLM("backup", "")
	s := retrySwitcher(t, true, primary, backup)
	pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMContextFrame(hiContext()),
			pipelinetest.NewSleepFrame(50 * time.Millisecond),
			frames.NewInterruptionFrame(),
			pipelinetest.NewSleepFrame(200 * time.Millisecond),
		},
	})
	if s.ActiveLLM() != backup {
		t.Errorf("active LLM = %v, want the backup", s.ActiveLLM())
	}
	if got := backup.answered(); len(got) != 0 {
		t.Errorf("backup answered %d conversations, want none", len(got))
	}
}

func TestLLMSwitcherASwitchBeforeTheRetryDropsIt(t *testing.T) {
	primary := newAnsweringLLM("primary", "before")
	primary.endDelay = 100 * time.Millisecond
	backup, third := newAnsweringLLM("backup", ""), newAnsweringLLM("third", "")
	s := retrySwitcher(t, true, primary, backup, third)
	pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMContextFrame(hiContext()),
			pipelinetest.NewSleepFrame(50 * time.Millisecond),
			frames.NewManuallySwitchServiceFrame(third),
			pipelinetest.NewSleepFrame(200 * time.Millisecond),
		},
	})
	if s.ActiveLLM() != third {
		t.Errorf("active LLM = %v, want the third", s.ActiveLLM())
	}
	if got := backup.answered(); len(got) != 0 {
		t.Errorf("backup answered %d conversations, want none", len(got))
	}
	if got := third.answered(); len(got) != 0 {
		t.Errorf("third answered %d conversations, want none", len(got))
	}
}

func TestLLMSwitcherTheRequestChainsOnWhenTheBackupFailsToo(t *testing.T) {
	primary := newAnsweringLLM("primary", "before")
	backup := newAnsweringLLM("backup", "before")
	third := newAnsweringLLM("third", "")
	s := retrySwitcher(t, true, primary, backup, third)
	convo := hiContext()
	// Two failovers in a row, each waiting for the failed response to end, so
	// a busy machine needs more time than a single failover.
	down, _ := pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewLLMContextFrame(convo), pipelinetest.NewSleepFrame(500 * time.Millisecond),
		},
	})
	if s.ActiveLLM() != third {
		t.Errorf("active LLM = %v, want the third", s.ActiveLLM())
	}
	if got := backup.answered(); len(got) != 1 || got[0] != convo {
		t.Errorf("backup answered %d conversations, want the one that failed", len(got))
	}
	if got := third.answered(); len(got) != 1 || got[0] != convo {
		t.Errorf("third answered %d conversations, want the one that failed", len(got))
	}
	if got := llmTexts(down); !slices.Equal(got, []string{"third"}) {
		t.Errorf("texts = %q, want [third]", got)
	}
}

func TestLLMSwitcherTextTheLLMOnlyPassedAlongDoesNotStopTheRetry(t *testing.T) {
	// The text leaves the LLM after the switcher has started tracking the
	// request, and before the LLM fails it.
	primary := newAnsweringLLM("primary", "before")
	primary.passDelay = 50 * time.Millisecond
	backup := newAnsweringLLM("backup", "")
	s := retrySwitcher(t, true, primary, backup)
	convo := hiContext()
	pipelinetest.RunTest(t, s, pipelinetest.Options{
		FramesToSend: []frames.Frame{
			frames.NewTextFrame("hello"), frames.NewLLMContextFrame(convo),
			pipelinetest.NewSleepFrame(200 * time.Millisecond),
		},
	})
	if got := backup.answered(); len(got) != 1 || got[0] != convo {
		t.Errorf("backup answered %d conversations, want the one that failed", len(got))
	}
}
