package llm_test

import (
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
)

// What an application or a framework component appends follows the prompt
// after a blank line.
func TestAnAppendedInstructionFollowsThePrompt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("APP")
		svc.AppendSystemInstruction("GUIDE")
		if got := svc.SystemInstruction(); got != "APP\n\nGUIDE" {
			t.Errorf("SystemInstruction = %q, want %q", got, "APP\n\nGUIDE")
		}
	})
}

// With no prompt of its own, an appended instruction stands alone.
func TestAnAppendedInstructionWithNoPromptStandsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.AppendSystemInstruction("GUIDE")
		if got := svc.SystemInstruction(); got != "GUIDE" {
			t.Errorf("SystemInstruction = %q, want %q", got, "GUIDE")
		}
	})
}

func TestAppendedInstructionsJoinInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("APP")
		svc.AppendSystemInstruction("G1")
		svc.AppendSystemInstruction("G2")
		if got := svc.SystemInstruction(); got != "APP\n\nG1\n\nG2" {
			t.Errorf("SystemInstruction = %q, want %q", got, "APP\n\nG1\n\nG2")
		}
	})
}

// A prompt set after something was appended goes first, and keeps what was
// appended.
func TestAPromptSetAfterAnAppendComposes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.AppendSystemInstruction("GUIDE")
		svc.SetSystemInstruction("APP")
		if got := svc.SystemInstruction(); got != "APP\n\nGUIDE" {
			t.Errorf("SystemInstruction = %q, want %q", got, "APP\n\nGUIDE")
		}
	})
}

// Every tool sync composes the instruction again, so an unchanged one is not
// logged again.
func TestTheComposedInstructionIsLoggedOnlyWhenItChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &lockedLog{}
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(previous) })

		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("APP")
		before := len(logs.lines("DEBUG", "System instruction composed"))

		svc.AppendSystemInstruction("GUIDE")
		syncTools(svc)
		syncTools(svc)
		svc.AppendSystemInstruction("MORE")

		composed := logs.lines("DEBUG", "System instruction composed")[before:]
		if len(composed) != 2 {
			t.Fatalf("the instruction was logged %d times, want once per change (2)", len(composed))
		}
		// The text handler quotes the message, so the joining blank line reads
		// as escaped newlines.
		if !strings.Contains(composed[0], `APP\n\nGUIDE`) {
			t.Errorf("first composition logged %q, want it to carry APP then GUIDE", composed[0])
		}
		if !strings.Contains(composed[1], "MORE") {
			t.Errorf("second composition logged %q, want it to carry MORE", composed[1])
		}
	})
}

// A cancellable tool composes its guidance after what was appended, without
// repeating it.
func TestTheCancelToolGuidanceFollowsWhatWasAppended(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("APP")
		svc.AppendSystemInstruction("GUIDE")
		if err := svc.RegisterFunction("write_report", noop,
			llm.WithCancelOnInterruption(false), llm.WithCancellableByLLM(true)); err != nil {
			t.Fatal(err)
		}
		syncTools(svc)

		got := svc.SystemInstruction()
		if !strings.HasPrefix(got, "APP\n\nGUIDE\n\n") {
			t.Errorf("SystemInstruction = %q, want the prompt and what was appended first", got)
		}
		if n := strings.Count(got, "GUIDE"); n != 1 {
			t.Errorf("what was appended appears %d times, want once", n)
		}
		if got == "APP\n\nGUIDE" {
			t.Error("the cancellable tool's guidance was not composed")
		}
	})
}

// Turning turn completion on composes its instructions after what was
// appended, once.
func TestTurnCompletionInstructionsFollowWhatWasAppended(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := llm.New("FakeLLM", plainGenerator{})
		svc.SetSystemInstruction("APP")
		svc.AppendSystemInstruction("GUIDE")
		task, stop := runLLM(t, svc)
		defer stop()

		task.QueueFrame(turnCompletionUpdate())
		if !waitFor(3*time.Second, func() bool { return svc.SystemInstruction() != "APP\n\nGUIDE" }) {
			t.Fatal("the turn completion instructions were never composed")
		}
		got := svc.SystemInstruction()
		if !strings.HasPrefix(got, "APP\n\nGUIDE\n\n") {
			t.Errorf("SystemInstruction = %q, want the prompt and what was appended first", got)
		}
		if n := strings.Count(got, "GUIDE"); n != 1 {
			t.Errorf("what was appended appears %d times, want once", n)
		}
	})
}

// The settings hold the instruction in force: the base prompt the service was
// built with, with what is composed onto it.
func TestTheSettingsHoldTheComposedInstruction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gen := &settingsGenerator{store: settings.LLM{SystemInstruction: settings.Set("APP")}}
		svc := llm.New("FakeLLM", gen)
		if got := svc.SystemInstruction(); got != "APP" {
			t.Fatalf("SystemInstruction() = %q, want the base prompt from the settings", got)
		}
		svc.AppendSystemInstruction("GUIDE")

		gen.mu.Lock()
		held, _ := gen.store.SystemInstruction.Value()
		gen.mu.Unlock()
		if held != "APP\n\nGUIDE" {
			t.Errorf("settings hold %q, want the composed instruction", held)
		}
		if got := svc.BaseSystemInstruction(); got != "APP" {
			t.Errorf("BaseSystemInstruction() = %q, want APP", got)
		}
	})
}
