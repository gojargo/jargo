package frames_test

import (
	"slices"
	"testing"

	"github.com/gojargo/jargo/frames"
)

func message(role frames.Role, text string) *frames.Message {
	return &frames.Message{Role: role, Text: text}
}

// conversation is a system message, a question and its answer.
func conversation() []*frames.Message {
	return []*frames.Message{
		message(frames.RoleSystem, "You are helpful."),
		message(frames.RoleUser, "What's the weather?"),
		message(frames.RoleAssistant, "It's sunny."),
	}
}

// copied is messages behind pointers of their own.
func copied(messages ...*frames.Message) []*frames.Message {
	return frames.CopyMessages(values(messages))
}

func values(messages []*frames.Message) []frames.Message {
	out := make([]frames.Message, len(messages))
	for i, m := range messages {
		out[i] = *m
	}
	return out
}

func texts(messages []*frames.Message) []string {
	out := make([]string, len(messages))
	for i, m := range messages {
		out[i] = m.Text
	}
	return out
}

// sameMessages fails the test unless got holds the pointers of want, in order.
func sameMessages(t *testing.T, what string, got, want []*frames.Message) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %q, want the messages %q themselves", what, texts(got), texts(want))
	}
}

func changesNothing(p *frames.LLMContextRealtimePatch) bool {
	return len(p.Removals) == 0 && len(p.Insertions) == 0 && len(p.Appends) == 0
}

// insertion fails the test unless the patch has n insertions, and returns the one
// at index i.
func insertion(t *testing.T, p *frames.LLMContextRealtimePatch, n, i int) frames.LLMContextRealtimePatchInsertion {
	t.Helper()
	if len(p.Insertions) != n {
		t.Fatalf("%d insertions, want %d", len(p.Insertions), n)
	}
	return p.Insertions[i]
}

func TestRealtimePatchFromAnUnchangedListIsEmpty(t *testing.T) {
	t.Parallel()
	c := conversation()
	for name, list := range map[string][]*frames.Message{"same": slices.Clone(c), "copies": copied(c...)} {
		if p := frames.NewLLMContextRealtimePatchFromDiff(c, list); !changesNothing(p) {
			t.Errorf("%s: patch = %+v, want one that changes nothing", name, p)
		}
	}
}

func TestRealtimePatchDiffLeavesTheMessagesUnchanged(t *testing.T) {
	t.Parallel()
	c := conversation()
	before := slices.Clone(c)
	frames.NewLLMContextRealtimePatchFromDiff(c, []*frames.Message{message(frames.RoleUser, "Something else.")})
	sameMessages(t, "messages", c, before)
}

func TestRealtimePatchRemovesADroppedMessage(t *testing.T) {
	t.Parallel()
	c := conversation()
	p := frames.NewLLMContextRealtimePatchFromDiff(c, c[:2])
	sameMessages(t, "removals", p.Removals, c[2:])
	if len(p.Insertions) != 0 {
		t.Errorf("insertions = %v, want none", p.Insertions)
	}
}

func TestRealtimePatchInsertsANewMessageAfterTheKeptOneBeforeIt(t *testing.T) {
	t.Parallel()
	c := conversation()
	note := message(frames.RoleDeveloper, "The user is a pilot.")

	p := frames.NewLLMContextRealtimePatchFromDiff(c, []*frames.Message{c[0], note, c[1], c[2]})
	if len(p.Removals) != 0 {
		t.Errorf("removals = %v, want none", p.Removals)
	}
	got := insertion(t, p, 1, 0)
	if got.After != c[0] {
		t.Error("the note does not follow the system message")
	}
	sameMessages(t, "inserted", got.Messages, []*frames.Message{note})

	p = frames.NewLLMContextRealtimePatchFromDiff(c, append([]*frames.Message{note}, c...))
	got = insertion(t, p, 1, 0)
	if got.After != nil {
		t.Error("a message at the front is not inserted at the start")
	}
	sameMessages(t, "inserted at the front", got.Messages, []*frames.Message{note})
}

func TestRealtimePatchForAWholeNewListReplacesEveryMessage(t *testing.T) {
	t.Parallel()
	c := conversation()
	fresh := []*frames.Message{message(frames.RoleUser, "Start over.")}
	p := frames.NewLLMContextRealtimePatchFromDiff(c, fresh)
	sameMessages(t, "removals", p.Removals, c)
	got := insertion(t, p, 1, 0)
	if got.After != nil {
		t.Error("the new list is not inserted at the start")
	}
	sameMessages(t, "inserted", got.Messages, fresh)

	p = frames.NewLLMContextRealtimePatchFromDiff(c, nil)
	sameMessages(t, "removals for an empty list", p.Removals, c)
	if len(p.Insertions) != 0 {
		t.Errorf("insertions for an empty list = %v, want none", p.Insertions)
	}
}

func TestRealtimePatchGroupsInsertionsByPlace(t *testing.T) {
	t.Parallel()
	c := conversation()
	first, second := message(frames.RoleDeveloper, "First note."), message(frames.RoleDeveloper, "Second note.")
	p := frames.NewLLMContextRealtimePatchFromDiff(c, []*frames.Message{c[0], first, c[1], c[2], second})
	one, two := insertion(t, p, 2, 0), insertion(t, p, 2, 1)
	if one.After != c[0] || two.After != c[2] {
		t.Error("the groups do not follow the messages before them")
	}
	sameMessages(t, "first group", one.Messages, []*frames.Message{first})
	sameMessages(t, "second group", two.Messages, []*frames.Message{second})
}

func TestRealtimePatchReplacesACopyChangedInPlace(t *testing.T) {
	t.Parallel()
	c := conversation()
	copies := copied(c...)
	copies[2].Text = "[removed]"
	p := frames.NewLLMContextRealtimePatchFromDiff(c, copies)
	sameMessages(t, "removals", p.Removals, c[2:])
	got := insertion(t, p, 1, 0)
	if got.After != c[1] {
		t.Error("the changed copy does not follow the question")
	}
	sameMessages(t, "inserted", got.Messages, copies[2:])
	sameMessages(t, "patched", p.Apply(c), []*frames.Message{c[0], c[1], copies[2]})
}

func TestRealtimePatchRemovesOnlyTheDroppedOneOfTwoEqualMessages(t *testing.T) {
	t.Parallel()
	first, reply := message(frames.RoleUser, "Yes."), message(frames.RoleAssistant, "Great.")
	second := message(frames.RoleUser, "Yes.")
	p := frames.NewLLMContextRealtimePatchFromDiff([]*frames.Message{first, reply, second}, copied(reply, second))
	sameMessages(t, "removals", p.Removals, []*frames.Message{first})
	if len(p.Insertions) != 0 {
		t.Errorf("insertions = %v, want none", p.Insertions)
	}
}

func TestRealtimePatchAMessageInBothListsStandsOnlyForItself(t *testing.T) {
	t.Parallel()
	yes, reply := message(frames.RoleUser, "Yes."), message(frames.RoleAssistant, "Great.")
	messages := []*frames.Message{yes, reply}
	want := []*frames.Message{message(frames.RoleUser, "Yes."), reply, yes}
	sameMessages(t, "patched", frames.NewLLMContextRealtimePatchFromDiff(messages, want).Apply(messages), want)
}

func TestRealtimePatchMovesAMessage(t *testing.T) {
	t.Parallel()
	c := conversation()
	p := frames.NewLLMContextRealtimePatchFromDiff(c, []*frames.Message{c[0], c[2], c[1]})
	got := insertion(t, p, 1, 0)
	if len(p.Removals) != 1 || len(got.Messages) != 1 || p.Removals[0] != got.Messages[0] {
		t.Errorf("removals %q and insertion %q, want one message moved", texts(p.Removals), texts(got.Messages))
	}
}

func TestRealtimePatchComparesAServiceSpecificMessageLikeAnyOther(t *testing.T) {
	t.Parallel()
	native := map[string]any{"parts": []any{map[string]any{"text": "hi"}}}
	specific := new(frames.NewLLMSpecificMessage("google", native))
	c := conversation()
	messages := []*frames.Message{c[0], specific, c[1]}
	equal := copied(messages...)
	equal[1] = new(frames.NewLLMSpecificMessage("google",
		map[string]any{"parts": []any{map[string]any{"text": "hi"}}}))
	if p := frames.NewLLMContextRealtimePatchFromDiff(messages, equal); !changesNothing(p) {
		t.Errorf("patch from copies = %+v, want one that changes nothing", p)
	}
	p := frames.NewLLMContextRealtimePatchFromDiff(messages, c[:2])
	sameMessages(t, "removals", p.Removals, []*frames.Message{specific})
}

func TestApplyingARealtimePatchGivesTheNewList(t *testing.T) {
	t.Parallel()
	c := conversation()
	note := message(frames.RoleDeveloper, "A note.")
	for i, want := range [][]*frames.Message{
		{},
		c, c[:1], c[2:],
		{c[0], c[2]},
		append([]*frames.Message{note}, c...), append(slices.Clone(c), note),
		{c[0], note, c[2]},
		{c[2], c[1], c[0]},
		{message(frames.RoleUser, "Start over.")},
		copied(c...),
		// A message the new list holds twice ends up in both places.
		{c[2], c[1], c[2], note},
	} {
		got := frames.NewLLMContextRealtimePatchFromDiff(c, want).Apply(c)
		if !slices.Equal(texts(got), texts(want)) {
			t.Errorf("list %d: patched = %q, want %q", i, texts(got), texts(want))
		}
	}
	sameMessages(t, "the list patched", c, c)
}

func TestApplyingARealtimePatchKeepsWhatTheListGained(t *testing.T) {
	t.Parallel()
	c := conversation()
	note, fresh := message(frames.RoleDeveloper, "A note."), message(frames.RoleUser, "Start over.")
	late := message(frames.RoleAssistant, "Have a nice day!")
	gained := append(slices.Clone(c), late)

	replaced := frames.NewLLMContextRealtimePatchFromDiff(c, []*frames.Message{fresh})
	sameMessages(t, "replaced", replaced.Apply(gained), []*frames.Message{fresh, late})

	noted := frames.NewLLMContextRealtimePatchFromDiff(c, append(slices.Clone(c), note))
	sameMessages(t, "noted", noted.Apply(gained), []*frames.Message{c[0], c[1], c[2], note, late})

	appended := frames.NewLLMContextRealtimePatch(note)
	sameMessages(t, "appended", appended.Apply(c), []*frames.Message{c[0], c[1], c[2], note})
	sameMessages(t, "appended after a gain", appended.Apply(gained), []*frames.Message{c[0], c[1], c[2], late, note})
}

func TestApplyingARealtimePatchToAListThatLostAMessage(t *testing.T) {
	t.Parallel()
	c := conversation()
	note := message(frames.RoleDeveloper, "A note.")

	removal := frames.NewLLMContextRealtimePatchFromDiff(c, c[:2])
	sameMessages(t, "removal of a lost message", removal.Apply(c[:2]), c[:2])

	after := frames.NewLLMContextRealtimePatchFromDiff(c, []*frames.Message{c[0], note, c[1], c[2]})
	sameMessages(t, "insertion after a lost message", after.Apply(c[1:]), []*frames.Message{c[1], c[2], note})
}

func TestARealtimePatchDoesNotRemoveAnEqualMessage(t *testing.T) {
	t.Parallel()
	messages := []*frames.Message{message(frames.RoleUser, "Yes."), message(frames.RoleAssistant, "Great.")}
	p := frames.NewLLMContextRealtimePatch()
	p.Removals = []*frames.Message{message(frames.RoleUser, "Yes.")}
	sameMessages(t, "patched", p.Apply(messages), messages)
}

func TestAContextAppliesARealtimePatchAndReportsIt(t *testing.T) {
	t.Parallel()
	c := frames.NewLLMContext("")
	c.SetMessages(values(conversation()))
	held := c.MessagePointers()
	fresh := message(frames.RoleUser, "Start over.")
	p := frames.NewLLMContextRealtimePatchFromDiff(held, []*frames.Message{held[0], fresh})
	equal := frames.NewLLMContextRealtimePatchFromDiff(held, []*frames.Message{held[0], fresh})

	p.Apply(c.MessagePointers())
	if c.HasAppliedRealtimePatch(p) {
		t.Error("patching a list counts as the context applying the patch")
	}
	sameMessages(t, "messages before", c.MessagePointers(), held)

	c.ApplyRealtimePatch(p)
	sameMessages(t, "messages", c.MessagePointers(), []*frames.Message{held[0], fresh})
	if !c.HasAppliedRealtimePatch(p) {
		t.Error("the context does not report the patch it applied")
	}
	if c.HasAppliedRealtimePatch(equal) {
		t.Error("the context reports a patch it did not apply")
	}
	if frames.NewLLMContext("").HasAppliedRealtimePatch(p) {
		t.Error("another context reports the patch")
	}
}

func TestLLMServiceKindImpliesItsCharacteristics(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		kind                                    frames.LLMServiceKind
		answers, lateTranscript, history, audio bool
	}{
		{frames.LLMServiceKindCascade, false, false, false, false},
		{frames.LLMServiceKindAudioInput, true, true, false, false},
		{frames.LLMServiceKindRealtime, true, true, true, true},
	} {
		if tt.kind.AnswersUserTurnsOnItsOwn() != tt.answers ||
			tt.kind.UserTranscriptCanArriveAfterTurnEnd() != tt.lateTranscript ||
			tt.kind.KeepsOwnConversationHistory() != tt.history || tt.kind.AnswersInAudio() != tt.audio {
			t.Errorf("%s implies the wrong characteristics", tt.kind)
		}
	}
	f := frames.NewLLMServiceMetadataFrame("llm")
	if f.Kind != frames.LLMServiceKindCascade {
		t.Errorf("kind = %s, want a cascade LLM unless the service says otherwise", f.Kind)
	}
	f.Kind = frames.LLMServiceKindRealtime
	if c, ok := f.Copy().(*frames.LLMServiceMetadataFrame); !ok || c.Kind != frames.LLMServiceKindRealtime {
		t.Error("a copy of the metadata does not carry the kind")
	}
}

func TestRealtimePatchesBuiltAsLiteralsAreToldApart(t *testing.T) {
	t.Parallel()
	c := frames.NewLLMContext("")
	first, second := &frames.LLMContextRealtimePatch{}, &frames.LLMContextRealtimePatch{}
	c.ApplyRealtimePatch(first)
	if !c.HasAppliedRealtimePatch(first) || c.HasAppliedRealtimePatch(second) {
		t.Errorf("applied: first %v, second %v, want the first alone",
			c.HasAppliedRealtimePatch(first), c.HasAppliedRealtimePatch(second))
	}
}

func TestUpdateFrameAppliesItsMessages(t *testing.T) {
	t.Parallel()
	c := frames.NewLLMContext("")
	for _, m := range conversation() {
		c.AddMessage(*m)
	}
	held := c.MessagePointers()

	frames.NewLLMMessagesUpdateFrame(c.Messages()[1:]).ApplyTo(c)
	sameMessages(t, "after an update by value", c.MessagePointers(), held[1:])

	f := frames.NewLLMMessagesUpdateFrameFromPointers(held[2:])
	if got := texts(copied(held[2:]...)); len(f.Messages) != 1 || f.Messages[0].Text != got[0] {
		t.Errorf("messages = %+v, want copies of the ones named", f.Messages)
	}
	f.ApplyTo(c)
	sameMessages(t, "after an update by pointer", c.MessagePointers(), held[2:])
}
