package frames

import (
	"reflect"
	"slices"
	"sync/atomic"
)

// LLMContextRealtimePatchInsertion is messages an [LLMContextRealtimePatch]
// inserts into a message list, and where.
type LLMContextRealtimePatchInsertion struct {
	// After is the message the new messages follow, which the patch keeps. Nil
	// puts the new messages at the start of the list.
	After *Message
	// Messages is the messages to insert, in order.
	Messages []*Message
}

// LLMContextRealtimePatch is a context change to apply after a realtime LLM
// service has already handled it.
//
// A patch describes a change without making it, so that it can be applied on
// top of any intervening changes to the context.
//
// Patches are used for context edits in realtime services, where the provider
// keeps its own copy of the conversation. They let the [LLMContext] catch up
// later while keeping a record of how far it has caught up, which a realtime
// service reads.
//
// A patch refers to the context's messages by pointer, as
// [LLMContext.MessagePointers] returns them, so it applies to a list that holds
// those same pointers. Equal messages behind other pointers do not count.
type LLMContextRealtimePatch struct {
	// Removals is the messages to remove.
	Removals []*Message
	// Insertions is the messages to insert, one group for each place in the list
	// that gains messages.
	Insertions []LLMContextRealtimePatchInsertion
	// Appends is the messages to add at the end, after any messages the list
	// gains before the patch is applied.
	Appends []*Message

	// id identifies the patch in the record a context keeps of the patches it
	// has applied. It is given out when it is first asked for, so a patch built
	// as a literal has one too.
	id atomic.Uint64
}

// identifier returns the patch's id.
func (p *LLMContextRealtimePatch) identifier() uint64 {
	if id := p.id.Load(); id != 0 {
		return id
	}
	p.id.CompareAndSwap(0, lastRealtimePatchID.Add(1))
	return p.id.Load()
}

// lastRealtimePatchID is the last id given to a patch.
//
//nolint:gochecknoglobals // the process-wide counter patch ids come from
var lastRealtimePatchID atomic.Uint64

// NewLLMContextRealtimePatch builds a patch that adds messages at the end of a
// conversation. It changes nothing when there are none.
func NewLLMContextRealtimePatch(appends ...*Message) *LLMContextRealtimePatch {
	return &LLMContextRealtimePatch{Appends: appends}
}

// NewLLMContextRealtimePatchFromDiff works out the patch that turns messages
// into newMessages. It leaves both lists unchanged.
//
// The patch keeps a message when both lists hold it and the kept messages come
// in the same order in both. It keeps as many messages as it can, removes the
// other messages of messages, and inserts the other messages of newMessages,
// each group after the kept message it follows.
//
// A message of newMessages stands for the message of messages behind the same
// pointer. A list can also be built from copies: a message that is in only one
// of the lists stands for an equal message that is in only the other.
//
// Comparing a list with itself cannot show a message that code changed in
// place. To catch that change, give the code a copy of the messages to work on:
// a changed copy differs from its original, so the patch removes the original
// and inserts the copy.
func NewLLMContextRealtimePatchFromDiff(messages, newMessages []*Message) *LLMContextRealtimePatch {
	kept := pairKeptMessages(messages, newMessages)
	keptIndices := make(map[int]struct{}, len(kept))
	keptByNewIndex := make(map[int]int, len(kept))
	for _, pair := range kept {
		keptIndices[pair.index] = struct{}{}
		keptByNewIndex[pair.newIndex] = pair.index
	}

	patch := NewLLMContextRealtimePatch()
	for i, m := range messages {
		if _, ok := keptIndices[i]; !ok {
			patch.Removals = append(patch.Removals, m)
		}
	}

	var after *Message
	var group []*Message
	closeGroup := func() {
		if len(group) > 0 {
			patch.Insertions = append(patch.Insertions,
				LLMContextRealtimePatchInsertion{After: after, Messages: group})
			group = nil
		}
	}
	for newIndex, m := range newMessages {
		index, ok := keptByNewIndex[newIndex]
		if !ok {
			group = append(group, m)
			continue
		}
		closeGroup()
		after = messages[index]
	}
	closeGroup()
	return patch
}

// Apply returns messages with the patch's removals, insertions and appends
// made. It leaves the list it is given unchanged.
//
// Messages the list gained after the patch was worked out stay where they are.
// If the list lost a message after that, the message's removal is skipped, and
// the messages that were to follow it go at the end of the list.
//
// To patch an [LLMContext], call [LLMContext.ApplyRealtimePatch], which also
// records that the context has applied the patch.
func (p *LLMContextRealtimePatch) Apply(messages []*Message) []*Message {
	out := slices.Clone(messages)
	for _, m := range p.Removals {
		if i := slices.Index(out, m); i >= 0 {
			out = slices.Delete(out, i, i+1)
		}
	}
	// The groups go in last to first. A patch can insert a message ahead of
	// where the list already keeps that same one, and a group that follows the
	// kept one has to find it before the earlier one exists.
	for _, insertion := range slices.Backward(p.Insertions) {
		at := 0
		if insertion.After != nil {
			at = len(out)
			if i := slices.Index(out, insertion.After); i >= 0 {
				at = i + 1
			}
		}
		out = slices.Insert(out, at, insertion.Messages...)
	}
	return append(out, p.Appends...)
}

// keptMessage is a message a patch keeps: its index in the list as it is, and
// the index of the message that stands for it in the new one.
type keptMessage struct{ index, newIndex int }

// pairKeptMessages pairs the messages a patch from one list to another keeps,
// in order. The pairs are a longest common subsequence of the two lists: the
// most messages the lists hold in the same order.
func pairKeptMessages(messages, newMessages []*Message) []keptMessage {
	held := messageSet(messages)
	newHeld := messageSet(newMessages)
	paired := func(index, newIndex int) bool {
		m, n := messages[index], newMessages[newIndex]
		if m == n {
			return true
		}
		// A message that is in both lists stands only for itself: paired with an
		// equal message, it would stay where it is and also be inserted where the
		// new list has it.
		if _, ok := newHeld[m]; ok {
			return false
		}
		if _, ok := held[n]; ok {
			return false
		}
		return sameContent(m, n)
	}

	// The two lists of a patch mostly agree at both ends. Pairing those messages
	// directly leaves the table below only the part that changed.
	start := 0
	for start < len(messages) && start < len(newMessages) && paired(start, start) {
		start++
	}
	end, newEnd := len(messages), len(newMessages)
	for end > start && newEnd > start && paired(end-1, newEnd-1) {
		end--
		newEnd--
	}

	pairs := make([]keptMessage, 0, start+len(messages)-end)
	for i := range start {
		pairs = append(pairs, keptMessage{i, i})
	}
	pairs = append(pairs, longestCommonPairs(start, end-start, newEnd-start, paired)...)
	for offset := range len(messages) - end {
		pairs = append(pairs, keptMessage{end + offset, newEnd + offset})
	}
	return pairs
}

// longestCommonPairs pairs the most messages it can, in order, among the rows
// and columns that begin at start in either list.
func longestCommonPairs(start, rows, columns int, paired func(index, newIndex int) bool) []keptMessage {
	// lengths[i][j] is how many pairs the rest of each list can make, from row i
	// of the messages and column j of the new ones on.
	// The last row and the last column stand for the end of a list and stay zero.
	lengths := append(make([][]int, rows), nil)
	for i := range lengths {
		lengths[i] = append(make([]int, columns), 0)
	}
	for i := rows - 1; i >= 0; i-- {
		for j := columns - 1; j >= 0; j-- {
			if paired(start+i, start+j) {
				lengths[i][j] = lengths[i+1][j+1] + 1
			} else {
				lengths[i][j] = max(lengths[i+1][j], lengths[i][j+1])
			}
		}
	}
	var pairs []keptMessage
	for i, j := 0, 0; i < rows && j < columns; {
		switch {
		case paired(start+i, start+j):
			pairs = append(pairs, keptMessage{start + i, start + j})
			i++
			j++
		case lengths[i+1][j] >= lengths[i][j+1]:
			i++
		default:
			j++
		}
	}
	return pairs
}

// sameContent reports whether two messages are equal. A field that lists nothing
// is the same as one that is not set.
func sameContent(a, b *Message) bool {
	return reflect.DeepEqual(withoutEmptyLists(a), withoutEmptyLists(b))
}

// withoutEmptyLists returns a copy of a message whose empty lists are nil.
func withoutEmptyLists(m *Message) Message {
	out := *m
	if len(out.Content) == 0 {
		out.Content = nil
	}
	if len(out.ToolCalls) == 0 {
		out.ToolCalls = nil
	}
	if len(out.ToolResults) == 0 {
		out.ToolResults = nil
	}
	return out
}

func messageSet(messages []*Message) map[*Message]struct{} {
	set := make(map[*Message]struct{}, len(messages))
	for _, m := range messages {
		set[m] = struct{}{}
	}
	return set
}
