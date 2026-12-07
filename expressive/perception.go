package expressive

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Perception is how the user said what they said (alpha). A perception
// producer, such as an STT service or a processor after it, reads each user
// turn and sets what it perceives as the transcription's Perception: signals,
// such as a tone with the likeliest labels and how sure it is of each, or a
// measure such as speech rate. It declares the signals it reports with
// [PerceptionCapabilities], and broadcasts them at start in a
// frames.PerceptionMetadataFrame, so the LLM can be told how to read them.

// PerceptionLabel is one label of a signal read as labels, with how sure the
// reading is, from 0 to 1.
type PerceptionLabel struct {
	// Label is the label, such as "frustrated".
	Label string
	// Confidence is how sure the reading is, from 0 to 1.
	Confidence float64
}

// PerceptionSignal is one reading of how the user spoke. A signal is read
// either as labels or as a value.
type PerceptionSignal struct {
	// Name is what is read, such as "tone" or "speech_rate".
	Name string
	// Labels is the likeliest labels, likeliest first, each with how sure the
	// reading is, such as frustrated at 0.86 and neutral at 0.10. Empty for a
	// signal read as a value.
	Labels []PerceptionLabel
	// Value is the measure, for a signal read as a value, such as words per
	// second. Nil for a signal read as labels.
	Value *float64
}

// PerceptionTerm is one signal a perception producer reports.
type PerceptionTerm struct {
	// Name is the signal's name, as in PerceptionSignal.Name.
	Name string
	// Description is a short line on how to read it, such as its unit or
	// range, or empty.
	Description string
	// Labels is the labels it can report, for a signal read as labels, or
	// empty for a signal read as a value.
	Labels []string
}

// PerceptionCapabilities is the signals a perception producer reports.
type PerceptionCapabilities struct {
	// Signals is each signal the producer can report.
	Signals []PerceptionTerm
}

// Merge merges another producer's signals into these, and returns the signals
// of both, these first. A signal both report keeps every label either can
// report and the first description that is not empty.
func (c PerceptionCapabilities) Merge(other PerceptionCapabilities) PerceptionCapabilities {
	terms := make([]PerceptionTerm, 0, len(c.Signals)+len(other.Signals))
	index := make(map[string]int, cap(terms))
	put := func(term PerceptionTerm) {
		if i, ok := index[term.Name]; ok {
			terms[i] = term
			return
		}
		index[term.Name] = len(terms)
		terms = append(terms, term)
	}
	for _, term := range c.Signals {
		put(term)
	}
	for _, term := range other.Signals {
		i, ok := index[term.Name]
		if !ok {
			put(term)
			continue
		}
		earlier := terms[i]
		labels := slices.Clone(earlier.Labels)
		for _, label := range term.Labels {
			if !slices.Contains(earlier.Labels, label) {
				labels = append(labels, label)
			}
		}
		description := earlier.Description
		if description == "" {
			description = term.Description
		}
		terms[i] = PerceptionTerm{Name: term.Name, Description: description, Labels: labels}
	}
	return PerceptionCapabilities{Signals: terms}
}

// FormatPerception formats a reading as written at the head of the user's
// message to the LLM.
//
// Each signal is a category in brackets: its labels with their confidences, so
// the LLM can tell a clear reading from a guess, or its measure as a value, as
// in ([tone frustrated=0.86, neutral=0.10],[speech_rate value=4.1]).
//
// It panics on a signal with neither labels nor a value, which no producer
// reads.
func FormatPerception(signals []PerceptionSignal) string {
	categories := make([]string, 0, len(signals))
	for _, signal := range signals {
		var pairs string
		if len(signal.Labels) > 0 {
			labels := make([]string, 0, len(signal.Labels))
			for _, l := range signal.Labels {
				labels = append(labels, l.Label+"="+formatNumber(l.Confidence, 'f', 2))
			}
			pairs = strings.Join(labels, ", ")
		} else {
			if signal.Value == nil {
				//nolint:forbidigo // a mistake in the program: no producer reads such a signal
				panic(fmt.Sprintf("perception signal %q has neither labels nor a value", signal.Name))
			}
			// The shortest of six significant digits, as %g writes a measure.
			pairs = "value=" + formatNumber(*signal.Value, 'g', 6)
		}
		categories = append(categories, "["+signal.Name+" "+pairs+"]")
	}
	return "(" + strings.Join(categories, ",") + ")"
}

// formatNumber writes a number, an infinity as inf and not a number as nan.
func formatNumber(v float64, format byte, prec int) string {
	switch {
	case math.IsNaN(v):
		return "nan"
	case math.IsInf(v, 1):
		return "inf"
	case math.IsInf(v, -1):
		return "-inf"
	}
	return strconv.FormatFloat(v, format, prec, 64)
}

// MergePerception merges a reading into the readings of the same turn so far,
// keeping the higher of each, and returns the merged reading. merged is nil
// before the first.
//
// A signal read as a value keeps its highest value. A signal read as labels
// keeps every label either reading has, each with its highest confidence,
// likeliest first. A signal only one of them has is kept as it is, and the
// signals stay in the order they were first read.
//
// A signal named twice in merged is kept once, where it was first read, as it
// was last read.
func MergePerception(merged, reading []PerceptionSignal) []PerceptionSignal {
	out := make([]PerceptionSignal, 0, len(merged)+len(reading))
	index := make(map[string]int, cap(out))
	for _, s := range merged {
		if i, ok := index[s.Name]; ok {
			out[i] = s
			continue
		}
		index[s.Name] = len(out)
		out = append(out, s)
	}
	for _, signal := range reading {
		i, ok := index[signal.Name]
		if !ok {
			index[signal.Name] = len(out)
			out = append(out, signal)
			continue
		}
		out[i] = mergedSignal(out[i], signal)
	}
	return out
}

// mergedSignal is one signal read twice in a turn, keeping the higher of each.
func mergedSignal(earlier, signal PerceptionSignal) PerceptionSignal {
	if len(earlier.Labels) > 0 || len(signal.Labels) > 0 {
		// A label the earlier reading has twice is kept once, where it was
		// first read, with the confidence it was last read with.
		labels := make([]PerceptionLabel, 0, len(earlier.Labels)+len(signal.Labels))
		at := make(map[string]int, cap(labels))
		for _, l := range earlier.Labels {
			if i, ok := at[l.Label]; ok {
				labels[i].Confidence = l.Confidence
				continue
			}
			at[l.Label] = len(labels)
			labels = append(labels, l)
		}
		for _, l := range signal.Labels {
			if i, ok := at[l.Label]; ok {
				labels[i].Confidence = max(labels[i].Confidence, l.Confidence)
				continue
			}
			at[l.Label] = len(labels)
			labels = append(labels, l)
		}
		// Stable, so labels as likely as each other stay in the order read.
		slices.SortStableFunc(labels, func(a, b PerceptionLabel) int { return cmp.Compare(b.Confidence, a.Confidence) })
		return PerceptionSignal{Name: signal.Name, Labels: labels}
	}
	var value *float64
	for _, v := range []*float64{earlier.Value, signal.Value} {
		if v != nil && (value == nil || *v > *value) {
			value = new(*v)
		}
	}
	return PerceptionSignal{Name: signal.Name, Value: value}
}
