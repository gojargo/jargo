package expressive_test

import (
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/gojargo/jargo/expressive"
)

func TestAReadingFormatsLabelsWithConfidencesAndValues(t *testing.T) {
	rate := 4.1
	signals := []expressive.PerceptionSignal{
		{Name: "tone", Labels: []expressive.PerceptionLabel{{"frustrated", 0.86}, {"neutral", 0.10}}},
		{Name: "speech_rate", Value: &rate},
	}

	want := "([tone frustrated=0.86, neutral=0.10],[speech_rate value=4.1])"
	if got := expressive.FormatPerception(signals); got != want {
		t.Errorf("FormatPerception = %q, want %q", got, want)
	}
}

func TestAMeasureIsWrittenInItsShortestForm(t *testing.T) {
	for value, want := range map[float64]string{
		4.0: "4", 0.123456789: "0.123457", 1234567: "1.23457e+06", 100000: "100000", 0.00001: "1e-05",
	} {
		got := expressive.FormatPerception([]expressive.PerceptionSignal{{Name: "m", Value: &value}})
		if got != "([m value="+want+"])" {
			t.Errorf("value %v is written %q, want %q", value, got, want)
		}
	}
}

func tone(labels ...expressive.PerceptionLabel) expressive.PerceptionSignal {
	return expressive.PerceptionSignal{Name: "tone", Labels: labels}
}

func valued(name string, v float64) expressive.PerceptionSignal {
	return expressive.PerceptionSignal{Name: name, Value: &v}
}

// Merging keeps every label at its highest confidence, likeliest first.
func TestMergingKeepsEveryLabelWithItsHighestConfidenceLikeliestFirst(t *testing.T) {
	earlier := []expressive.PerceptionSignal{tone(
		expressive.PerceptionLabel{Label: "neutral", Confidence: 0.80},
		expressive.PerceptionLabel{Label: "frustrated", Confidence: 0.11})}
	later := []expressive.PerceptionSignal{tone(
		expressive.PerceptionLabel{Label: "frustrated", Confidence: 0.36},
		expressive.PerceptionLabel{Label: "happy", Confidence: 0.30})}
	want := []expressive.PerceptionSignal{tone(
		expressive.PerceptionLabel{Label: "neutral", Confidence: 0.80},
		expressive.PerceptionLabel{Label: "frustrated", Confidence: 0.36},
		expressive.PerceptionLabel{Label: "happy", Confidence: 0.30})}
	if got := expressive.MergePerception(earlier, later); !reflect.DeepEqual(got, want) {
		t.Errorf("merged %+v, want %+v", got, want)
	}
}

// Merging keeps the higher value, whichever reading comes first.
func TestMergingKeepsTheHigherValueWhicheverComesFirst(t *testing.T) {
	unsure := []expressive.PerceptionSignal{valued("hesitation", 0.6)}
	sure := []expressive.PerceptionSignal{valued("hesitation", 0.2)}
	if got := expressive.MergePerception(sure, unsure); !reflect.DeepEqual(got, unsure) {
		t.Errorf("merged %+v, want %+v", got, unsure)
	}
	if got := expressive.MergePerception(unsure, sure); !reflect.DeepEqual(got, unsure) {
		t.Errorf("merged %+v, want %+v", got, unsure)
	}
}

// Merging keeps the signals only one reading has, in the order first read.
func TestMergingKeepsTheSignalsOnlyOneReadingHasInTheOrderFirstRead(t *testing.T) {
	earlier := []expressive.PerceptionSignal{
		tone(expressive.PerceptionLabel{Label: "frustrated", Confidence: 0.86}), valued("hesitation", 0.3),
	}
	later := []expressive.PerceptionSignal{
		valued("sarcasm", 0.9), tone(expressive.PerceptionLabel{Label: "neutral", Confidence: 0.81}),
	}
	var names []string
	for _, s := range expressive.MergePerception(earlier, later) {
		names = append(names, s.Name)
	}
	if want := []string{"tone", "hesitation", "sarcasm"}; !slices.Equal(names, want) {
		t.Errorf("signals %v, want %v", names, want)
	}
	if got := expressive.MergePerception(nil, later); !reflect.DeepEqual(got, later) {
		t.Errorf("merged into nothing %+v, want %+v", got, later)
	}
}

func TestMergedCapabilitiesKeepEverySignalTheseFirst(t *testing.T) {
	stt := expressive.PerceptionCapabilities{Signals: []expressive.PerceptionTerm{
		{Name: "speech_rate", Description: "Words per second."},
		{Name: "tone", Labels: []string{"calm", "frustrated"}},
	}}
	reader := expressive.PerceptionCapabilities{Signals: []expressive.PerceptionTerm{
		{Name: "tone", Description: "How the user sounded.", Labels: []string{"frustrated", "confused"}},
		{Name: "hesitation", Description: "The chance the user sounded unsure."},
	}}

	want := expressive.PerceptionCapabilities{Signals: []expressive.PerceptionTerm{
		{Name: "speech_rate", Description: "Words per second."},
		{Name: "tone", Description: "How the user sounded.", Labels: []string{"calm", "frustrated", "confused"}},
		{Name: "hesitation", Description: "The chance the user sounded unsure."},
	}}
	if got := stt.Merge(reader); !reflect.DeepEqual(got, want) {
		t.Errorf("merged %+v, want %+v", got, want)
	}
	if len(stt.Signals[1].Labels) != 2 {
		t.Errorf("merging changed the signals merged into: %+v", stt.Signals)
	}
}

func TestAnInfiniteOrUndefinedNumberIsWrittenInLowerCase(t *testing.T) {
	signals := []expressive.PerceptionSignal{
		valued("rate", math.Inf(1)),
		valued("pitch", math.NaN()),
		{Name: "tone", Labels: []expressive.PerceptionLabel{{"calm", math.Inf(-1)}}},
	}

	want := "([rate value=inf],[pitch value=nan],[tone calm=-inf])"
	if got := expressive.FormatPerception(signals); got != want {
		t.Errorf("FormatPerception = %q, want %q", got, want)
	}
}

func TestASignalWithNeitherLabelsNorAValueCannotBeFormatted(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("FormatPerception wrote a signal that carries no reading")
		}
	}()
	expressive.FormatPerception([]expressive.PerceptionSignal{{Name: "tone"}})
}

// A label the earlier reading has twice is merged once, with the confidence it
// was last read with.
func TestMergingKeepsALabelReadTwiceOnce(t *testing.T) {
	earlier := []expressive.PerceptionSignal{tone(
		expressive.PerceptionLabel{Label: "neutral", Confidence: 0.8},
		expressive.PerceptionLabel{Label: "happy", Confidence: 0.2},
		expressive.PerceptionLabel{Label: "neutral", Confidence: 0.3})}
	later := []expressive.PerceptionSignal{tone(expressive.PerceptionLabel{Label: "happy", Confidence: 0.1})}

	want := []expressive.PerceptionSignal{tone(
		expressive.PerceptionLabel{Label: "neutral", Confidence: 0.3},
		expressive.PerceptionLabel{Label: "happy", Confidence: 0.2})}
	if got := expressive.MergePerception(earlier, later); !reflect.DeepEqual(got, want) {
		t.Errorf("merged %+v, want %+v", got, want)
	}
}

// A signal the readings so far name twice is merged once, where it was first
// read, as it was last read.
func TestMergingKeepsASignalReadTwiceOnce(t *testing.T) {
	merged := []expressive.PerceptionSignal{
		valued("rate", 3),
		tone(expressive.PerceptionLabel{Label: "sad", Confidence: 0.5}),
		valued("rate", 1),
	}

	want := []expressive.PerceptionSignal{
		valued("rate", 2),
		tone(expressive.PerceptionLabel{Label: "sad", Confidence: 0.5}),
	}
	got := expressive.MergePerception(merged, []expressive.PerceptionSignal{valued("rate", 2)})
	if !reflect.DeepEqual(got, want) {
		t.Errorf("merged %+v, want %+v", got, want)
	}
}
