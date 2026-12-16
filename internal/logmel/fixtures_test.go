package logmel

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"testing/synctest"
)

// The four fixtures the features are checked over. Each covers a different
// part of the extraction: silence hits the mel floor everywhere, noise fills
// every band, a sweep moves energy across the bands frame by frame, and a
// partial clip (half a second of noise at the end of 8 seconds of silence)
// leaves most frames on the constant-frame shortcut.

// fixtureSeed seeds the noise of the noise and partial fixtures.
const fixtureSeed = 0xC0FFEE

// gaussianNoise returns n samples of zero-mean Gaussian noise with the given
// standard deviation, from a splitmix64 stream through the Box-Muller
// transform. It is deterministic, so the reference values were computed over
// exactly these samples.
func gaussianNoise(seed uint64, n int, scale float64) []float32 {
	state := seed
	next := func() float64 {
		state += 0x9E3779B97F4A7C15
		z := state
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		z ^= z >> 31
		return float64(z>>11) * (1.0 / (1 << 53))
	}
	out := make([]float32, n)
	for i := 0; i < n; i += 2 {
		u1 := 1 - next()
		u2 := next()
		r := math.Sqrt(-2 * math.Log(u1))
		theta := 2 * math.Pi * u2
		out[i] = float32(r * math.Cos(theta) * scale)
		if i+1 < n {
			out[i+1] = float32(r * math.Sin(theta) * scale)
		}
	}
	return out
}

func silenceFixture() []float32 { return make([]float32, Samples) }

func noiseFixture() []float32 { return gaussianNoise(fixtureSeed, Samples, 0.1) }

// sweepFixture is a linear chirp from 200 Hz to 4 kHz over the 8 seconds at
// half amplitude. The phase is computed at float32, the width the samples are
// carried at, and each conversion rounds it there.
func sweepFixture() []float32 {
	out := make([]float32, Samples)
	step := 8.0 / float64(Samples)
	for i := range out {
		t := float32(float64(i) * step)
		f := float32(200 + float32(float32(3800*t)/8))
		phase := float32(float32(float32(2*math.Pi)*f) * t)
		out[i] = float32(0.5 * float32(math.Sin(float64(phase))))
	}
	return out
}

func partialFixture() []float32 {
	out := make([]float32, 120_000, Samples)
	return append(out, gaussianNoise(fixtureSeed, 8_000, 0.1)...)
}

// featureReference is what the reference extractor computed for one fixture:
// a grid of points of the [80, 800] matrix, the mean of every mel band, and
// statistics over the whole matrix.
type featureReference struct {
	Fixture   string      `json:"fixture"`
	Normalize bool        `json:"normalize"`
	Points    [][]float64 `json:"points"`
	MelMeans  []float64   `json:"mel_means"`
	Mean      float64     `json:"mean"`
	Std       float64     `json:"std"`
	Min       float64     `json:"min"`
	Max       float64     `json:"max"`
}

type featureReferences struct {
	Mels   []int              `json:"mels"`
	Frames []int              `json:"frames"`
	Cases  []featureReference `json:"cases"`
}

// closeTo reports whether got is within an absolute and a relative tolerance
// of tol each of want.
func closeTo(got, want, tol float64) bool {
	return math.Abs(got-want) <= tol+tol*math.Abs(want)
}

// TestFeaturesMatchTheReferenceExtractor checks the features over the four
// fixtures, with and without the waveform normalization, against the values the
// reference Whisper extractor computes for them, to 1e-5.
func TestFeaturesMatchTheReferenceExtractor(t *testing.T) {
	checkFeatures(t, "testdata/features.json", 1e-5)
}

// TestFeaturesMatchThePublicWhisperExtractor checks the same fixtures against
// what the public Whisper feature extractor returns when called on the raw
// audio (padded to 8 seconds, truncated, normalized or not), to 1e-4.
func TestFeaturesMatchThePublicWhisperExtractor(t *testing.T) {
	checkFeatures(t, "testdata/features_public.json", 1e-4)
}

// checkFeatures compares the features of every fixture to the reference values
// stored in path, within tol.
func checkFeatures(t *testing.T, path string, tol float64) {
	t.Helper()
	raw, err := os.ReadFile(path) //nolint:gosec // a test fixture
	if err != nil {
		t.Fatal(err)
	}
	var refs featureReferences
	if err := json.Unmarshal(raw, &refs); err != nil {
		t.Fatal(err)
	}
	fixtures := map[string]func() []float32{
		"silence": silenceFixture,
		"noise":   noiseFixture,
		"sweep":   sweepFixture,
		"partial": partialFixture,
	}

	for _, ref := range refs.Cases {
		name := ref.Fixture
		if !ref.Normalize {
			name += "/unnormalized"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := features(fixtures[ref.Fixture](), ref.Normalize)
				if len(got) != Mels*Frames {
					t.Fatalf("len(features) = %d, want %d", len(got), Mels*Frames)
				}

				for i, mel := range refs.Mels {
					for j, frame := range refs.Frames {
						v := float64(at(got, mel, frame))
						if want := ref.Points[i][j]; !closeTo(v, want, tol) {
							t.Errorf("feature[%d,%d] = %v, want %v", mel, frame, v, want)
						}
					}
				}

				var sum, sumSq float64
				mn, mx := math.Inf(1), math.Inf(-1)
				for mel := range Mels {
					var melSum float64
					for frame := range Frames {
						v := float64(at(got, mel, frame))
						melSum += v
						sum += v
						sumSq += v * v
						mn, mx = math.Min(mn, v), math.Max(mx, v)
					}
					if m := melSum / Frames; !closeTo(m, ref.MelMeans[mel], tol) {
						t.Errorf("mean of mel band %d = %v, want %v", mel, m, ref.MelMeans[mel])
					}
				}
				n := float64(len(got))
				mean := sum / n
				std := math.Sqrt(sumSq/n - mean*mean)
				for _, s := range []struct {
					name      string
					got, want float64
				}{
					{"mean", mean, ref.Mean},
					{"std", std, ref.Std},
					{"min", mn, ref.Min},
					{"max", mx, ref.Max},
				} {
					if !closeTo(s.got, s.want, tol) {
						t.Errorf("%s = %v, want %v", s.name, s.got, s.want)
					}
				}
			})
		})
	}
}
