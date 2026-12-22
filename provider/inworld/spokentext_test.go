package inworld

// Which text Inworld TTS reports as spoken, against a local fake Inworld
// server. The first tests check the TTSTextFrames that come out: text is
// reported once when it was spoken, and not at all when it produced no audio.
// The rest run the service ahead of an output transport that plays audio in
// real time and the assistant aggregator, and check the assistant messages
// that reach the LLM context, including when the user interrupts.

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/workers"
)

const spokenSentence = "Your balance is forty two dollars."

// spokenSampleRate is the rate the fake servers' audio is meant to play at.
const spokenSampleRate = 24000

// replySteps is an LLM reply made of texts, ended unless end is false.
func replySteps(end bool, texts ...string) []step {
	out := []step{queue(frames.NewLLMFullResponseStartFrame())}
	for _, t := range texts {
		out = append(out, queue(frames.NewLLMTextFrame(t)))
	}
	if end {
		out = append(out, queue(frames.NewLLMFullResponseEndFrame()))
	}
	return out
}

func ttsTextFrames(fs []frames.Frame) []*frames.TTSTextFrame {
	var out []*frames.TTSTextFrame
	for _, f := range fs {
		if t, ok := f.(*frames.TTSTextFrame); ok {
			out = append(out, t)
		}
	}
	return out
}

// spokenWords is the words reported as spoken, in the order they are heard. An
// output transport delivers timed words by their timestamps, and the service can
// push them in another order: streaming tokens, words that came before their
// sentence was complete are replayed behind the words already queued.
func spokenWords(fs []frames.Frame) []string {
	words := ttsTextFrames(fs)
	slices.SortStableFunc(words, func(a, b *frames.TTSTextFrame) int {
		aPTS, _ := a.PTS()
		bPTS, _ := b.PTS()
		return cmp.Compare(aPTS, bPTS)
	})
	var texts []string
	for _, f := range words {
		texts = append(texts, f.Text)
	}
	return strings.Fields(strings.Join(texts, " "))
}

func hasAudio(fs []frames.Frame) bool {
	return slices.ContainsFunc(fs, func(f frames.Frame) bool {
		_, ok := f.(*frames.TTSAudioRawFrame)
		return ok
	})
}

// assertTextSource checks timed words come from the timestamps, a frame a
// word, and untimed text only from the base completing the context, as one
// frame for the sentence. Every frame belongs to the sentence it was
// synthesized for.
func assertTextSource(t *testing.T, reply string, down []frames.Frame) {
	t.Helper()
	texts := ttsTextFrames(down)
	for _, f := range texts {
		if f.SegmentID == 0 {
			t.Errorf("text frame %q belongs to no sentence", f.Text)
		}
	}
	if reply == "timestamps" {
		if len(texts) != len(strings.Fields(spokenSentence)) {
			t.Errorf("reported %d text frames, want one a timed word", len(texts))
		}
		return
	}
	if len(texts) != 1 || strings.TrimSpace(texts[0].Text) != spokenSentence {
		t.Errorf("reported %q, want the untimed sentence completed once", spokenWords(down))
	}
}

func runWS(t *testing.T, f *fakeInworld, cfg RealtimeTTSConfig, steps ...step) []frames.Frame {
	t.Helper()
	cfg.SampleRate = spokenSampleRate
	b, _ := testRealtimeTTS(newFakeInworld(t, f), cfg)
	down, _ := runTest(t, b, steps...)
	return down
}

func TestSpokenReplyIsReportedOnce(t *testing.T) {
	t.Parallel()
	for _, reply := range []string{"timestamps", "audio"} {
		for _, mode := range []tts.TextAggregationMode{tts.TextAggregationModeSentence, tts.TextAggregationModeToken} {
			t.Run(reply+"/"+string(mode), func(t *testing.T) {
				t.Parallel()
				steps := append(replySteps(true, "Your balance is ", "forty two dollars."), wait(500*time.Millisecond))
				down := runWS(t, &fakeInworld{reply: reply}, RealtimeTTSConfig{TextAggregationMode: mode}, steps...)

				if !hasAudio(down) {
					t.Fatal("no audio")
				}
				if got := spokenWords(down); !slices.Equal(got, strings.Fields(spokenSentence)) {
					t.Errorf("spoken %q, want %q", got, spokenSentence)
				}
				assertTextSource(t, reply, down)
			})
		}
	}
}

func TestReplyWithoutAudioReportsNoText(t *testing.T) {
	t.Parallel()
	for _, reply := range []string{"noaudio", "error"} {
		t.Run(reply, func(t *testing.T) {
			t.Parallel()
			steps := append(replySteps(true, spokenSentence), wait(500*time.Millisecond))
			down := runWS(t, &fakeInworld{reply: reply}, RealtimeTTSConfig{}, steps...)

			if hasAudio(down) {
				t.Error("audio came out")
			}
			if got := spokenWords(down); len(got) != 0 {
				t.Errorf("spoken %q, want nothing", got)
			}
			if !slices.ContainsFunc(down, func(f frames.Frame) bool { _, ok := f.(*frames.TTSStoppedFrame); return ok }) {
				t.Error("no stop frame")
			}
		})
	}
}

func TestInterruptedReplyWithoutTimestampsReportsNoText(t *testing.T) {
	t.Parallel()
	for _, reply := range []string{"noaudio", "audio"} {
		t.Run(reply, func(t *testing.T) {
			t.Parallel()
			// The text after the sentence releases it for synthesis.
			steps := append(replySteps(false, spokenSentence, " Anything"),
				wait(200*time.Millisecond), queue(frames.NewInterruptionFrame()))
			down := runWS(t, &fakeInworld{reply: reply}, RealtimeTTSConfig{}, steps...)

			if got := spokenWords(down); len(got) != 0 {
				t.Errorf("spoken %q, want nothing", got)
			}
		})
	}
}

// fakeInworldHTTP answers every request the way it is told to: with audio
// that has word timestamps, audio without them, or no audio at all.
func fakeInworldHTTP(t *testing.T, reply string, streaming bool, audioSeconds float64) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if reply != "timestamps" && reply != "audio" {
			if !streaming {
				_, _ = w.Write([]byte("{}"))
			}
			return
		}
		chunks := fakeAudioChunks(audioSeconds)
		var timestamps map[string]any
		if reply == "timestamps" {
			timestamps = fakeAlignment(spokenSentence, 0, audioSeconds)
		}
		if streaming {
			for i, c := range chunks {
				result := map[string]any{"audioContent": c}
				if i == 0 && timestamps != nil {
					result["timestampInfo"] = timestamps
				}
				line, _ := json.Marshal(map[string]any{"result": result})
				_, _ = w.Write(append(line, '\n'))
			}
			return
		}
		var audio []byte
		for _, c := range chunks {
			pcm, _ := base64.StdEncoding.DecodeString(c)
			audio = append(audio, pcm...)
		}
		body := map[string]any{"audioContent": base64.StdEncoding.EncodeToString(audio)}
		if timestamps != nil {
			body["timestampInfo"] = timestamps
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func httpTTS(url string, streaming bool) *tts.Base {
	return buildTTS(Config{APIKey: "test-key", URL: url, Streaming: &streaming, SampleRate: spokenSampleRate})
}

func TestHTTPSpokenReplyIsReportedOnce(t *testing.T) {
	t.Parallel()
	for _, streaming := range []bool{true, false} {
		for _, reply := range []string{"timestamps", "audio"} {
			name := reply + "/whole"
			if streaming {
				name = reply + "/streaming"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				b := httpTTS(fakeInworldHTTP(t, reply, streaming, 0), streaming)
				down, _ := runTest(t, b, append(replySteps(true, spokenSentence), wait(500*time.Millisecond))...)

				if !hasAudio(down) {
					t.Fatal("no audio")
				}
				if got := spokenWords(down); !slices.Equal(got, strings.Fields(spokenSentence)) {
					t.Errorf("spoken %q, want %q", got, spokenSentence)
				}
				assertTextSource(t, reply, down)
			})
		}
	}
}

func TestHTTPReplyWithoutAudioReportsNoText(t *testing.T) {
	t.Parallel()
	for _, streaming := range []bool{true, false} {
		t.Run(map[bool]string{true: "streaming", false: "whole"}[streaming], func(t *testing.T) {
			t.Parallel()
			b := httpTTS(fakeInworldHTTP(t, "noaudio", streaming, 0), streaming)
			down, _ := runTest(t, b, append(replySteps(true, spokenSentence), wait(500*time.Millisecond))...)

			if hasAudio(down) {
				t.Error("audio came out")
			}
			if got := spokenWords(down); len(got) != 0 {
				t.Errorf("spoken %q, want nothing", got)
			}
		})
	}
}

// What reaches the LLM context through a pipeline like a voice agent's: TTS,
// then an output transport that takes as long to write audio as it takes to
// play, then the assistant aggregator.

// playingOutput is an output transport that takes as long to write audio as it
// takes to play.
type playingOutput struct{ *transport.BaseOutput }

func newPlayingOutput() *playingOutput {
	p := transport.DefaultParams()
	p.AudioOutEnabled = true
	p.AudioOutSampleRate = spokenSampleRate
	o := &playingOutput{}
	o.BaseOutput = transport.NewBaseOutput("PlayingOutput", p, o)
	return o
}

func (*playingOutput) WriteAudio(ctx context.Context, f frames.OutputAudioFrame) (bool, error) {
	audio := f.AudioData()
	d := time.Duration(len(audio.Audio)) * time.Second / time.Duration(audio.SampleRate*2*max(audio.NumChannels, 1))
	if err := tasks.Sleep(ctx, d); err != nil {
		return false, err
	}
	return true, nil
}

// assistantMessages runs svc ahead of a playing output transport and the
// assistant aggregator through the steps, and returns the assistant messages
// the context holds.
func assistantMessages(t *testing.T, svc processor.Processor, steps ...step) []string {
	t.Helper()
	llmContext := frames.NewLLMContext("")
	pair := aggregators.New(llmContext)
	task := pipeline.NewWorker(pipeline.New(svc, newPlayingOutput(), pair.Assistant()), pipeline.WorkerConfig{})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	for _, s := range steps {
		if s.frame != nil {
			task.QueueFrame(s.frame)
		}
		if s.sleep > 0 {
			time.Sleep(s.sleep)
		}
	}
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	var out []string
	for _, m := range llmContext.Messages() {
		if m.Role == frames.RoleAssistant {
			out = append(out, m.Text)
		}
	}
	return out
}

// serviceAssistantMessages runs the WebSocket service ("ws"), or the HTTP one
// streaming ("http-streaming") or not ("http"), against a fake server replying
// as told.
func serviceAssistantMessages(t *testing.T, service, reply string, audioSeconds float64, delay time.Duration,
	steps ...step,
) []string {
	t.Helper()
	if service == "ws" {
		f := newFakeInworld(t, &fakeInworld{reply: reply, audioSeconds: audioSeconds, delay: delay})
		b, _ := testRealtimeTTS(f, RealtimeTTSConfig{SampleRate: spokenSampleRate})
		return assistantMessages(t, b, steps...)
	}
	streaming := service == "http-streaming"
	return assistantMessages(t, httpTTS(fakeInworldHTTP(t, reply, streaming, audioSeconds), streaming), steps...)
}

// interruptedAt is a reply the user interrupts after the given time, while it
// is still streaming.
func interruptedAt(d time.Duration) []step {
	// The text after the sentence releases it for synthesis.
	return append(replySteps(false, spokenSentence, " Anything"),
		wait(d), queue(frames.NewInterruptionFrame()), wait(time.Second))
}

//nolint:gochecknoglobals // test table
var spokenServices = []string{"ws", "http-streaming", "http"}

func TestContextHoldsAnUntimedReplyOnce(t *testing.T) {
	t.Parallel()
	for _, service := range spokenServices {
		t.Run(service, func(t *testing.T) {
			t.Parallel()
			messages := serviceAssistantMessages(t, service, "audio", 0.5, 0,
				append(replySteps(true, spokenSentence), wait(1500*time.Millisecond))...)

			if !slices.Equal(messages, []string{spokenSentence}) {
				t.Errorf("assistant messages %q, want the sentence once", messages)
			}
		})
	}
}

func TestContextHoldsNoReplyWithoutAudio(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ service, reply string }{{"ws", "noaudio"}, {"ws", "error"}, {"http", "noaudio"}} {
		t.Run(tc.service+"/"+tc.reply, func(t *testing.T) {
			t.Parallel()
			messages := serviceAssistantMessages(t, tc.service, tc.reply, 0, 0,
				append(replySteps(true, spokenSentence), wait(time.Second))...)

			if len(messages) != 0 {
				t.Errorf("assistant messages %q, want none", messages)
			}
		})
	}
}

func TestContextHoldsTheTimedWordsPlayedBeforeAnInterruption(t *testing.T) {
	t.Parallel()
	messages := serviceAssistantMessages(t, "ws", "timestamps", 2.0, 0, interruptedAt(time.Second)...)

	if len(messages) != 1 {
		t.Fatalf("assistant messages %q, want one", messages)
	}
	words := strings.Fields(messages[0])
	all := strings.Fields(spokenSentence)
	if len(words) == 0 || len(words) >= len(all) || !slices.Equal(words, all[:len(words)]) {
		t.Errorf("assistant message %q, want the words played before the interruption", messages[0])
	}
}

func TestContextHoldsNothingOfAnUntimedReplyInterruptedWhilePlaying(t *testing.T) {
	t.Parallel()
	for _, service := range spokenServices {
		t.Run(service, func(t *testing.T) {
			t.Parallel()
			messages := serviceAssistantMessages(t, service, "audio", 2.0, 0, interruptedAt(time.Second)...)

			if len(messages) != 0 {
				t.Errorf("assistant messages %q, want none", messages)
			}
		})
	}
}

func TestContextHoldsNothingOfAReplyInterruptedBeforeItsAudio(t *testing.T) {
	t.Parallel()
	messages := serviceAssistantMessages(t, "ws", "audio", 2.0, time.Second, interruptedAt(300*time.Millisecond)...)

	if len(messages) != 0 {
		t.Errorf("assistant messages %q, want none", messages)
	}
}
