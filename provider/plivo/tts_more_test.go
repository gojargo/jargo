package plivo

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/service"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	"github.com/gojargo/jargo/service/wsservice"
	"github.com/gojargo/jargo/service/wsutil"
)

// logLines collects what is logged while a test runs.
type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) Enabled(context.Context, slog.Level) bool { return true }

func (l *logLines) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, r.Message)
	return nil
}

func (l *logLines) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logLines) WithGroup(string) slog.Handler      { return l }

func (l *logLines) contains(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.lines, func(line string) bool { return strings.Contains(line, s) })
}

func captureLogs(t *testing.T) *logLines {
	t.Helper()
	l := &logLines{}
	saved := slog.Default()
	slog.SetDefault(slog.New(l))
	t.Cleanup(func() { slog.SetDefault(saved) })
	return l
}

// errHandshakeRefused is a refused handshake's underlying error.
//
//nolint:gochecknoglobals // sentinel error
var errHandshakeRefused = errors.New("handshake refused")

// reconnected is set once the service has connected to the fake a second time.
func reconnected(p *fakePlivo, svc *tts.Base) *signal {
	s := newSignal()
	event.OnSignal(svc.Events(), service.EventConnected, func(context.Context) {
		if p.connectCount() > 1 {
			s.set()
		}
	})
	return s
}

func uninterruptibleSpeech(text string) *frames.TTSSpeakFrame {
	f := frames.NewTTSSpeakFrame(text)
	f.Base().SetInterruptible(false)
	return f
}

func TestAPIIDIsLogged(t *testing.T) {
	logged := captureLogs(t)
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{ClientRef: "call-42"})

	run(t, pipeline.Params{}, svc, []frames.Frame{frames.NewTTSSpeakFrame("Hello.")})

	if !logged.contains("Plivo API ID call-42-api-1") {
		logged.mu.Lock()
		t.Errorf("the API ID was not logged: %q", logged.lines)
		logged.mu.Unlock()
	}
}

// While two contexts are canceled in turn, audio that comes for the first is
// not played.
func TestInterruptionOfTwoContextsDropsLateAudio(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	// The speech has no answer yet when the interruption comes.
	p.setAnswerAfter("Please hold.", make(chan struct{}))
	send := llmResponse(false, "Hello there", frames.NewTTSSpeakFrame("Please hold."))
	send = append(send, interruption(svc, after(svc, false, is[*frames.TTSSpeakFrame]))...)

	res := run(t, pipeline.Params{}, svc, send, newGate(t))

	sent := p.sentMessages()
	if len(sent) < 4 {
		t.Fatalf("sent %v", sent)
	}
	hello, speech := sent[0], sent[1]
	// The turn's context is canceled first, and its audio comes with the
	// second cancel.
	if !jsonEqual(sent[len(sent)-2:], []map[string]any{
		{"type": "cancel", "context_id": hello["context_id"]},
		{"type": "cancel", "context_id": speech["context_id"]},
	}) {
		t.Errorf("sent %v", sent)
	}
	if n := len(ofType[*frames.TTSAudioRawFrame](res.down)); n != 0 {
		t.Errorf("%d audio frames played", n)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
}

// A canceled context's late error is skipped: the uninterruptible speech plays
// in full.
func TestLateErrorOfAnInterruptedContextIsSkipped(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	p.setBeforeDone(timestampsEvent("Important.", 0))
	firstChunkPlayed := after(svc, true, is[*frames.TTSAudioRawFrame])

	p.beforeSend = func(msg map[string]any) error {
		switch {
		case msg["type"] == "cancel":
			// The answer to the cancel comes later, with an error.
			p.end(field(msg, "context_id"))
		case msg["finish"] == true:
			// The rest of the speech comes once the next interruption is
			// handled: the signal is made now, so the interruption already
			// handled does not count.
			p.setAnswerAfter("Important.", after(svc, false, is[*frames.InterruptionFrame]).ch)
		}
		return nil
	}
	p.afterSend = func(msg map[string]any) {
		if msg["finish"] != true {
			return
		}
		p.end(field(msg, "context_id"), testAudio)
		select {
		case <-firstChunkPlayed.ch:
		case <-time.After(5 * time.Second):
			t.Error("the first chunk was never played")
		}
		first := field(p.sentMessages()[0], "context_id")
		p.end(first, map[string]any{
			"type": "error", "code": "backend_error", "status_code": 502, "message": "the engine failed",
		})
		p.join(context.Background())
	}
	send := llmResponse(false, "Hello")
	send = append(send, interruption(svc, after(svc, false, is[*frames.LLMTextFrame]))...)
	send = append(send,
		uninterruptibleSpeech("Important."),
		newWaitFrame(after(svc, false, is[*frames.TTSSpeakFrame]).ch, true),
	)

	res := run(t, pipeline.Params{}, svc, send, newGate(t))

	if got := audioOf(res.down); !bytes.Equal(got, append(slices.Clone(testAudio), testAudio...)) {
		t.Errorf("played %d bytes, want %d", len(got), 2*len(testAudio))
	}
	if got := texts(res.down); !slices.Equal(got, []string{"Important."}) {
		t.Errorf("texts = %q", got)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
}

// An error for a context behind uninterruptible speech: the speech plays in
// full.
func TestErrorOfAWaitingContextKeepsTheSpeechPlaying(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	p.setBeforeDone(timestampsEvent("Important.", 0))
	// The rest of the speech comes once the interruption is handled.
	p.setAnswerAfter("Important.", after(svc, false, is[*frames.InterruptionFrame]).ch)
	firstChunkPlayed := after(svc, true, is[*frames.TTSAudioRawFrame])
	p.afterSend = func(msg map[string]any) {
		if msg["finish"] == true && msg["context_id"] == p.sentMessages()[0]["context_id"] {
			p.end(field(msg, "context_id"), testAudio)
		}
	}
	refused := &TTSSettings{}
	refused.Voice = settings.Set(unknownVoice)
	send := []frames.Frame{
		uninterruptibleSpeech("Important."),
		newWaitFrame(firstChunkPlayed.ch, false),
		frames.NewTTSUpdateSettingsFrame(refused),
		frames.NewTTSSpeakFrame("Next."),
	}
	send = append(send, interruption(svc, after(svc, true, is[*frames.ErrorFrame]))...)

	res := run(t, pipeline.Params{}, svc, send, newGate(t))

	want := []string{"Plivo error voice_not_found: no voice has this ID (API ID plivo-api-1)"}
	if got := errorsAbout(res.up, ""); !slices.Equal(got, want) {
		t.Errorf("errors = %q, want %q", got, want)
	}
	if got := audioOf(res.down); len(got) != 2*len(testAudio) {
		t.Errorf("played %d bytes, want %d", len(got), 2*len(testAudio))
	}
	startStop := typeNames(res.down, func(f frames.Frame) bool {
		return is[*frames.TTSStartedFrame](f) || is[*frames.TTSStoppedFrame](f)
	})
	if !slices.Equal(startStop, []string{"*frames.TTSStartedFrame", "*frames.TTSStoppedFrame"}) {
		t.Errorf("start and stop = %v", startStop)
	}
	if got := texts(res.down); !slices.Equal(got, []string{"Important."}) {
		t.Errorf("texts = %q", got)
	}
}

// The old context plays first, with its words, even when the new one is
// answered first.
func TestVoiceChangeKeepsWordOrderAndTimes(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	newContextAnswered := newSignal()
	p.setAnswerAfter("Hello", newContextAnswered.ch)
	p.beforeSend = func(msg map[string]any) error {
		if text := field(msg, "text"); text != "" {
			p.setBeforeDone(timestampsEvent(text, 0))
		} else if sent := p.sentMessages(); len(sent) > 0 && msg["context_id"] != sent[0]["context_id"] {
			newContextAnswered.set()
		}
		return nil
	}
	svc, _ := newTestTTS(p, TTSConfig{})

	res := run(t, pipeline.Params{}, svc, llmResponse(true, "Hello", voiceUpdate("other-voice"), " there."))

	sent := p.sentMessages()
	if len(sent) < 3 {
		t.Fatalf("sent %v", sent)
	}
	old, renewed := sent[0]["context_id"], sent[2]["context_id"]
	var spoken []string
	var words []*frames.TTSTextFrame
	for _, f := range res.down {
		switch f := f.(type) {
		case *frames.TTSAudioRawFrame:
			spoken = append(spoken, "audio:"+label(f.ContextID, old, renewed))
		case *frames.TTSTextFrame:
			spoken = append(spoken, "text:"+label(f.ContextID, old, renewed))
			words = append(words, f)
		}
	}
	if want := []string{"audio:old", "text:old", "audio:new", "text:new"}; !slices.Equal(spoken, want) {
		t.Fatalf("spoken = %v, want %v", spoken, want)
	}
	if words[0].Text != "Hello" || words[1].Text != "there." {
		t.Errorf("words = %q, %q", words[0].Text, words[1].Text)
	}
	// "Hello" ends at 50 ms, and "there." starts 10 ms into the new context,
	// after its space.
	hello, _ := words[0].PTS()
	there, _ := words[1].PTS()
	if ms := (there - hello + 500_000) / 1_000_000; ms != 60 {
		t.Errorf("there. starts %d ms after Hello, want 60", ms)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
}

func label(id string, old, renewed any) string {
	switch id {
	case old:
		return "old"
	case renewed:
		return "new"
	}
	return id
}

func TestInterruptionDuringAVoiceChange(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	interrupted := after(svc, false, is[*frames.InterruptionFrame])
	p.beforeSend = func(msg map[string]any) error {
		if _, hasText := msg["text"]; msg["type"] == "text" && !hasText {
			_ = svc.QueueFrame(context.Background(), frames.NewInterruptionFrame(), processor.Downstream)
			select {
			case <-interrupted.ch:
			case <-time.After(5 * time.Second):
				t.Error("the interruption was never handled")
			}
		}
		return nil
	}
	send := llmResponse(false, "Hello", voiceUpdate("other-voice"))
	send = append(send, newWaitFrame(interrupted.ch, false), frames.NewTextFrame("Outside."))

	res := run(t, pipeline.Params{}, svc, send, newGate(t))

	sent := p.sentMessages()
	outside := sent[len(sent)-1]
	if outside["text"] != "Outside." || outside["finish"] != true || outside["voice_id"] != "other-voice" {
		t.Errorf("outside = %v", outside)
	}
	if got := playedContexts(res.down); !slices.Equal(got, []string{field(outside, "context_id")}) {
		t.Errorf("played %v", got)
	}
	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
}

func TestErrorEventIsReported(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		refused func(*TTSSettings)
		frames  []frames.Frame
		error   string
	}{
		{
			"voice, a text outside a turn",
			func(s *TTSSettings) { s.Voice = settings.Set(unknownVoice) },
			[]frames.Frame{frames.NewTextFrame("Hello")},
			"voice_not_found: no voice has this ID",
		},
		// The API refuses the text that opens the turn's context and gives the
		// rest no answer. The turn keeps its audio context until the idle
		// timeout, so it is one context with no audio.
		{
			"language, a turn",
			func(s *TTSSettings) { s.Language = settings.Set(string(language.English)) },
			llmResponse(true, "Hello", " there", " again."),
			"invalid_request: language: not a Plivo code",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newFakePlivo(t)
			svc, _ := newTestTTS(p, TTSConfig{})
			bad := &TTSSettings{}
			tc.refused(bad)
			good := &TTSSettings{}
			good.Voice = settings.Set("test-voice")
			good.Language = settings.Set(string(language.EnglishIN))
			send := append([]frames.Frame{frames.NewTTSUpdateSettingsFrame(bad)}, tc.frames...)
			send = append(send, frames.NewTTSUpdateSettingsFrame(good))
			send = append(send, llmResponse(true, "Next.")...)

			res := run(t, pipeline.Params{}, svc, send)

			want := []string{"Plivo error " + tc.error + " (API ID plivo-api-1)"}
			if got := errorsAbout(res.up, "Plivo error"); !slices.Equal(got, want) {
				t.Errorf("errors = %q, want %q", got, want)
			}
			if n := len(errorsAbout(res.up, "completed with no audio")); n != 1 {
				t.Errorf("%d no-audio errors, want one", n)
			}
			if got := audioOf(res.down); !bytes.Equal(got, testAudio) {
				t.Errorf("played %d bytes", len(got))
			}
			startStop := typeNames(res.down, func(f frames.Frame) bool {
				return is[*frames.TTSStartedFrame](f) || is[*frames.TTSStoppedFrame](f)
			})
			want2 := []string{
				"*frames.TTSStartedFrame", "*frames.TTSStoppedFrame",
				"*frames.TTSStartedFrame", "*frames.TTSStoppedFrame",
			}
			if !slices.Equal(startStop, want2) {
				t.Errorf("start and stop = %v", startStop)
			}
		})
	}
}

func TestUnsentTextIsReported(t *testing.T) {
	t.Parallel()
	for _, lostUnder := range []string{"text", "flush"} {
		t.Run(lostUnder, func(t *testing.T) {
			p := newFakePlivo(t)
			p.dropAt = func(msg map[string]any) bool { return msg["type"] == lostUnder }
			// In sentence mode the sentence is sent while the response's end is
			// handled.
			svc, _ := newTestTTS(p, TTSConfig{TextAggregationMode: tts.TextAggregationModeSentence})

			start := time.Now()
			res := run(t, pipeline.Params{}, svc, llmResponse(true, "Hello."))

			want := []string{"Plivo connection unavailable: message not sent"}
			if got := errorsAbout(res.up, "Plivo"); !slices.Equal(got, want) {
				t.Errorf("errors = %q, want %q", got, want)
			}
			ttsFrames := typeNames(res.down, func(f frames.Frame) bool {
				return is[*frames.TTSStartedFrame](f) || is[*frames.TTSAudioRawFrame](f) ||
					is[*frames.TTSTextFrame](f) || is[*frames.TTSStoppedFrame](f) || is[*frames.LLMFullResponseEndFrame](f)
			})
			want2 := []string{"*frames.TTSStartedFrame", "*frames.TTSStoppedFrame", "*frames.LLMFullResponseEndFrame"}
			if !slices.Equal(ttsFrames, want2) {
				t.Errorf("frames = %v, want %v", ttsFrames, want2)
			}
			// The turn does not wait for the idle timeout of its audio context.
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Errorf("the turn took %v", elapsed)
			}
		})
	}
}

func TestTurnContinuesOnANewConnection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		lost     string
		reported []string
	}{
		// The send of " there." fails after the connection is replaced: it is
		// still reported.
		{"under a text", "beforeSend", []string{"Plivo connection unavailable: message not sent"}},
		// Lost after " there." was sent: no message failed, so none is reported.
		{"between texts", "afterSend", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newFakePlivo(t)
			svc, _ := newTestTTS(p, TTSConfig{})
			renewed := reconnected(p, svc)
			if tc.lost == "beforeSend" {
				p.beforeSend = func(msg map[string]any) error {
					if msg["text"] == " there." {
						p.drop()
						select {
						case <-renewed.ch:
						case <-time.After(5 * time.Second):
							t.Error("never reconnected")
						}
						return errFakeClosed
					}
					return nil
				}
			} else {
				p.afterSend = func(msg map[string]any) {
					if msg["text"] == " there." {
						p.drop()
					}
				}
			}

			res := run(t, pipeline.Params{}, svc,
				llmResponse(true, "Hello", " there.", newWaitFrame(renewed.ch, false), " More."), newGate(t))

			sent := p.sentMessages()
			hello, more, finished := sent[0], sent[len(sent)-2], sent[len(sent)-1]
			if n := p.connectCount(); n != 2 {
				t.Errorf("%d connects", n)
			}
			if more["text"] != " More." || more["voice_id"] != "test-voice" || more["context_id"] == hello["context_id"] {
				t.Errorf("more = %v", more)
			}
			if !jsonEqual(finished, finishMessage(more)) {
				t.Errorf("finished = %v", finished)
			}
			if got := playedContexts(res.down); !slices.Equal(got, []string{field(more, "context_id")}) {
				t.Errorf("played %v", got)
			}
			if got := errorsAbout(res.up, "Plivo"); !slices.Equal(got, tc.reported) {
				t.Errorf("errors = %q, want %q", got, tc.reported)
			}
		})
	}
}

// The turn's context ID is kept across a TTSSpeakFrame inside the turn, also
// when the connection is replaced meanwhile.
func TestNewConnectionOpensTheTurnContextAgain(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	renewed := reconnected(p, svc)
	p.afterSend = func(msg map[string]any) {
		if msg["text"] == "Please hold." {
			p.drop()
			select {
			case <-renewed.ch:
			case <-time.After(5 * time.Second):
				t.Error("never reconnected")
			}
		}
	}

	res := run(t, pipeline.Params{}, svc, llmResponse(true, "Hello", frames.NewTTSSpeakFrame("Please hold."), " there."))

	sent := p.sentMessages()
	if len(sent) != 4 {
		t.Fatalf("sent %v", sent)
	}
	hello, there, finished := sent[0], sent[2], sent[3]
	if n := p.connectCount(); n != 2 {
		t.Errorf("%d connects", n)
	}
	if there["context_id"] != hello["context_id"] || there["text"] != " there." || there["voice_id"] != "test-voice" {
		t.Errorf("there = %v", there)
	}
	if !jsonEqual(finished, finishMessage(there)) {
		t.Errorf("finished = %v", finished)
	}
	if got := audioOf(res.down); !bytes.Equal(got, testAudio) {
		t.Errorf("played %d bytes, want %d", len(got), len(testAudio))
	}
}

// With reconnection off, the receive loop ends when the connection closes,
// and the next text connects again.
func TestTextConnectsAfterTheLoopEnds(t *testing.T) {
	t.Parallel()
	for _, refused := range []bool{false, true} {
		name := "open context"
		if refused {
			name = "refused context"
		}
		t.Run(name, func(t *testing.T) {
			p := newFakePlivo(t)
			off := false
			svc, s := newTestTTS(p, TTSConfig{Websocket: wsservice.Options{ReconnectOnError: &off}})
			// On the new connection, the turn's context is answered after the turn
			// has ended.
			p.setAnswerAfter(" there.", after(svc, false, is[*frames.LLMFullResponseEndFrame]).ch)
			var loopEnded []bool
			p.afterSend = func(msg map[string]any) {
				if msg["text"] != "Hello" {
					return
				}
				if refused {
					p.end(field(msg, "context_id"), map[string]any{
						"type": "error", "code": "backend_error", "status_code": 502, "message": "the engine failed",
					})
				}
				p.drop()
				deadline := time.Now().Add(5 * time.Second)
				for s.ws.ReceiveTaskRunning() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				loopEnded = append(loopEnded, !s.ws.ReceiveTaskRunning())
			}

			res := run(t, pipeline.Params{}, svc, llmResponse(true, "Hello", " there."))

			if !slices.Equal(loopEnded, []bool{true}) {
				t.Errorf("loop ended = %v", loopEnded)
			}
			sent := p.sentMessages()
			if len(sent) != 3 {
				t.Fatalf("sent %v", sent)
			}
			hello, there, finished := sent[0], sent[1], sent[2]
			if n := p.connectCount(); n != 2 {
				t.Errorf("%d connects", n)
			}
			if there["context_id"] != hello["context_id"] || there["text"] != " there." || there["voice_id"] != "test-voice" {
				t.Errorf("there = %v", there)
			}
			if !jsonEqual(finished, finishMessage(there)) {
				t.Errorf("finished = %v", finished)
			}
			if got := audioOf(res.down); !bytes.Equal(got, testAudio) {
				t.Errorf("played %d bytes", len(got))
			}
			if n := len(errorsAbout(res.up, "connection closed by server")); n != 1 {
				t.Errorf("%d closed-connection errors, want one: %v", n, errorsAbout(res.up, ""))
			}
			wantBackend := 0
			if refused {
				wantBackend = 1
			}
			if n := len(errorsAbout(res.up, "Plivo error backend_error")); n != wantBackend {
				t.Errorf("%d backend errors, want %d", n, wantBackend)
			}
		})
	}
}

func TestInterruptionOnALostConnection(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	p.dropAt = func(msg map[string]any) bool { return msg["type"] == "cancel" }
	svc, _ := newTestTTS(p, TTSConfig{})
	renewed := reconnected(p, svc)
	send := llmResponse(false, "Hello")
	send = append(send, interruption(svc, after(svc, false, is[*frames.LLMTextFrame]))...)
	send = append(send, newWaitFrame(renewed.ch, false))
	send = append(send, llmResponse(true, "Next.")...)

	res := run(t, pipeline.Params{}, svc, send, newGate(t))

	if errs := errorsAbout(res.up, ""); len(errs) != 0 {
		t.Errorf("errors = %v", errs)
	}
	if got := audioOf(res.down); !bytes.Equal(got, testAudio) {
		t.Errorf("played %d bytes", len(got))
	}
	if n := p.connectCount(); n != 2 {
		t.Errorf("%d connects", n)
	}
}

// A text connects again only once a failed handshake's wait is over, and never
// after a 401.
func TestRefusedHandshakeReportsItsReason(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		refusal  error
		connects int
		reason   string
	}{
		{"401", &wsutil.HandshakeError{
			StatusCode: 401, Header: http.Header{}, Body: []byte(`{"code": "unauthorized"}`),
			Err: errHandshakeRefused,
		}, 1, `{"code": "unauthorized"}`},
		{"429 with Retry-After", &wsutil.HandshakeError{
			StatusCode: 429, Header: http.Header{"Retry-After": {"60"}}, Body: []byte(`{"code": "concurrency_limit"}`),
			Err: errHandshakeRefused,
		}, 1, `{"code": "concurrency_limit"}`},
		// The first text retries at once; the texts after it fall within the
		// backoff, so they go unsent without a handshake.
		{"EOF", io.EOF, 2, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newFakePlivo(t)
			p.refusals = []error{tc.refusal}
			svc, _ := newTestTTS(p, TTSConfig{})
			var mu sync.Mutex
			var events []string
			event.On(svc.Events(), service.EventConnectionError, func(_ context.Context, msg string) {
				mu.Lock()
				events = append(events, msg)
				mu.Unlock()
			})

			res := run(t, pipeline.Params{}, svc, llmResponse(true, "0", "1", "2"))

			if n := p.connectCount(); n != tc.connects {
				t.Errorf("%d connects, want %d", n, tc.connects)
			}
			refusals := errorsAbout(res.up, "Error connecting to Plivo")
			if len(refusals) != tc.connects || !allContain(refusals, tc.reason) {
				t.Errorf("refusals = %q", refusals)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(events) != tc.connects || !allContain(events, tc.reason) {
				t.Errorf("events = %q", events)
			}
			if got := errorsAbout(res.up, "processing frame"); len(got) != 0 {
				t.Errorf("errors = %q", got)
			}
		})
	}
}

func allContain(ss []string, sub string) bool {
	for _, s := range ss {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}

// The service says when it has connected and when it has disconnected.
func TestConnectionEventsFire(t *testing.T) {
	t.Parallel()
	p := newFakePlivo(t)
	svc, _ := newTestTTS(p, TTSConfig{})
	var (
		mu  sync.Mutex
		got []string
	)
	record := func(name string) func(context.Context) {
		return func(context.Context) {
			mu.Lock()
			got = append(got, name)
			mu.Unlock()
		}
	}
	event.OnSignal(svc.Events(), service.EventConnected, record("connected"))
	event.OnSignal(svc.Events(), service.EventDisconnected, record("disconnected"))

	run(t, pipeline.Params{}, svc, []frames.Frame{frames.NewTTSSpeakFrame("Hello.")})

	mu.Lock()
	defer mu.Unlock()
	if len(got) < 2 || got[0] != "connected" || got[len(got)-1] != "disconnected" {
		t.Errorf("events = %v, want connected first and disconnected last", got)
	}
}
