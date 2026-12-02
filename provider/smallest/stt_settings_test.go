package smallest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/providertest"
	"github.com/gojargo/jargo/language"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/stt"
	"github.com/gojargo/jargo/workers"
)

// TestSTTPulse2IsEnglishOnly checks pulse-2 takes English in any regional
// variant, defaulting to it, and refuses any other language, which Pulse takes.
func TestSTTPulse2IsEnglishOnly(t *testing.T) {
	providertest.Configs(t, []providertest.ConfigCase{
		{Name: "pulse-2 without a language", Cfg: STTConfig{APIKey: "k", Model: "pulse-2"}, Valid: true},
		{Name: "pulse-2 in en-US", Cfg: STTConfig{APIKey: "k", Model: "pulse-2", Language: "en-US"}, Valid: true},
		{Name: "pulse-2 in Hindi", Cfg: STTConfig{APIKey: "k", Model: "pulse-2", Language: "hi"}, Valid: false},
		{Name: "pulse in Hindi", Cfg: STTConfig{APIKey: "k", Language: "hi"}, Valid: true},
	})
	if got := newConnector(STTConfig{Model: "pulse-2"}).live.Language.Or(""); got != "en" {
		t.Errorf("language = %q, want English by default", got)
	}
	if got := newConnector(STTConfig{Model: "pulse-2", Language: "en-US"}).live.Language.Or(""); got != "en" {
		t.Errorf("language = %q, want the base code", got)
	}
	if got := newConnector(STTConfig{Language: "hi"}).live.Language.Or(""); got != "hi" {
		t.Errorf("language = %q, want hi", got)
	}
}

// TestSTTSwitchingToPulse2 checks an update that would leave pulse-2 on another
// language than English is refused, and one in English is not.
func TestSTTSwitchingToPulse2(t *testing.T) {
	c := newConnector(STTConfig{Language: "hi"})
	err := c.PrepareSettings(&STTSettings{Model: settings.Set("pulse-2")})
	if !errors.Is(err, errPulse2English) {
		t.Errorf("err = %v, want pulse-2 refused in Hindi", err)
	}
	both := &STTSettings{}
	both.Model = settings.Set("pulse-2")
	both.Language = settings.Set("en-US")
	if err := c.PrepareSettings(both); err != nil {
		t.Errorf("err = %v, want pulse-2 in English accepted", err)
	}
}

// TestSTTDefaults checks emotion and gender detection are on and the
// end-of-utterance timeout is left to the server, unless set.
func TestSTTDefaults(t *testing.T) {
	q := newConnector(STTConfig{APIKey: "k"}).query(16000)
	for k, want := range map[string]string{
		"emotion_detection": "true", "gender_detection": "true", "itn_normalize": "false",
		"no_format_delay": "false", "language": "en",
	} {
		if got := q.Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	if q.Has("eou_timeout_ms") {
		t.Errorf("eou_timeout_ms = %q sent though unset", q.Get("eou_timeout_ms"))
	}
	ms, off := 1500, false
	q = newConnector(STTConfig{
		APIKey: "k", EOUTimeoutMs: &ms, EmotionDetection: &off, GenderDetection: &off,
		ITNNormalize: true, NoFormatDelay: true,
	}).query(16000)
	for k, want := range map[string]string{
		"eou_timeout_ms": "1500", "emotion_detection": "false", "gender_detection": "false",
		"itn_normalize": "true", "no_format_delay": "true",
	} {
		if got := q.Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}

// TestSTTDiarizeAsksForWordTimestamps checks diarization asks for the word
// timestamps the speakers are reported on, and the speaker format is never
// sent.
func TestSTTDiarizeAsksForWordTimestamps(t *testing.T) {
	q := newConnector(STTConfig{APIKey: "k", Diarize: true, SpeakerFormat: "{speaker}: {text}"}).query(16000)
	if q.Get("diarize") != "true" || q.Get("word_timestamps") != "true" {
		t.Errorf("diarize = %q, word_timestamps = %q, want both on", q.Get("diarize"), q.Get("word_timestamps"))
	}
	if q.Has("speaker_format") {
		t.Error("speaker_format was sent")
	}
}

// TestSTTUpdateSettings checks any change but the speaker format reopens the
// session.
func TestSTTUpdateSettings(t *testing.T) {
	c := newConnector(STTConfig{APIKey: "k"})
	if reopen, _ := c.UpdateSettings(t.Context(), settings.Changed{"speaker_format": nil}); reopen {
		t.Error("a speaker format reopened the session")
	}
	for _, field := range []string{"eou_timeout_ms", "itn_normalize", "language", "model"} {
		if reopen, _ := c.UpdateSettings(t.Context(), settings.Changed{field: nil}); !reopen {
			t.Errorf("%s did not reopen the session", field)
		}
	}
	if got := c.ServiceLanguage(language.SpanishMX); got != "es" {
		t.Errorf("es-MX is named %q, want es", got)
	}
	if got := c.Keepalive(); got.Timeout != 10*time.Second || got.Interval != 5*time.Second {
		t.Errorf("keepalive = %+v", got)
	}
}

// TestSTTDiarizedFinalIsSplitBySpeaker checks a diarized final transcript
// comes out as one transcript per speaker run, labeled with the speaker
// number, formatted and attributed to the user the audio came from.
func TestSTTDiarizedFinalIsSplitBySpeaker(t *testing.T) {
	final := `{"transcript":"Hello, there. Hi.","is_final":true,"words":[` +
		`{"word":"Hello,","speaker":0},{"word":"there.","speaker":0},{"word":"Hi.","speaker":1}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		sent := false
		for {
			typ, _, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if typ == websocket.MessageBinary && !sent {
				sent = true
				_ = c.Write(r.Context(), websocket.MessageText, []byte(final))
			}
		}
	}))
	t.Cleanup(srv.Close)
	svc := NewSTT(STTConfig{
		APIKey: "k", BaseURL: wsURL(srv.URL), SampleRate: 16000, Diarize: true, SpeakerFormat: "{speaker}: {text}",
	})
	var mu sync.Mutex
	var got []*frames.TranscriptionFrame
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		IdleTimeout: -1, ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			mu.Lock()
			got = append(got, tf)
			mu.Unlock()
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(frames.NewUserAudioRawFrame("session-user", make([]byte, 640), 16000, 1))
	time.Sleep(300 * time.Millisecond)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pipeline did not shut down")
	}
	mu.Lock()
	defer mu.Unlock()
	type run struct {
		label  string
		number int
		text   string
		user   string
	}
	var runs []run
	for _, tf := range got {
		if tf.Speaker == nil {
			t.Fatalf("transcript %q has no speaker", tf.Text)
		}
		runs = append(runs, run{tf.Speaker.Label, tf.Speaker.Number, tf.Text, tf.UserID})
	}
	want := []run{{"0", 1, "0: Hello, there.", "session-user"}, {"1", 2, "1: Hi.", "session-user"}}
	if !reflect.DeepEqual(runs, want) {
		t.Errorf("transcripts = %+v, want %+v", runs, want)
	}
}

// TestSTTUndiarizedFinalIsWhole checks a final transcript is not split with
// diarization off, whatever its words say.
func TestSTTUndiarizedFinalIsWhole(t *testing.T) {
	s := &sttStream{c: newConnector(STTConfig{})}
	var m sttMessage
	if err := json.Unmarshal([]byte(`{"transcript":"Hi. Bye.","is_final":true,"words":[`+
		`{"word":"Hi.","speaker":0},{"word":"Bye.","speaker":1}]}`), &m); err != nil {
		t.Fatal(err)
	}
	want := []stt.Result{{Text: "Hi. Bye.", Final: true, EndOfTurn: true}}
	if got := s.finalResults("Hi. Bye.", m); !reflect.DeepEqual(got, want) {
		t.Errorf("results = %+v, want %+v", got, want)
	}
}
