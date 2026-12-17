package rtvi_test

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/workers"
)

func TestBotReadyJSON(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, err := json.Marshal(rtvi.BotReady("req-1", rtvi.ProtocolVersion, nil))
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if got["label"] != "rtvi-ai" || got["type"] != "bot-ready" || got["id"] != "req-1" {
			t.Fatalf("unexpected envelope: %s", raw)
		}
		data, _ := got["data"].(map[string]any)
		if data["version"] != rtvi.ProtocolVersion {
			t.Fatalf("version = %v, want %s: %s", data["version"], rtvi.ProtocolVersion, raw)
		}
		about, _ := data["about"].(map[string]any)
		if about["library"] != rtvi.LibraryName {
			t.Fatalf("about.library = %v, want %s: %s", about["library"], rtvi.LibraryName, raw)
		}
	})
}

func TestAnswersCarryAnEmptyID(t *testing.T) {
	for _, m := range []rtvi.Message{
		rtvi.BotReady("", rtvi.ProtocolVersion, nil),
		rtvi.ServerResponse("", "set-theme", nil),
		rtvi.ErrorResponse("", "Unsupported type x"),
	} {
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if id, ok := got["id"]; !ok || id != "" {
			t.Errorf("%s = %s, want \"id\": \"\"", m.Type, raw)
		}
	}
}

func TestEventsCarryNoID(t *testing.T) {
	raw, err := json.Marshal(rtvi.BotLLMText("hi"))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["id"]; ok {
		t.Errorf("bot-llm-text = %s carries an id", raw)
	}
}

func TestUserTranscriptionJSON(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, _ := json.Marshal(rtvi.UserTranscription("hello", "user-1", "ts", true))
		var got struct {
			Type string `json:"type"`
			Data struct {
				Text   string `json:"text"`
				UserID string `json:"user_id"`
				Final  bool   `json:"final"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if got.Type != "user-transcription" || got.Data.Text != "hello" || got.Data.UserID != "user-1" || !got.Data.Final {
			t.Fatalf("unexpected user-transcription: %s", raw)
		}
	})
}

// TestProcessorHandshakeAndTranscript drives the RTVI processor in a pipeline:
// a client-ready message must produce a bot-ready, and a TranscriptionFrame must
// produce a user-transcription, both as OutputTransportMessageUrgentFrames.
func TestProcessorHandshakeAndTranscript(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := make(chan rtvi.Message, 8)
		proc := rtvi.NewProcessor()
		task := pipeline.NewWorker(pipeline.New(proc), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			// Events are reported by the observer; the processor only carries them.
			Observers:               []processor.Observer{rtvi.NewObserver(proc)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if m, ok := f.(*frames.OutputTransportMessageUrgentFrame); ok {
				if msg, ok := m.Message.(rtvi.Message); ok {
					out <- msg
				}
			}
		})

		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		// client-ready -> bot-ready
		clientReady, _ := json.Marshal(rtvi.Message{
			Label: rtvi.MessageLabel, Type: rtvi.TypeClientReady, ID: "req-1",
			Data: map[string]any{"version": "2.0.0"},
		})
		task.QueueFrame(frames.NewInputTransportMessageFrame(clientReady))

		got := waitMessage(t, out)
		if got.Type != rtvi.TypeBotReady || got.ID != "req-1" {
			t.Fatalf("expected bot-ready id req-1, got %+v", got)
		}

		// TranscriptionFrame -> user-input, then user-transcription
		task.QueueFrame(frames.NewTranscriptionFrame("bonjour", "user-1", "ts"))
		got = waitMessage(t, out)
		if got.Type != rtvi.TypeUserInput {
			t.Fatalf("expected user-input, got %+v", got)
		}
		got = waitMessage(t, out)
		if got.Type != rtvi.TypeUserTranscription {
			t.Fatalf("expected user-transcription, got %+v", got)
		}
		if d, ok := got.Data.(rtvi.UserTranscriptionData); !ok || d.Text != "bonjour" || !d.Final {
			t.Fatalf("unexpected transcription data: %+v", got.Data)
		}

		task.StopWhenDone()
		<-runDone
	})
}

// TestProcessorLifecycleAndFunctionCalls drives the LLM/TTS lifecycle frames and
// function-call frames through the RTVI processor and checks each maps to its
// wire message. The observer reports tool calls in full, so the mapping of every
// field can be checked; TestObserverFunctionCallReportLevel covers what the
// default withholds.
func TestProcessorLifecycleAndFunctionCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := make(chan rtvi.Message, 16)
		proc := rtvi.NewProcessor()
		params := rtvi.ObserverParams{
			FunctionCallReportLevel: map[string]rtvi.FunctionCallReportLevel{"*": rtvi.ReportFull},
		}
		// The pipeline ends in a stand-in for the transport's output end, because
		// the spoken text is reported from there rather than from the service that
		// produced it.
		task := pipeline.NewWorker(pipeline.New(proc, newPlayback()), pipeline.WorkerConfig{
			Params: pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			// Events are reported by the observer; the processor only carries them.
			Observers:               []processor.Observer{rtvi.NewObserverWithParams(proc, params)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if m, ok := f.(*frames.OutputTransportMessageUrgentFrame); ok {
				if msg, ok := m.Message.(rtvi.Message); ok {
					out <- msg
				}
			}
		})

		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		task.QueueFrame(frames.NewLLMFullResponseStartFrame())
		if got := waitMessage(t, out); got.Type != rtvi.TypeBotLLMStarted {
			t.Fatalf("expected bot-llm-started, got %+v", got)
		}
		task.QueueFrame(frames.NewLLMFullResponseEndFrame())
		if got := waitMessage(t, out); got.Type != rtvi.TypeBotLLMStopped {
			t.Fatalf("expected bot-llm-stopped, got %+v", got)
		}

		task.QueueFrame(frames.NewTTSStartedFrame())
		if got := waitMessage(t, out); got.Type != rtvi.TypeBotTTSStarted {
			t.Fatalf("expected bot-tts-started, got %+v", got)
		}
		// Spoken text is held until the bot is audible, so the audio has to start
		// before the caption can be reported.
		task.QueueFrame(frames.NewBotStartedSpeakingFrame())
		if got := waitMessage(t, out); got.Type != rtvi.TypeBotStartedSpeaking {
			t.Fatalf("expected bot-started-speaking, got %+v", got)
		}

		// The text the TTS reports speaking, not the text on its way into it. It is
		// one segment of the bot's output and, separately, the caption for it.
		task.QueueFrame(frames.NewTTSTextFrame("sunny", frames.TextTypeSentence))
		if got := waitMessage(t, out); got.Type != rtvi.TypeBotOutput {
			t.Fatalf("expected bot-output, got %+v", got)
		}
		got := waitMessage(t, out)
		if got.Type != rtvi.TypeBotTTSText {
			t.Fatalf("expected bot-tts-text, got %+v", got)
		}
		if d, ok := got.Data.(rtvi.TextData); !ok || d.Text != "sunny" {
			t.Fatalf("unexpected bot-tts-text data: %+v", got.Data)
		}

		// A TTSSpeakFrame is input to the service, so it reports nothing spoken. The
		// bot-tts-stopped that follows is what proves nothing was emitted for it.
		task.QueueFrame(frames.NewTTSSpeakFrame("not spoken yet"))

		task.QueueFrame(frames.NewTTSStoppedFrame())
		if got := waitMessage(t, out); got.Type != rtvi.TypeBotTTSStopped {
			t.Fatalf("expected bot-tts-stopped, got %+v", got)
		}

		task.QueueFrame(frames.NewFunctionCallInProgressFrame("call-1", "get_weather", nil, true, "g1"))
		got = waitMessage(t, out)
		if got.Type != rtvi.TypeLLMFunctionCall {
			t.Fatalf("expected llm-function-call-in-progress, got %+v", got)
		}
		if d, ok := got.Data.(rtvi.LLMFunctionCallData); !ok || d.FunctionName != "get_weather" || d.ToolCallID != "call-1" {
			t.Fatalf("unexpected function-call data: %+v", got.Data)
		}

		task.QueueFrame(frames.NewFunctionCallResultFrame("call-1", "get_weather", nil, "sunny, 24C"))
		got = waitMessage(t, out)
		if got.Type != rtvi.TypeLLMFunctionCallStop {
			t.Fatalf("expected llm-function-call-stopped, got %+v", got)
		}
		d, ok := got.Data.(rtvi.LLMFunctionCallStoppedData)
		if !ok || d.Result != "sunny, 24C" || d.Canceled {
			t.Fatalf("unexpected function-call-stopped data: %+v", got.Data)
		}

		task.StopWhenDone()
		<-runDone
	})
}

// TestProcessorSendTextInjectsUserTurn verifies an inbound send-text message
// appends a user message to the shared context and triggers an LLM run, even
// though the RTVI processor sits downstream of the aggregator (the injection is
// pushed upstream).
func TestProcessorSendTextInjectsUserTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo)

		got := make(chan *frames.LLMContextFrame, 1)
		task := pipeline.NewWorker(pipeline.New(rtvi.NewProcessor(), pair.User()), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if cf, ok := f.(*frames.LLMContextFrame); ok {
				select {
				case got <- cf:
				default:
				}
			}
		})

		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		sendText, _ := json.Marshal(rtvi.Message{
			Label: rtvi.MessageLabel, Type: rtvi.TypeSendText, ID: "req-1",
			Data: map[string]any{
				"content": "what time is it",
				"options": map[string]any{"run_immediately": true, "audio_response": false},
			},
		})
		task.QueueFrame(frames.NewInputTransportMessageFrame(sendText))

		select {
		case cf := <-got:
			msgs := cf.Context.Messages()
			if len(msgs) == 0 {
				t.Fatal("send-text produced an empty context")
			}
			last := msgs[len(msgs)-1]
			if last.Role != frames.RoleUser || last.Text != "what time is it" {
				t.Fatalf("expected appended user message, got %+v", msgs)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("send-text did not trigger an LLM run")
		}

		task.StopWhenDone()
		<-runDone
	})
}

func waitMessage(t *testing.T, ch <-chan rtvi.Message) rtvi.Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for an RTVI message")
		return rtvi.Message{}
	}
}

// A client is told what the user said even though the user aggregator consumes
// the transcript. The observer watches the frame where the transcription service
// pushes it, so the aggregator taking it out of the stream (a transcript is not
// something the model downstream is given) costs the client nothing.
func TestTranscriptIsReportedThoughTheAggregatorConsumesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := make(chan rtvi.Message, 8)
		proc := rtvi.NewProcessor()
		convo := frames.NewLLMContext("system")
		pair := aggregators.New(convo)
		task := pipeline.NewWorker(pipeline.New(proc, pair.User()), pipeline.WorkerConfig{
			Params:                  pipeline.Params{EnableMetrics: new(false), EnableUsageMetrics: new(false)},
			Observers:               []processor.Observer{rtvi.NewObserver(proc)},
			ReachedDownstreamFilter: pipeline.AnyFrame,
		})
		event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
			if fr, ok := f.(*frames.OutputTransportMessageUrgentFrame); ok {
				if msg, ok := fr.Message.(rtvi.Message); ok {
					select {
					case out <- msg:
					default:
					}
				}
			}
		})
		runDone := make(chan error, 1)
		go func() { runDone <- task.Run(context.Background(), workers.Params{}) }()

		tf := frames.NewTranscriptionFrame("hello there", "user-1", "ts")
		tf.Finalized = true
		task.QueueFrame(tf)

		deadline := time.After(3 * time.Second)
		for {
			select {
			case msg := <-out:
				if msg.Type == rtvi.TypeUserTranscription {
					task.StopWhenDone()
					<-runDone
					return
				}
			case <-deadline:
				task.StopWhenDone()
				<-runDone
				t.Fatal("no user-transcription reached the client")
			}
		}
	})
}
