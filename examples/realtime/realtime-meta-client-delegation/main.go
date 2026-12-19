// Command realtime-meta-client-delegation is a voice agent on Meta's Muse
// Realtime Voice with client delegation to an Anthropic backend.
//
// The voice model handles the spoken conversation and hands work that needs
// tools or careful reasoning to a backend worker running Claude, with its own
// conversation and tools. What the backend says goes back to the voice model
// to relay to the user.
//
//	META_API_KEY=… ANTHROPIC_API_KEY=… go run ./examples/realtime/realtime-meta-client-delegation
//
// Then open http://localhost:7860 and connect.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/provider/anthropic"
	"github.com/gojargo/jargo/provider/meta/realtime"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/runner"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/evalws"
	"github.com/gojargo/jargo/workers"
	"github.com/gojargo/jargo/workers/llmworker"
)

// frontendInstructions is the voice model's system instruction. The voice
// model only needs to know how to converse. Which requests it delegates comes
// from the delegation instructions below; task knowledge, tools and business
// rules belong to the backend prompt.
const frontendInstructions = `## Role and speaking style
You are a friendly, concise voice assistant. Speak naturally, in one or two
sentences at a time, and let the user finish before responding.

## Delegation
The backend reads the conversation, so hand off as soon as you know the
request is for it. While the delegated work runs, keep the conversation going
and relay the result once it arrives; ignore results the conversation has
already moved past.

## Interruptions
Stop speaking when the user interrupts and listen to the new request. If the
user changes an earlier detail, use their latest correction.`

// delegationInstructions says what the backend can do, in the format the API
// documents, so the voice model hands those requests over and answers the rest
// itself. Meta's server can't see the backend's tools, so keep this in step
// with them.
const delegationInstructions = "## Delegated Backend Capabilities\n\n" +
	"The backend can use these tools:\n" +
	"- `get_current_weather`: Get the current weather.\n" +
	"- `get_restaurant_recommendation`: Get a restaurant recommendation."

// backendInstructions is the backend's system instruction. The backend sees
// the voice conversation as labeled transcript text; its own replies are the
// only assistant messages in its conversation.
const backendInstructions = `You are the backend of a voice assistant. Each message you receive
is the recent voice conversation between the user and the assistant, as a
transcript. Work out what is being asked from it and answer that. The
transcript may contain transcription errors; use the most likely intent.

Use the available tools to answer questions about the weather and
restaurants. Never claim an action completed without a tool result
confirming it.

The assistant has already acknowledged the request out loud, so don't
acknowledge it again: start anything meant for the user with its substance,
the result or the question you need answered.`

// getCurrentWeather gets the current weather.
func getCurrentWeather(ctx context.Context, params llm.FunctionCallParams) error {
	var args struct {
		Location string `json:"location"`
		Format   string `json:"format"`
	}
	_ = json.Unmarshal(params.Arguments, &args)
	temperature := 24
	if args.Format == "fahrenheit" {
		temperature = 75
	}
	result, err := json.Marshal(map[string]any{
		"conditions":  "nice",
		"temperature": temperature,
		"format":      args.Format,
		"timestamp":   time.Now().Format("20060102_150405"),
	})
	if err != nil {
		return err
	}
	return params.Result(ctx, string(result), nil)
}

// getRestaurantRecommendation gets a restaurant recommendation.
func getRestaurantRecommendation(ctx context.Context, params llm.FunctionCallParams) error {
	return params.Result(ctx, `{"name": "The Golden Dragon"}`, nil)
}

// tools describes the functions to the model, each carrying its own handler.
func tools() []frames.Tool {
	return []frames.Tool{
		{
			Name:        "get_current_weather",
			Description: "Get the current weather.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"location": {
						"type": "string",
						"description": "The city and state, e.g. \"San Francisco, CA\"."
					},
					"format": {
						"type": "string",
						"description": "The temperature unit to use. Must be either \"celsius\" or \"fahrenheit\". ` +
				`Infer this from the user's location."
					}
				},
				"required": ["location", "format"]
			}`),
			Handler: llm.FunctionCallHandler(getCurrentWeather),
		},
		{
			Name:        "get_restaurant_recommendation",
			Description: "Get a restaurant recommendation.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"location": {
						"type": "string",
						"description": "The city and state, e.g. \"San Francisco, CA\"."
					}
				},
				"required": ["location"]
			}`),
			Handler: llm.FunctionCallHandler(getRestaurantRecommendation),
		},
	}
}

// transportParams builds each transport's parameters when that transport is
// the one a session arrives on.
//
//nolint:gochecknoglobals // the transports' parameters, built per session
var transportParams = runner.TransportParams{
	Eval:    func() evalws.TransportParams { return evalws.TransportParams{Params: wsserver.DefaultParams()} },
	LiveKit: transport.DefaultParams,
	Twilio:  func() runner.WebSocketParams { return runner.WebSocketParams{Params: wsserver.DefaultParams()} },
	WebRTC:  transport.DefaultParams,
}

func runBot(ctx context.Context, t transport.Transport, args runner.Arguments) error {
	slog.Info("Starting bot")

	// The backend: any LLM service, with its own conversation and tools. The
	// voice service adds it to the runner as a child of the pipeline worker.
	model := anthropic.NewLLM(anthropic.Config{
		APIKey: os.Getenv("ANTHROPIC_API_KEY"),
		// Reasoning summaries reach the voice model as silent instructions.
		Thinking: &anthropic.ThinkingConfig{Type: "adaptive", Display: "summarized"},
	})
	model.SetSystemInstruction(backendInstructions)
	backendConvo := frames.NewLLMContext("")
	backendConvo.SetTools(tools())
	backend, err := llmworker.NewBackend(llmworker.BackendConfig{LLM: model, Context: backendConvo})
	if err != nil {
		return err
	}

	s2s, err := realtime.New(realtime.Config{
		APIKey: os.Getenv("META_API_KEY"),
		Settings: &realtime.Settings{
			SystemInstruction:      settings.Set(frontendInstructions),
			DelegationInstructions: settings.Set(delegationInstructions),
		},
		Delegation: &realtime.ClientDelegation{Backend: backend},
	})
	if err != nil {
		return err
	}

	// The voice model's own conversation: no tools here, they belong to the
	// backend. A trailing developer message asks the model to open the
	// conversation. Leave it out to have the bot wait for the user to speak
	// first.
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Greet the user and ask how you can help."})

	// Muse Realtime Voice detects the user's turns and handles being
	// interrupted itself, so the pipeline needs no VAD analyzer.
	agg := aggregators.New(convo)

	p := pipeline.New(
		t.Input(),       // Transport user input
		agg.User(),      // User responses
		s2s,             // LLM
		t.Output(),      // Transport bot output
		agg.Assistant(), // Assistant spoken responses
	)

	worker := pipeline.NewWorker(p, pipeline.WorkerConfig{
		IdleTimeout:             args.Base().PipelineIdleTimeout,
		Observers:               []processor.Observer{observers.NewTranscriptionLog(observers.TranscriptionLogConfig{})},
		ProcessorUnusablePolicy: pipeline.UnusableEnd,
	})

	handleSigint := args.Base().HandleSigint
	r := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &handleSigint})
	r.AddWorkers(ctx, worker)

	event.On(t.Events(), transport.EventClientConnected, func(context.Context, any) {
		slog.Info("Client connected")
		// Start the session from the conversation.
		worker.QueueFrames([]frames.Frame{frames.NewLLMRunFrame()})
	})

	event.On(t.Events(), transport.EventClientDisconnected, func(ctx context.Context, _ any) {
		slog.Info("Client disconnected")
		r.Cancel(ctx, "client disconnected")
	})

	event.On(s2s.Events(), realtime.EventDelegationCreated,
		func(_ context.Context, delegation *protocol.ConversationDelegationCreatedEvent) {
			slog.Info("Delegated to the backend: " + delegation.DelegationID)
		})
	event.On(agg.User().Events(), aggregators.EventUserTurnMessageAdded,
		func(_ context.Context, m aggregators.UserTurnMessageAdded) {
			slog.Info("Transcript: user: " + m.Content)
		})
	event.On(agg.Assistant().Events(), aggregators.EventAssistantTurnStopped,
		func(_ context.Context, m aggregators.AssistantTurnStopped) {
			slog.Info("Transcript: assistant: " + m.Content)
		})
	event.On(backend.AssistantAggregator().Events(), aggregators.EventAssistantTurnStopped,
		func(_ context.Context, m aggregators.AssistantTurnStopped) {
			slog.Info("Backend wrote: " + m.Content)
		})

	return r.Run(ctx, workers.RunOptions{})
}

func bot(ctx context.Context, args runner.Arguments) error {
	t, err := runner.CreateTransport(ctx, args, transportParams)
	if err != nil {
		return err
	}
	return runBot(ctx, t, args)
}

func main() {
	runner.Main(bot)
}
