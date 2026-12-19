// Command realtime-meta-locally-driven-turns is a voice agent on Meta's Muse
// Realtime Voice with the turns ended locally.
//
// The user aggregator's turn strategies end each turn, from a Silero VAD; the
// service then commits the user's audio and asks for the reply. The voice
// model hands work that needs tools to a Muse model Meta hosts, whose function
// calls run here.
//
//	META_API_KEY=… go run ./examples/realtime/realtime-meta-locally-driven-turns
//
// Then open http://localhost:7860 and connect.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"time"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/provider/meta/realtime"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/runner"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/evalws"
	"github.com/gojargo/jargo/workers"
)

// frontendInstructions is the voice model's system instruction. The voice
// model only needs to know how to converse. Which requests it delegates comes
// from the delegation instructions, which the server writes from the tools'
// names and descriptions; task knowledge, tools and business rules belong to
// the backend prompt.
const frontendInstructions = `## Role and speaking style
You are a friendly, concise voice assistant. Speak naturally, in one or two
sentences at a time, and let the user finish before responding.

## Delegation
While delegated work runs, keep the conversation going and relay the result
once it arrives; ignore results the conversation has already moved past.

## Interruptions
Stop speaking when the user interrupts and listen to the new request. If the
user changes an earlier detail, use their latest correction.`

// backendInstructions is the backend model's system instruction.
const backendInstructions = `You are helping an assistant during a live voice
conversation. The request may contain transcription errors; use the most
likely intent. Use the available tools to answer questions about the weather
and restaurants. Return the verified result in concise, conversational plain
text, with no Markdown and no raw JSON, and never claim an action completed
without a tool result confirming it.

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

	s2s, err := realtime.New(realtime.Config{
		APIKey:   os.Getenv("META_API_KEY"),
		Settings: &realtime.Settings{SystemInstruction: settings.Set(frontendInstructions)},
		// Delegation buys the conversation a heavier model than a voice one can
		// be: the backend thinks and calls tools while the voice model keeps
		// talking, so its latency is spent off the critical path.
		Delegation: &realtime.ResponsesDelegation{
			Model:           "muse-spark-1.3",
			Instructions:    backendInstructions,
			ReasoningEffort: "low",
		},
		// The pipeline ends each turn: the service commits the user's audio and
		// asks for the reply when the user aggregator's turn strategies end it.
		TurnDetection: realtime.TurnDetectionManualEndpointing,
	})
	if err != nil {
		return err
	}

	// The conversation's tools are the backend model's tools; their handlers
	// run here. The trailing developer message seeds the session so the model
	// speaks first.
	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Greet the user and ask how you can help."})
	convo.SetTools(tools())

	// Drive turn detection locally, with a VAD in the user aggregator. Realtime
	// service mode is detected on its own and (by default) drops the wait for a
	// transcript at the end of a turn, so the local VAD can drive turn
	// boundaries on the latency-critical path.
	silero, err := vad.NewSilero()
	if err != nil {
		return err
	}
	agg := aggregators.New(convo, aggregators.WithVAD(aggregators.VADConfig{Analyzer: silero}))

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
