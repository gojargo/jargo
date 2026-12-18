// Command transports-amazon-connect is an external AI agent for Amazon
// Connect, on voice (audio streaming) and chat contacts.
//
// Run it with the API key that Connect sends as a bearer token, and expose it
// at a public wss:// URL, which is the URL of the A2A application registered in
// Amazon Connect:
//
//	AMAZON_CONNECT_A2A_API_KEY=… DEEPGRAM_API_KEY=… \
//	  go run ./examples/transports/transports-amazon-connect -t amazon_connect
//
// The agent is on a voice contact when Connect negotiates audio, and on a chat
// contact otherwise. When Connect's own AI agent delegates a request to it
// instead (CallData.IsDelegated), the agent answers that one request with a
// result and never talks to the customer.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/provider/deepgram"
	"github.com/gojargo/jargo/runner"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/amazonconnect"
	"github.com/gojargo/jargo/workers"
)

const instructions = "You are a friendly assistant for a contact center. Keep replies to one or two short " +
	"sentences of plain language, without lists or markdown. You can look up the weather with " +
	"get_weather. If the customer asks about an account, ask for their account number, which " +
	"they can say or enter on the keypad, and read it back to confirm. When the customer is " +
	"done, or asks for a person, call end_call."

const delegateInstructions = "You handle requests that a contact center assistant passes to you. Each " +
	"message is a request, not a customer. Look up the weather with get_weather when asked, and reply " +
	"with only the result in one short sentence of plain language, without lists or markdown."

// transportParams configures the Amazon Connect transport. The runner turns on
// audio and sets up the serializer from Connect's INIT_SESSION.
//
//nolint:gochecknoglobals // the transport's parameters, built per session
var transportParams = runner.TransportParams{
	AmazonConnect: func() runner.WebSocketParams { return runner.WebSocketParams{Params: wsserver.DefaultParams()} },
}

// errNotConnect reports a session that is not an Amazon Connect one.
var errNotConnect = errors.New("transports-amazon-connect: not an Amazon Connect session")

// getWeather gets the current weather for a city.
func getWeather(ctx context.Context, params llm.FunctionCallParams) error {
	var args struct {
		City string `json:"city"`
	}
	_ = json.Unmarshal(params.Arguments, &args)
	// A stand-in for a real weather API.
	result, err := json.Marshal(struct {
		City         string `json:"city"`
		Conditions   string `json:"conditions"`
		TemperatureF int    `json:"temperature_f"`
	}{args.City, "partly cloudy", 61})
	if err != nil {
		return err
	}
	return params.Result(ctx, string(result), nil)
}

// weatherTool describes getWeather to the LLM.
func weatherTool() frames.Tool {
	return frames.Tool{
		Name:        "get_weather",
		Description: "Get the current weather for a city.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"city": {"type": "string", "description": "The city to look up, for example \"Seattle\"."}
			},
			"required": ["city"]
		}`),
		Handler: llm.FunctionCallHandler(getWeather),
	}
}

// endCallTool ends the conversation and hands control back to the contact
// center, with one of the finish types the call supports.
func endCallTool(call *runner.CallData) frames.Tool {
	endCall := func(ctx context.Context, params llm.FunctionCallParams) error {
		var args struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		}
		_ = json.Unmarshal(params.Arguments, &args)
		outcome := strings.ToUpper(args.Outcome)
		supported := call.SupportedFinishTypes
		if len(supported) > 0 && !slices.Contains(supported, outcome) {
			// The conversation goes on, so the agent can tell the customer what
			// it can do.
			result, err := json.Marshal(map[string]string{
				"error": outcome + " is not available here; the options are " + strings.Join(supported, ", ") + ".",
			})
			if err != nil {
				return err
			}
			return params.Result(ctx, string(result), nil)
		}
		// FINISH goes first so it closes the reply itself; a tool result sent
		// first would close the reply as plain COMPLETED and FINISH would
		// arrive in a task of its own.
		if err := params.LLM.PushFrame(ctx, amazonconnect.FinishMessage(outcome, args.Reason),
			processor.Downstream); err != nil {
			return err
		}
		// No answer follows: the hand-back ends the conversation.
		return params.Result(ctx, `{"status": "handing back"}`,
			&frames.FunctionCallResultProperties{RunLLM: new(false)})
	}
	return frames.Tool{
		Name:        "end_call",
		Description: "End the conversation and hand control back to the contact center.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"outcome": {
					"type": "string",
					"description": "COMPLETE if the customer's request is done, ESCALATE if they need a person."
				},
				"reason": {"type": "string", "description": "One short sentence explaining why."}
			},
			"required": ["outcome", "reason"]
		}`),
		Handler: llm.FunctionCallHandler(endCall),
	}
}

func runBot(ctx context.Context, t transport.Transport, args runner.Arguments) error {
	call := args.Base().CallData
	ws, ok := t.(*wsserver.Transport)
	if !ok || call == nil {
		return errNotConnect
	}
	serializer, ok := ws.Serializer().(*amazonconnect.Serializer)
	if !ok {
		return errNotConnect
	}

	// A delegate answers one request and returns; only an agent that talks to
	// the customer decides when to hand the conversation back.
	system, tools := instructions, []frames.Tool{weatherTool(), endCallTool(call)}
	if call.IsDelegated() {
		system, tools = delegateInstructions, []frames.Tool{weatherTool()}
	}

	model := deepgram.NewLLM(deepgram.LLMConfig{APIKey: os.Getenv("DEEPGRAM_API_KEY")})
	model.SetSystemInstruction(system)
	// Connect re-sends the conversation so far on every connection.
	convo := frames.NewLLMContext("")
	convo.AddMessages(amazonconnect.HistoryToMessages(call.History))
	convo.SetTools(tools)
	agg := aggregators.New(convo)

	var p *pipeline.Pipeline
	if call.IsAudio {
		p = pipeline.New(
			t.Input(),
			deepgram.NewFluxSTT(deepgram.FluxConfig{APIKey: os.Getenv("DEEPGRAM_API_KEY")}),
			// Keypad entries arrive as one InputDTMFFrame per key.
			aggregators.NewDTMFAggregator(aggregators.DTMFAggregatorConfig{
				Prefix: new("The caller entered on the keypad: "),
			}),
			agg.User(),
			model,
			deepgram.NewWebsocketTTS(deepgram.WebsocketTTSConfig{APIKey: os.Getenv("DEEPGRAM_API_KEY")}),
			t.Output(),
			agg.Assistant(),
		)
	} else {
		p = pipeline.New(
			t.Input(),
			agg.User(),
			model,
			t.Output(),
			agg.Assistant(),
		)
	}

	worker := pipeline.NewWorker(p, pipeline.WorkerConfig{
		IdleTimeout:             args.Base().PipelineIdleTimeout,
		ProcessorUnusablePolicy: pipeline.UnusableEnd,
		// A chat has no audio, so its messages and replies count as activity.
		IdleTimeoutFrames: pipeline.FrameTypes(
			&frames.BotSpeakingFrame{},
			&frames.InterimTranscriptionFrame{},
			&frames.LLMMessagesAppendFrame{},
			&frames.LLMTextFrame{},
			&frames.TranscriptionFrame{},
			&frames.UserSpeakingFrame{},
			&frames.UserStartedSpeakingFrame{},
		),
	})

	handleSigint := args.Base().HandleSigint
	r := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &handleSigint})
	r.AddWorkers(ctx, worker)

	event.OnSignal(serializer.Events(), amazonconnect.EventReady, func(context.Context) {
		// On chat the customer speaks first; on voice the agent greets the
		// caller.
		if call.IsAudio && len(call.History) == 0 {
			convo.AddMessage(frames.Message{Role: frames.RoleUser, Text: "(The call has just connected.)"})
			worker.QueueFrames([]frames.Frame{frames.NewLLMRunFrame()})
		}
	})

	event.On(t.Events(), transport.EventClientDisconnected, func(ctx context.Context, _ any) {
		slog.Info("Connect disconnected")
		r.Cancel(ctx, "client disconnected")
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
