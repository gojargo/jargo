// Command persistent-context-meta-realtime-responses-delegation saves the
// conversation to disk and loads it back: Meta's Muse Realtime Voice, with
// Responses delegation.
//
// The conversation recorded in the LLMContext can be saved to a file and
// loaded back with tools the backend model calls. Loading opens a new Muse
// Realtime Voice session with the restored conversation as its history, since
// a session only takes history when it opens. Conversations are saved as JSON
// files named /tmp/jargo_conversation_<timestamp>.json.
//
//	META_API_KEY=… go run ./examples/persistent-context/persistent-context-meta-realtime-responses-delegation
//
// Then open http://localhost:7860, connect, chat, and ask the bot to save the
// conversation; in a later session, ask it to list and load one.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/observers"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/provider/meta/realtime"
	"github.com/gojargo/jargo/runner"
	"github.com/gojargo/jargo/service/llm"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/evalws"
	"github.com/gojargo/jargo/workers"
)

// baseFilename is where the conversations are saved, with a timestamp and
// ".json" added.
const baseFilename = "/tmp/jargo_conversation_"

// frontendInstructions is the voice model's system instruction. Which
// requests it delegates comes from the delegation instructions, which the
// server writes from the tools' names and descriptions.
const frontendInstructions = `## Role and speaking style
You are a friendly, concise voice assistant. Speak naturally, in one or two
sentences at a time, and let the user finish before responding.

## Delegation
While delegated work runs, keep the conversation going and relay the result
once it arrives; ignore results the conversation has already moved past.

## Interruptions
Stop speaking when the user interrupts and listen to the new request.`

// backendInstructions is the backend model's system instruction.
const backendInstructions = `You are helping an assistant during a live voice
conversation. The request may contain transcription errors; use the most
likely intent. Use the available tools to answer questions about the weather
and to save, list and load conversations. Return the verified result in
concise, conversational plain text, with no Markdown and no raw JSON.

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

// getSavedConversationFilenames gets a list of saved conversation histories.
func getSavedConversationFilenames(ctx context.Context, params llm.FunctionCallParams) error {
	matchingFiles, err := filepath.Glob(baseFilename + "*.json")
	if err != nil {
		return err
	}
	slog.Debug("matching files", "files", matchingFiles)
	result, err := json.Marshal(map[string]any{"filenames": matchingFiles})
	if err != nil {
		return err
	}
	return params.Result(ctx, string(result), nil)
}

// failure reports a failed save or load to the model.
func failure(ctx context.Context, params llm.FunctionCallParams, err error) error {
	result, merr := json.Marshal(map[string]any{"success": false, "error": err.Error()})
	if merr != nil {
		return merr
	}
	return params.Result(ctx, string(result), nil)
}

// saveConversation saves the current conversation to external storage.
func saveConversation(ctx context.Context, params llm.FunctionCallParams) error {
	filename := baseFilename + time.Now().Format("2006-01-02_15:04:05") + ".json"
	// The conversation holds what was recorded from the session's transcripts,
	// plus the backend's tool calls. Its last message is the user's request to
	// save, which a restored conversation should not act on.
	messages := params.Context.Messages()
	if len(messages) > 0 {
		messages = messages[:len(messages)-1]
	}
	data, err := json.MarshalIndent(messages, "", "  ")
	if err != nil {
		return failure(ctx, params, err)
	}
	slog.Debug("writing conversation to "+filename, "messages", string(data))
	if err = os.WriteFile(filename, data, 0o600); err != nil {
		return failure(ctx, params, err)
	}
	result, err := json.Marshal(map[string]any{"success": true, "filename": filename})
	if err != nil {
		return err
	}
	return params.Result(ctx, string(result), nil)
}

// loadConversation loads a conversation history into the current session of
// s2s.
func loadConversation(s2s *realtime.Service) llm.FunctionCallHandler {
	return func(ctx context.Context, params llm.FunctionCallParams) error {
		var args struct {
			Filename string `json:"filename"`
		}
		if err := json.Unmarshal(params.Arguments, &args); err != nil {
			return err
		}
		reset := func(ctx context.Context) {
			slog.Debug("loading conversation from " + args.Filename)
			data, err := os.ReadFile(args.Filename)
			if err != nil {
				_ = failure(ctx, params, err)
				return
			}
			var messages []frames.Message
			if err := json.Unmarshal(data, &messages); err != nil {
				_ = failure(ctx, params, err)
				return
			}
			params.Context.SetMessages(messages)
			// A trailing developer message has the bot speak first in the new
			// session.
			params.Context.AddMessage(frames.Message{
				Role: frames.RoleDeveloper,
				Text: "The saved conversation above has just been restored. Briefly tell the user it's " +
					"loaded and that you're ready to continue.",
			})
			// The new session takes the restored conversation as its history.
			// The result of this tool call is deliberately not reported: the
			// call belonged to the session that just ended.
			s2s.ResetConversation(ctx)
		}
		// The reset closes the session the call came from, so it runs on its
		// own, outliving the call. It is a task of the service rather than a
		// goroutine, since it changes the conversation and the service, which
		// is only done from the session's loop.
		s2s.CreateTask(context.WithoutCancel(ctx), "reset", reset)
		return nil
	}
}

// tools describes the functions to the model, each carrying its own handler.
// load_conversation resets the session of s2s.
func tools(s2s *realtime.Service) []frames.Tool {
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
			Name: "save_conversation",
			Description: "Save the current conversation. Use this function to persist the current " +
				"conversation to external storage.",
			Parameters: json.RawMessage(`{"type": "object", "properties": {}, "required": []}`),
			Handler:    llm.FunctionCallHandler(saveConversation),
		},
		{
			Name: "get_saved_conversation_filenames",
			Description: "Get a list of saved conversation histories. Returns a list of filenames. Each " +
				"filename includes a date and timestamp. Each file is conversation history that can be " +
				"loaded into this session.",
			Parameters: json.RawMessage(`{"type": "object", "properties": {}, "required": []}`),
			Handler:    llm.FunctionCallHandler(getSavedConversationFilenames),
		},
		{
			Name: "load_conversation",
			Description: "Load a conversation history. Use this function to load a conversation history " +
				"into the current session.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"filename": {
						"type": "string",
						"description": "The filename of the conversation history to load."
					}
				},
				"required": ["filename"]
			}`),
			Handler: loadConversation(s2s),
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
		Delegation: &realtime.ResponsesDelegation{
			Model:           "muse-spark-1.3",
			Instructions:    backendInstructions,
			ReasoningEffort: "low",
		},
	})
	if err != nil {
		return err
	}

	convo := frames.NewLLMContext("")
	convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Greet the user and ask how you can help."})
	convo.SetTools(tools(s2s))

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
