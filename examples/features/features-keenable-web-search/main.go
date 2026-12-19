// Command features-keenable-web-search is a voice agent with live web search
// through Keenable.
//
// keenable.WebSearch exposes the search_web_pages and fetch_page_content tools
// of a hosted MCP server powered by Keenable AI (https://keenable.ai). Put the
// tools from search.Tools on the LLMContext and the LLM service registers their
// handlers, so the agent can answer questions about current events and
// anything beyond the model's training data.
//
// No API key is required: the server works keyless by default. An API key (in
// KEENABLE_API_KEY here) gives higher rate limits and the lower-latency
// realtime mode, a good fit for voice.
//
//	DEEPGRAM_API_KEY=… OPENAI_API_KEY=… CARTESIA_API_KEY=… \
//	  go run ./examples/features/features-keenable-web-search
//
// Then open http://localhost:7860 and connect.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/provider/cartesia"
	"github.com/gojargo/jargo/provider/deepgram"
	"github.com/gojargo/jargo/provider/keenable"
	"github.com/gojargo/jargo/provider/openai/responses"
	"github.com/gojargo/jargo/runner"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/evalws"
	"github.com/gojargo/jargo/workers"
)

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

func systemPrompt() string {
	return "You are a helpful assistant in a voice conversation with live web access.\n" +
		"Today's date is " + time.Now().Format("Monday, January 02, 2006") + ".\n\n" +
		"You have two tools:\n" +
		"- search_web_pages: search the web for current events, news, or any facts that may be beyond " +
		"your training data or need to be up to date.\n" +
		"- fetch_page_content: read the text of a specific web page when the user gives you a URL.\n\n" +
		"Prefer these tools over guessing or relying on memory whenever a question needs current " +
		"information. When the user gives you a URL, read it with fetch_page_content even if you think " +
		"you already know its contents.\n\n" +
		"Your output will be spoken aloud, so avoid emojis, URLs, bullet points, or other formatting " +
		"that can't easily be spoken. Don't overexplain what you are doing; respond with short sentences.\n"
}

func runBot(ctx context.Context, t transport.Transport, args runner.Arguments) error {
	slog.Info("Starting bot")

	stt := deepgram.NewSTT(deepgram.Config{APIKey: os.Getenv("DEEPGRAM_API_KEY")})

	tts := cartesia.NewTTS(cartesia.Config{
		APIKey:  os.Getenv("CARTESIA_API_KEY"),
		VoiceID: "86e30c1d-714b-4074-a1f2-1cb6b552fb49",
	})

	llm := responses.NewLLM(responses.Config{APIKey: os.Getenv("OPENAI_API_KEY")})
	llm.SetSystemInstruction(systemPrompt())

	// Keyless by default (the pro search mode). An API key gives higher rate
	// limits and the lower-latency realtime mode (the best fit for voice; it
	// needs an account with realtime mode enabled), selected with Mode.
	search, err := keenable.NewWebSearch(keenable.Config{APIKey: os.Getenv("KEENABLE_API_KEY")})
	if err != nil {
		return err
	}
	tools, err := search.Tools(ctx)
	if err != nil {
		return err
	}

	silero, err := vad.NewSilero()
	if err != nil {
		return err
	}
	convo := frames.NewLLMContext("")
	convo.SetTools(tools)
	agg := aggregators.New(convo, aggregators.WithVAD(aggregators.VADConfig{Analyzer: silero}))

	p := pipeline.New(
		t.Input(),       // Transport user input
		stt,             // STT
		agg.User(),      // User spoken responses
		llm,             // LLM
		tts,             // TTS
		t.Output(),      // Transport bot output
		agg.Assistant(), // Assistant spoken responses and tool context
	)

	worker := pipeline.NewWorker(p, pipeline.WorkerConfig{
		IdleTimeout:             args.Base().PipelineIdleTimeout,
		ProcessorUnusablePolicy: pipeline.UnusableEnd,
	})

	handleSigint := args.Base().HandleSigint
	r := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &handleSigint})
	r.AddWorkers(ctx, worker)

	event.On(t.Events(), transport.EventClientConnected, func(context.Context, any) {
		slog.Info("Client connected")
		// Kick off the conversation.
		convo.AddMessage(frames.Message{Role: frames.RoleDeveloper, Text: "Please introduce yourself to the user."})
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
