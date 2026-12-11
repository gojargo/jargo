// Command turn-management-turn-tracking-observer logs the conversation's turns,
// the user-to-bot latency of each one and where that latency went, and what
// starting the pipeline and the transport cost.
//
// The worker's own turn tracking observer reports each turn starting and
// ending. A UserBotLatency observer reports the latency, and a StartupTiming
// observer reports the startup costs.
//
//	DEEPGRAM_API_KEY=… CARTESIA_API_KEY=… OPENAI_API_KEY=… \
//	  go run ./examples/turn-management/turn-management-turn-tracking-observer
//
// Then open http://localhost:7860, connect, and talk to the bot.
package main

import (
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/provider/cartesia"
	"github.com/gojargo/jargo/provider/deepgram"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/runner"
	"github.com/gojargo/jargo/service/llm"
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

const systemInstruction = "You are a helpful assistant in a voice conversation. Your " +
	"responses will be spoken aloud, so avoid emojis, bullet points, or other " +
	"formatting that can't be spoken. Respond to what the user said in a " +
	"creative, helpful, and brief way."

// sleep waits for d, or until ctx is done.
func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// getCurrentWeather gets the current weather.
func getCurrentWeather(ctx context.Context, params llm.FunctionCallParams) error {
	sleep(ctx, 250*time.Millisecond)
	return params.Result(ctx, `{"conditions": "nice", "temperature": "75"}`, nil)
}

// getRestaurantRecommendation gets a restaurant recommendation.
func getRestaurantRecommendation(ctx context.Context, params llm.FunctionCallParams) error {
	sleep(ctx, 100*time.Millisecond)
	return params.Result(ctx, `{"name": "The Golden Dragon"}`, nil)
}

// tools describes the functions to the LLM, each carrying its own handler.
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

// seconds formats a duration as seconds with the given number of decimals.
func seconds(d time.Duration, decimals int) string {
	return fmt.Sprintf("%.*fs", decimals, d.Seconds())
}

// logLatency logs the latency of each turn, where it went, and how long the
// bot took to first speak after the client connected.
func logLatency(latency *observers.UserBotLatency) {
	event.On(&latency.Registry, observers.EventFirstBotSpeechLatency,
		func(_ context.Context, d time.Duration) {
			slog.Info("First bot speech: " + seconds(d, 3) + " after client connected")
		})

	event.On(&latency.Registry, observers.EventLatencyMeasured,
		func(_ context.Context, d time.Duration) {
			slog.Info("⏱️ User-to-bot latency: " + seconds(d, 3))
		})

	event.On(&latency.Registry, observers.EventLatencyBreakdown,
		func(_ context.Context, b observers.LatencyBreakdown) {
			// Each line is one part of the turn, in the order it happened, and
			// the lines sum to the latency EventLatencyMeasured reports. A
			// "config:" owner means the time is governed by a setting rather
			// than by how fast a service answered.
			for _, line := range b.TurnContributionLines(false) {
				slog.Info("  " + line)
			}
		})
}

// logStartup logs what starting the pipeline and the transport cost.
func logStartup(startup *observers.StartupTiming) {
	event.On(&startup.Registry, observers.EventStartupTimingReport,
		func(_ context.Context, r observers.StartupTimingReport) {
			// Getting ready runs concurrently, so the longest piece of work is
			// what the phase cost. The StartFrame then reaches processors one
			// at a time, so what each spends on it adds up.
			slog.Info("Total startup: " + seconds(r.TotalDuration, 3))

			// Every processor is set up, so listing them all gives the
			// pipeline it ran against, which is what the phase totals below
			// are spread over.
			slog.Info("  Setup (concurrent): " + seconds(r.SetupPhase, 3))
			for _, timing := range r.ProcessorTimings {
				slog.Info("    " + timing.ProcessorName + ": " + seconds(timing.SetupDuration, 3))
			}

			slog.Info("  Start (sequential): " + seconds(r.StartPhase, 3))
			for _, timing := range r.ProcessorTimings {
				if timing.StartDuration >= time.Millisecond {
					slog.Info("    " + timing.ProcessorName + ": " + seconds(timing.StartDuration, 3))
				}
			}
		})

	event.On(&startup.Registry, observers.EventTransportTimingReport,
		func(_ context.Context, r observers.TransportTimingReport) {
			if r.BotConnected != nil {
				slog.Info("Bot connected: " + seconds(*r.BotConnected, 3))
			}
			slog.Info("Client connected: " + seconds(r.ClientConnected, 3))
		})
}

// logTurns logs each turn starting and ending, as the worker's turn tracking
// observer reports them.
func logTurns(tracker *observers.TurnTracking) {
	event.On(&tracker.Registry, observers.EventTurnStarted, func(_ context.Context, turn int) {
		slog.Info(fmt.Sprintf("🔄 Turn %d started", turn))
	})

	tracker.Add(observers.EventTurnEnded, func(_ context.Context, _ any, args ...any) {
		turn, _ := args[0].(int)
		d, _ := args[1].(time.Duration)
		interrupted, _ := args[2].(bool)
		if interrupted {
			slog.Info(fmt.Sprintf("🔄 Turn %d interrupted after %s", turn, seconds(d, 2)))
		} else {
			slog.Info(fmt.Sprintf("🏁 Turn %d completed in %s", turn, seconds(d, 2)))
		}
	})
}

func runBot(ctx context.Context, t transport.Transport, args runner.Arguments) error {
	slog.Info("Starting bot")

	stt := deepgram.NewSTT(deepgram.Config{APIKey: os.Getenv("DEEPGRAM_API_KEY")})

	tts := cartesia.NewTTS(cartesia.Config{
		APIKey:  os.Getenv("CARTESIA_API_KEY"),
		VoiceID: "86e30c1d-714b-4074-a1f2-1cb6b552fb49",
	})

	model := chat.NewLLM(chat.LLMConfig{APIKey: os.Getenv("OPENAI_API_KEY")})
	model.SetSystemInstruction(systemInstruction)

	convo := frames.NewLLMContext("")
	convo.SetTools(tools())

	silero, err := vad.NewSilero()
	if err != nil {
		return err
	}
	agg := aggregators.New(convo,
		aggregators.WithVAD(aggregators.VADConfig{Analyzer: silero}),
		aggregators.WithTurns(turns.Config{
			Strategies: turns.FilterIncompleteUserTurnStrategies(nil, llm.UserTurnCompletionConfig{}),
		}),
	)

	p := pipeline.New(
		t.Input(), // Transport user input
		stt,
		agg.User(),      // User responses
		model,           // LLM
		tts,             // TTS
		t.Output(),      // Transport bot output
		agg.Assistant(), // Assistant spoken responses
	)

	latency := observers.NewUserBotLatency(observers.LatencyConfig{})
	startup := observers.NewStartupTiming(observers.StartupTimingConfig{})

	worker := pipeline.NewWorker(p, pipeline.WorkerConfig{
		IdleTimeout:             args.Base().PipelineIdleTimeout,
		Observers:               []processor.Observer{latency, startup},
		ProcessorUnusablePolicy: pipeline.UnusableEnd,
	})

	handleSigint := args.Base().HandleSigint
	r := workers.NewRunner(workers.RunnerConfig{HandleInterrupt: &handleSigint})
	r.AddWorkers(ctx, worker)

	logLatency(latency)
	logStartup(startup)
	if tracker := worker.TurnTracking(); tracker != nil {
		logTurns(tracker)
	}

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
