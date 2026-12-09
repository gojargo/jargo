// Command twiliobot is a telephony voice agent built on jargo: a Twilio phone
// call streams audio over a WebSocket (μ-law 8 kHz), an STT service transcribes
// it, an LLM reasons over it, a TTS service speaks the reply, and the audio goes
// back to the caller. A user-idle watchdog re-engages a silent caller and hangs
// up after a few unanswered nudges.
//
// Point a Twilio number's Voice webhook at https://<host>/twiml (use ngrok in
// development). Twilio fetches the TwiML, which opens a bidirectional media
// stream to wss://<host>/ws. Set DEEPGRAM_API_KEY, ANTHROPIC_API_KEY and
// ELEVENLABS_API_KEY; set TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN to let the
// bot hang the call up itself.
//
// jargo reads no environment variables; this app sources and validates config.
package main

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/aggregators"
	"github.com/gojargo/jargo/processor/turns"
	"github.com/gojargo/jargo/provider/anthropic"
	"github.com/gojargo/jargo/provider/deepgram"
	"github.com/gojargo/jargo/provider/elevenlabs"
	"github.com/gojargo/jargo/runner"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/twilio"
	"github.com/gojargo/jargo/workers"
	"github.com/spf13/viper"
)

// pipelineSampleRate is the rate the pipeline runs at. Twilio streams 8 kHz
// μ-law and always will, but the serializer converts at each edge, so the
// transcriber hears 16 kHz and the voice is asked for 16 kHz rather than both
// working at telephone bandwidth.
const pipelineSampleRate = 16000

const systemPrompt = "You are a friendly voice assistant on a phone call. Keep " +
	"your replies short, warm and conversational, in one or two sentences."

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	v := loadConfig()

	http.HandleFunc("/twiml", func(w http.ResponseWriter, r *http.Request) { handleTwiML(w, r, v) })
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) { handleStream(w, r, v) })

	addr := v.GetString("addr")
	slog.Info("jargo twiliobot listening", "addr", addr, "twiml", "POST /twiml", "stream", "GET /ws")
	return http.ListenAndServe(addr, nil)
}

func loadConfig() *viper.Viper {
	v := viper.New()
	v.AutomaticEnv()
	v.SetDefault("addr", ":8080")
	v.SetDefault("idle_timeout_secs", 10)
	v.SetDefault("idle_max_retries", 3)
	return v
}

// handleTwiML returns the TwiML that opens a bidirectional media stream back to
// this server. <Connect><Stream> (not <Start><Stream>) is required so the bot
// can send audio to the caller, not only receive it.
func handleTwiML(w http.ResponseWriter, r *http.Request, v *viper.Viper) {
	host := v.GetString("public_host")
	if host == "" {
		host = r.Host
	}
	// The Host header is the client's to set, so it is escaped before it goes
	// into the markup.
	twiml := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>`+
		`<Response><Connect><Stream url="wss://%s/ws"/></Connect></Response>`, html.EscapeString(host))
	w.Header().Set("Content-Type", "text/xml")
	if _, err := w.Write([]byte(twiml)); err != nil {
		slog.Error("write twiml", "err", err)
	}
}

func handleStream(w http.ResponseWriter, r *http.Request, v *viper.Viper) {
	params := wsserver.DefaultParams()
	params.AudioInSampleRate = pipelineSampleRate
	params.AudioOutSampleRate = pipelineSampleRate

	conn, err := wsserver.AcceptConn(w, r, params)
	if err != nil {
		slog.Error("accept websocket", "err", err)
		return
	}
	// Twilio's start message names the stream and the call the serializer is
	// built for.
	_, call, err := runner.ParseTelephonyWebSocket(r.Context(), &runner.WebSocketRunnerArguments{WebSocket: conn})
	if err != nil {
		slog.Error("read the start message", "err", err)
		_ = conn.CloseNow()
		return
	}
	// The bot hangs the call up itself only when it has the credentials to.
	hangUp := v.GetString("TWILIO_ACCOUNT_SID") != "" && v.GetString("TWILIO_AUTH_TOKEN") != ""
	ser, err := twilio.New(call.StreamID, twilio.Config{
		CallSID:    call.CallID,
		AccountSID: v.GetString("TWILIO_ACCOUNT_SID"),
		AuthToken:  v.GetString("TWILIO_AUTH_TOKEN"),
		AutoHangUp: &hangUp,
	})
	if err != nil {
		slog.Error("build the serializer", "err", err)
		_ = conn.CloseNow()
		return
	}
	runBot(wsserver.NewTransport(conn, ser, params), v)
}

// runBot builds and runs the STT -> LLM -> TTS pipeline for one call.
func runBot(t *wsserver.Transport, v *viper.Viper) {
	stt := deepgram.NewSTT(deepgram.Config{APIKey: v.GetString("DEEPGRAM_API_KEY")})
	llm := anthropic.NewLLM(anthropic.Config{APIKey: v.GetString("ANTHROPIC_API_KEY")})
	tts := elevenlabs.NewTTS(elevenlabs.Config{
		APIKey:     v.GetString("ELEVENLABS_API_KEY"),
		SampleRate: pipelineSampleRate,
	})

	convo := frames.NewLLMContext(systemPrompt)
	// The user aggregator takes the turns: its default strategies start a turn on
	// the Silero VAD it runs and end it with the Smart Turn v3 model. Both need
	// the ONNX runtime (set JARGO_ONNXRUNTIME_LIB).
	agg := aggregators.New(convo, aggregators.WithTurns(idleConfig(v)))
	procs := []processor.Processor{t.Input(), stt}
	procs = append(procs,
		agg.User(),
		llm,
		tts,
		t.Output(),
		agg.Assistant(),
	)

	task := pipeline.NewWorker(pipeline.New(procs...), pipeline.WorkerConfig{
		Params: pipeline.Params{
			AudioInSampleRate:  pipelineSampleRate,
			AudioOutSampleRate: pipelineSampleRate,
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-t.Done() // the caller hung up or the socket closed
		cancel()
	}()

	task.QueueFrame(frames.NewTextFrame("Hello! Thanks for calling. How can I help you today?"))

	slog.Info("twiliobot pipeline started")
	if err := task.Run(ctx, workers.Params{}); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("twiliobot pipeline ended", "err", err)
	}
	slog.Info("twiliobot pipeline stopped")
}

// idleConfig keeps the default turn strategies and adds an idle watchdog. The
// idle callback re-engages a quiet caller and, after idle_max_retries unanswered
// nudges, ends the call (which auto-hangs-up via the Twilio serializer); both
// the nudge and the EndFrame go downstream toward the TTS and output.
func idleConfig(v *viper.Viper) turns.Config {
	maxRetries := v.GetInt("idle_max_retries")
	timeoutSecs := v.GetInt("idle_timeout_secs")
	if timeoutSecs <= 0 {
		timeoutSecs = 10
	}
	var retries atomic.Int64

	return turns.Config{
		IdleTimeout: time.Duration(timeoutSecs) * time.Second,
		OnIdle: func(ctx context.Context, c *turns.UserIdleController) error {
			n := int(retries.Add(1))
			if maxRetries > 0 && n >= maxRetries {
				slog.Info("caller idle: ending call", "retry", n)
				return c.Push(ctx, frames.NewEndFrame(), processor.Downstream)
			}
			slog.Info("caller idle: nudging", "retry", n)
			return c.Push(ctx, frames.NewTTSSpeakFrame("Are you still there?"), processor.Downstream)
		},
	}
}
