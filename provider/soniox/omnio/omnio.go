// Package omnio is a speech-to-speech service built on Soniox Omnio, over the
// Interactions WebSocket API.
//
// Omnio listens, decides when to speak, speaks, calls tools and handles being
// talked over by itself. The pipeline streams the user's audio in and plays
// Omnio's outputs out; there is no client-side turn detection, STT or TTS. Omnio
// hears the user's audio itself, so the pipeline needs no VAD:
//
//	transport.Input() → user aggregator → omnio.Service
//	→ transport.Output() → assistant aggregator
//
// The interaction starts on the first LLMContextFrame, so queue an LLMRunFrame
// when the client connects; input audio before then is dropped.
//
// The first words Omnio hears of the user propose the start of a user turn,
// and go up the pipeline as interim transcriptions. The user input that follows
// proposes its end, with the transcript. Typed text is heard and taken in the
// same way, but text sent from the context, which already holds it, proposes no
// turn. Omnio may hear words it never takes as input, such as a backchannel
// while it speaks; it then clears what it heard, and that closes the turn. A
// turn still open when Omnio's next output starts is closed then. The user
// aggregator resolves the proposals with the external turn strategies the
// service recommends in its metadata: no interruptions, and a turn ends on
// Omnio's proposal without waiting for a transcript, since one that Omnio
// dropped has none. Omnio decides when the user's turn ends and when it stops
// talking for the user, so do not add user mute strategies or turn
// interruptions on.
//
// The user talking over Omnio does not cancel function calls: Omnio cancels a
// call only when it times out or the interaction ends. An InterruptionFrame the
// app pushes cancels calls registered with cancel-on-interruption.
//
// Typed text, an RTVI client's included, and appended user messages need
// TypingEnabled, and appended system or developer messages
// SystemEventsEnabled; Omnio rejects them otherwise.
package omnio

import (
	"time"

	"github.com/gojargo/jargo/internal/validate"
)

// The events the service raises, beside every processor's.
const (
	// EventInteractionReady fires with the interaction ID when the interaction
	// starts.
	//
	//	event.On(svc.Events(), omnio.EventInteractionReady,
	//	    func(ctx context.Context, interactionID string) { … })
	EventInteractionReady = "on_interaction_ready"
	// EventInteractionEnded fires with the reason and message when the
	// interaction ends.
	//
	//	event.On(svc.Events(), omnio.EventInteractionEnded,
	//	    func(ctx context.Context, ended omnio.InteractionEnded) { … })
	EventInteractionEnded = "on_interaction_ended"
	// EventAgentOutputStart fires with the output's index when Omnio starts an
	// output; an app that reports playback itself tracks outputs by it.
	//
	//	event.On(svc.Events(), omnio.EventAgentOutputStart,
	//	    func(ctx context.Context, outputIndex int) { … })
	EventAgentOutputStart = "on_agent_output_start"
)

// InteractionEnded is what EventInteractionEnded carries.
type InteractionEnded struct {
	// Reason is why the interaction ended.
	Reason string
	// Message is the details, when there are any.
	Message string
}

const (
	// DefaultModel is the interaction model used when none is set.
	DefaultModel = "omnio-v1-preview"
	// DefaultVoice is the voice used when none is set.
	DefaultVoice = "Emma"
	// DefaultBaseURL is the Interactions WebSocket URL.
	DefaultBaseURL = "wss://interactions-rt.soniox.com/v1/interactions-websocket"
	// DefaultPlayoutDelay is the delay assumed between the output transport and
	// the listener's ear.
	DefaultPlayoutDelay = 300 * time.Millisecond

	// audioFormat is the encoding of the audio both ways.
	audioFormat = "pcm_s16le"
	// maxAudioMessageBytes bounds one binary audio message.
	maxAudioMessageBytes = 65536
	// readLimit bounds one server message.
	readLimit = 1 << 24
)

// stopTimeout bounds the wait for interaction_ended once stop is sent.
const stopTimeout = 3 * time.Second

// Config configures the Omnio service.
type Config struct {
	// APIKey is the Soniox API key. Required.
	APIKey string `validate:"required"`
	// BaseURL is the Interactions WebSocket URL; empty uses DefaultBaseURL.
	BaseURL string
	// Settings are the interaction settings, sent in create. A field left not
	// given takes its default.
	Settings *Settings
	// PlayoutDelay is how long audio takes from the output transport to the
	// listener's ear. It is subtracted from the position reports the service
	// makes itself. Nil uses DefaultPlayoutDelay.
	PlayoutDelay *time.Duration
	// AutoPlaybackReports has the service report how much of each output the
	// listener heard, from a clock it starts when the output transport starts
	// speaking. When false, the app reports with SonioxOmnioPlaybackFrame; an
	// output the app never reports done keeps Omnio's turn open and holds its
	// next output back. Nil means true.
	AutoPlaybackReports *bool
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }
