// Package realtime is Meta's Muse Realtime Voice speech-to-speech service.
//
// Muse Realtime Voice runs the whole voice loop on Meta's side: turn
// detection, speech recognition, the model and speech synthesis, over a
// WebSocket. Its events are described in the protocol package.
//
// The service replaces speech-to-text, the LLM and text-to-speech in a
// pipeline: the user's audio goes to Muse Realtime Voice and the bot's audio
// comes back, with transcripts of both. Place it between the user and the
// assistant aggregators of one shared conversation, and queue an
// frames.LLMRunFrame to start the conversation: the first conversation frame
// opens the session, and user audio before then is dropped. The bot speaks
// first when the conversation ends with a user turn or a developer message,
// and otherwise waits for the user.
//
// A session keeps the configuration it opens with: the system instruction (or
// DefaultInstructions, since a session needs some), the conversation's
// functions and, as preseeded history, the conversation's turns. The
// delegation backend answers only a user turn that is new in the session, so
// when a restored conversation's last turn is the user's, that turn cannot be
// delegated: the voice model answers it on its own, or says it could not. The
// service opens a new session, with the conversation so far preseeded, when
// the instructions, functions or settings change, and when the server ends a
// session.
//
// The voice model does not call functions itself: it hands requests that need
// tools or reasoning to a backend, selected with Config.Delegation:
//
//   - *ResponsesDelegation: Meta hosts the backend model. Its function calls
//     run here, with the handlers registered for the conversation's functions;
//     their results go back to the backend, and the voice model speaks its
//     answer.
//   - *ClientDelegation: a llmworker.BackendWorker running any LLM service is
//     the backend, with its own context and tools. The voice model does not
//     share its conversation with the backend, so the service sends the
//     transcript since the previous delegation with each request. The backend
//     keeps working when the user interrupts.
//   - nil: Meta's backend on the server's default model, for the
//     conversation's functions. With no functions, the session has no
//     delegation.
//   - NoDelegation: the voice model answers everything itself, and the
//     conversation's functions are not used.
//
// The voice model delegates the requests its delegation instructions say the
// backend handles: set them with Settings.DelegationInstructions, or leave
// them to the server, which writes them from the functions with Responses
// delegation and uses a general default with client delegation.
//
// The server drops a session that receives nothing for about two minutes, so
// after 30 seconds with no user audio (input paused, say) the service sends
// silence in real time until the user's audio resumes.
//
// With native_vad turn detection (the default), the server detects turns and
// handles barge-in itself, so the pipeline needs no VAD analyzer. The server
// trims an interrupted reply in its conversation on its own.
//
// The model answers from the server's own conversation, so the service applies
// a frames.LLMMessagesAppendFrame, a frames.LLMMessagesUpdateFrame or a
// frames.LLMMessagesTransformFrame there as well as to the conversation. Muse
// Realtime Voice only adds to the end of a session's conversation, and takes
// system and developer messages there, as developer instructions. It takes the
// user's turns as speech and no user or assistant text. So an edit that adds a
// user or an assistant message, removes a message or adds one anywhere but the
// end changes the local conversation only, with a warning, and reaches the
// server with the next session's preseeded history. A later LLMRunFrame starts
// no reply.
//
// A rejected API key or session is a permanent error. A session that fails to
// open, or that the server closes right after opening, is retried with
// backoff, and the service gives up, with a permanent error, after three
// failures in a row.
package realtime

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/meta/realtime/protocol"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/workers/llmworker"
)

const (
	// DefaultURL is the Muse Realtime Voice WebSocket endpoint.
	DefaultURL = "wss://api.meta.ai/v1/voice/realtime"
	// DefaultModel is the voice model a session runs when none is set.
	DefaultModel = "muse-realtime-voice-1.0"
	// DefaultInstructions are the instructions a session gets when none are
	// set: the server replies, and takes preseeded history, only in a session
	// that has instructions.
	DefaultInstructions = "You are a helpful, friendly voice assistant. Keep replies brief and natural."
	// BackendAttachTimeout is how long a client delegation waits for the
	// session with the backend to open.
	BackendAttachTimeout = 5 * time.Second
	// DefaultDelegationTimeout is how long a client delegation may take before
	// it is abandoned, when ClientDelegation.Timeout is zero.
	DefaultDelegationTimeout = 120 * time.Second
)

// EventDelegationCreated fires with the *protocol.ConversationDelegationCreatedEvent
// when the voice model hands a request off, in either delegation mode.
//
//	event.On(svc.Events(), realtime.EventDelegationCreated,
//	    func(ctx context.Context, ev *protocol.ConversationDelegationCreatedEvent) { … })
const EventDelegationCreated = "on_delegation_created"

const (
	// handshakeTimeout is how long to wait for session.created once the
	// handshake is sent.
	handshakeTimeout = 30 * time.Second
	// A session that fails to open, or closes sooner than the tracker's stable
	// duration after opening, is retried after a backoff that doubles each
	// time, and the service gives up after the tracker's three failures in a
	// row. A session that closes after running for longer (one that reached
	// its time limit, say) is replaced at once.
	retryMinWait = time.Second
	retryMaxWait = 4 * time.Second
	// The user's audio that arrives while a session opens is held and sent at
	// once when it opens, up to this much of the latest audio: the server
	// closes a session whose audio arrives much faster than real time.
	pendingAudioBytes = protocol.SampleRate * 2 // one second
	maxAppendBytes    = 16384
	// The server drops a client that sends nothing for about two minutes,
	// without a close frame. When no user audio has been sent for this long,
	// silence goes instead, in real time, until the user's audio resumes.
	idleSilenceAfter = 30 * time.Second
	silenceChunk     = 100 * time.Millisecond
	// maxItemTokens is the budget a backend's output is split against: one
	// conversation item takes 1,024 tokens of text, and what counts them is an
	// estimate.
	maxItemTokens = 900
	// readLimit bounds one message from the server.
	readLimit = 16 << 20
	// maxCancelEventIDs is how many response.cancel events are remembered.
	maxCancelEventIDs = 8
	// noDetails stands in for the details an error event leaves out.
	noDetails = "no details"
)

// The turn detection modes.
const (
	// TurnDetectionNativeVAD has the server detect the end of the user's turn
	// and reply on its own; its speech events drive the pipeline's user-turn
	// frames, so the pipeline needs no VAD analyzer.
	TurnDetectionNativeVAD = protocol.VADNative
	// TurnDetectionManualEndpointing has the pipeline's turn strategies end
	// turns, from a VAD analyzer on the user aggregator: each
	// UserStoppedSpeakingFrame commits the user's audio and asks for a reply
	// once the server has transcribed the turn. A turn in which the server
	// heard no speech is not committed, and gets no reply.
	TurnDetectionManualEndpointing = protocol.VADManualEndpointing
)

// sessionFields are the settings that shape the session, which a change
// replaces.
var sessionFields = []string{ //nolint:gochecknoglobals // a constant list
	"model", "system_instruction", "max_tokens", "voice", "endpointing_delay_ms",
	"delegation_instructions", "extensions",
}

// Settings are the service's runtime-updatable settings.
//
// A Muse Realtime Voice session keeps the configuration it opened with, so
// changing any of these, or Model, SystemInstruction or MaxTokens, opens a new
// session with the conversation so far preseeded into it.
type Settings struct {
	settings.LLM
	// Voice is the output voice, by its ID in the voice list in the docs, for
	// example "rain". Cleared uses the server's default voice.
	Voice settings.Opt[string] `settings:"voice"`
	// EndpointingDelayMs is how long the server waits after the user stops
	// speaking before it ends the turn: 200, 400, 600, 800, 1000 or 1500.
	// native_vad turn detection only. Cleared uses the server's default.
	EndpointingDelayMs settings.Opt[int] `settings:"endpointing_delay_ms"`
	// DelegationInstructions say what the backend can do, which tells the voice
	// model which requests to hand off and which to answer itself. The API
	// documents this format, one line per capability:
	//
	//	## Delegated Backend Capabilities
	//
	//	The backend can use these tools:
	//	- `get_weather`: Get the current weather for a city.
	//
	// Cleared leaves them to the server: with Responses delegation it writes
	// them from the functions' names and descriptions, and with client
	// delegation, which cannot show it the backend's tools, it uses a general
	// default that leans toward delegating. Unused when the session has no
	// delegation.
	DelegationInstructions settings.Opt[string] `settings:"delegation_instructions"`
}

// Delegation is where the voice model's delegated work runs: a
// *ResponsesDelegation, a *ClientDelegation or NoDelegation.
type Delegation interface{ isDelegation() }

// ResponsesDelegation has Meta host the backend model the voice model
// delegates to.
//
// The backend calls the functions in the pipeline's conversation, which run
// here with the handlers registered for them, and the voice model speaks its
// answer. A field left unset leaves the choice to the server.
type ResponsesDelegation struct {
	// Model is the backend model, for example "muse-ember-1.1". Empty uses the
	// server's default, which can change. The server calls it with the
	// service's key, which needs access to it.
	Model string
	// Instructions are the backend model's instructions.
	Instructions string
	// ReasoningEffort is the backend model's reasoning effort, for example
	// "low".
	ReasoningEffort string
	// WebSearch lets the backend also answer from the web, with the server's
	// built-in web search, which it runs itself.
	WebSearch bool
	// ParallelToolCalls says whether the backend may call several functions at
	// once.
	ParallelToolCalls *bool
	// MaxToolCallsPerAnswer is the most function calls one delegation makes.
	MaxToolCallsPerAnswer *int
}

// ClientDelegation makes a worker of this application the backend the voice
// model delegates to.
//
// The server names no task when the voice model hands a request off: each
// delegation is put to the backend as a message carrying the conversation's
// transcript since the previous delegation, and the backend works out the
// request from it. The service attaches to the backend for each session and
// takes delegations one at a time: the next waits until the backend reports it
// has nothing left to do, since they share one backend conversation.
//
// What comes back goes to the voice model according to each output's
// PrefersSpoken flag: what the backend wants heard is the delegation's result,
// for the voice model to tell the user, and the rest is a developer
// instruction, which the voice model keeps in mind without speaking.
//
// The server cannot see the backend's tools, so list what the backend can do
// in Settings.DelegationInstructions.
type ClientDelegation struct {
	// Backend is the worker that runs delegated work, normally a
	// llmworker.BackendWorker wrapping any LLM service. It is added as a child
	// of the pipeline worker at setup, so the pipeline must run under a
	// workers.Runner. Leave it nil to name a backend registered elsewhere (in
	// the app, or in another process on a shared bus) with BackendName.
	Backend *llmworker.BackendWorker
	// BackendName names the backend worker when Backend is nil.
	BackendName string
	// Timeout is how long a delegation may take before it is abandoned. Zero
	// uses DefaultDelegationTimeout.
	Timeout time.Duration
}

// NoDelegation turns delegation off: the voice model answers everything itself,
// and the conversation's functions are not used.
type NoDelegation struct{}

func (*ResponsesDelegation) isDelegation() {}
func (*ClientDelegation) isDelegation()    {}
func (NoDelegation) isDelegation()         {}

// backendName is the name of the worker the delegation attaches to.
func (c *ClientDelegation) backendName() string {
	if c.Backend != nil {
		return c.Backend.Name()
	}
	return c.BackendName
}

// timeout is how long a delegation may take.
func (c *ClientDelegation) timeout() time.Duration {
	if c.Timeout > 0 {
		return c.Timeout
	}
	return DefaultDelegationTimeout
}

// Config configures the Muse Realtime Voice service.
type Config struct {
	// APIKey is the Meta Model API key. It goes in the handshake's
	// authorization.access_token in its bare LLM|<app>|<secret> form, as the API
	// documents it; a leading "Bearer " is stripped. Required.
	APIKey string `validate:"required"`
	// URL is the WebSocket endpoint. Empty uses DefaultURL.
	URL string
	// Settings are runtime-updatable settings overriding the defaults.
	Settings *Settings
	// Delegation is where the voice model's delegated work runs. Nil is Meta's
	// backend on the server's default model, for the conversation's functions;
	// NoDelegation turns delegation off.
	Delegation Delegation
	// TurnDetection is who ends the user's turns, fixed for the service's life
	// since it decides how the pipeline is built: TurnDetectionNativeVAD or
	// TurnDetectionManualEndpointing. Empty is TurnDetectionNativeVAD.
	TurnDetection string
	// StartAudioPaused starts with the user's audio not sent to the server.
	StartAudioPaused bool
}

// Validate reports whether the configuration is usable: the API key is set,
// the turn detection is known, and the settings' values are ones the server
// takes.
func (c Config) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.TurnDetection != "" && c.TurnDetection != TurnDetectionNativeVAD &&
		c.TurnDetection != TurnDetectionManualEndpointing {
		return fmt.Errorf("%w: turn_detection must be %q or %q, not %q", errInvalidSettings,
			TurnDetectionNativeVAD, TurnDetectionManualEndpointing, c.TurnDetection)
	}
	_, err := newSettings(c)
	return err
}

// errInvalidSettings is a value the server would refuse.
var errInvalidSettings = errors.New("meta realtime: invalid settings")

// newSettings is the starting state: the defaults, with the configured
// settings applied over them, checked.
func newSettings(cfg Config) (*Settings, error) {
	s := &Settings{}
	s.Model = settings.Set(DefaultModel)
	s.SystemInstruction = settings.Cleared[string]()
	s.Temperature = settings.Cleared[float64]()
	s.MaxTokens = settings.Cleared[int]()
	s.TopP = settings.Cleared[float64]()
	s.TopK = settings.Cleared[int]()
	s.FrequencyPenalty = settings.Cleared[float64]()
	s.PresencePenalty = settings.Cleared[float64]()
	s.Seed = settings.Cleared[int]()
	s.FilterIncompleteUserTurns = settings.Set(false)    //nolint:staticcheck // the store holds the deprecated setting
	s.UserTurnCompletionConfig = settings.Cleared[any]() //nolint:staticcheck // the store holds the deprecated setting
	s.Voice = settings.Cleared[string]()
	s.EndpointingDelayMs = settings.Cleared[int]()
	s.DelegationInstructions = settings.Cleared[string]()
	if cfg.Settings != nil {
		if _, err := settings.Apply(s, cfg.Settings); err != nil {
			return nil, err
		}
	}
	if err := validateSettings(s); err != nil {
		return nil, err
	}
	return s, nil
}

// validateSettings checks the given values of a settings value, or a delta,
// that the server would refuse.
func validateSettings(delta any) error {
	var (
		llm  *settings.LLM
		meta *Settings
	)
	switch d := delta.(type) {
	case *Settings:
		meta, llm = d, &d.LLM
	case *settings.LLM:
		llm = d
	default:
		return nil
	}
	if meta != nil {
		if delay, ok := meta.EndpointingDelayMs.Value(); ok && !slices.Contains(protocol.EndpointingDelaysMs, delay) {
			return fmt.Errorf("%w: endpointing_delay_ms must be one of %v, not %d",
				errInvalidSettings, protocol.EndpointingDelaysMs, delay)
		}
		if instructions, ok := meta.DelegationInstructions.Value(); ok &&
			len(instructions) > protocol.MaxDelegationInstructionsChars {
			return fmt.Errorf("%w: delegation_instructions is limited to %d characters, not %d",
				errInvalidSettings, protocol.MaxDelegationInstructionsChars, len(instructions))
		}
	}
	if instruction, ok := llm.SystemInstruction.Value(); ok && len(instruction) > protocol.MaxInstructionsChars {
		return fmt.Errorf("%w: system_instruction is limited to %d characters, not %d",
			errInvalidSettings, protocol.MaxInstructionsChars, len(instruction))
	}
	return nil
}

// bareKey is the API key without a leading "Bearer ": the handshake takes the
// key itself.
func bareKey(apiKey string) string {
	key := strings.TrimSpace(apiKey)
	if len(key) >= 7 && strings.EqualFold(key[:7], "bearer ") {
		key = strings.TrimSpace(key[7:])
	}
	return key
}
