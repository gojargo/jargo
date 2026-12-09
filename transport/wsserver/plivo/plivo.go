// Package plivo is the wsserver.Serializer for Plivo Audio Streaming. Plivo
// streams call audio as base64 μ-law 8 kHz mono in JSON text messages; this
// serializer converts those to and from jargo audio frames, emits a "clearAudio"
// message on barge-in, and optionally hangs the call up over Plivo's REST API
// when the pipeline ends.
package plivo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport/wsserver"
)

// Serializer implements wsserver.Serializer.
var _ wsserver.Serializer = (*Serializer)(nil)

// sampleRate is the rate Plivo streams at, both ways, unless the configuration
// names another.
const sampleRate = 8000

const hangupURL = "https://api.plivo.com/v1/Account/%s/Call/%s/"

// Config configures the Plivo serializer.
type Config struct {
	// AuthID and AuthToken authorize the REST hang-up call. They are only needed
	// unless AutoHangUp is turned off.
	AuthID    string
	AuthToken string
	// AutoHangUp ends the Plivo call over the REST API when the pipeline sends an
	// EndFrame or CancelFrame.
	//
	// Nil, the default, ends it. A pipeline that has finished leaves the caller
	// listening to silence, and the leg billing, until something hangs up. Set
	// it to false for a bot that is one step of a longer call the provider goes
	// on to route elsewhere.
	AutoHangUp *bool
	// HTTPClient is used for the hang-up request; nil uses http.DefaultClient.
	HTTPClient *http.Client
	// Audio configures the conversion between Plivo's 8 kHz μ-law wire audio and
	// the rate the pipeline runs at. The zero value converts to and from
	// whatever the StartFrame carries, so the pipeline is free to run at a rate
	// its services are happier with than 8 kHz.
	Audio wsserver.AudioConfig
}

// ErrHangUpCredentials reports a configuration that is to hang the call up but
// has nothing to authorize it with.
var ErrHangUpCredentials = errors.New("plivo: AutoHangUp is on but credentials are missing")

// autoHangUp reports whether the call is ended when the pipeline finishes, which
// it is unless the configuration says otherwise.
func (c Config) autoHangUp() bool { return c.AutoHangUp == nil || *c.AutoHangUp }

// Validate reports whether the configuration is usable. A serializer that is to
// hang the call up needs the credentials to do it, so a missing one is refused
// when the pipeline starts rather than discovered later as a call that never
// ended.
//
// The call id is not checked: it is learned from Plivo's own "start" message, so
// there is nothing to check until the call is under way.
func (c Config) Validate() error {
	if !c.autoHangUp() {
		return nil
	}
	var missing []string
	if c.AuthID == "" {
		missing = append(missing, "AuthID")
	}
	if c.AuthToken == "" {
		missing = append(missing, "AuthToken")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s", ErrHangUpCredentials, strings.Join(missing, ", "))
	}
	return nil
}

// Serializer implements wsserver.Serializer for Plivo. The stream and call IDs
// are learned from the inbound "start" message.
type Serializer struct {
	wsserver.BaseSerializer

	cfg   Config
	http  *http.Client
	codec *wsserver.Codec

	mu       sync.Mutex
	streamID string
	callID   string
	hungUp   bool
}

// New builds a Plivo serializer.
func New(cfg Config) *Serializer {
	h := cfg.HTTPClient
	if h == nil {
		h = http.DefaultClient
	}
	return &Serializer{cfg: cfg, http: h, codec: wsserver.NewCodec(cfg.Audio, sampleRate)}
}

// Setup learns the pipeline's sample rate, so the 8 kHz μ-law on the wire can be
// converted to it and back.
func (s *Serializer) Setup(st processor.Setup) error {
	if err := s.cfg.Validate(); err != nil {
		return err
	}
	s.codec.Setup(st)
	return nil
}

// AudioInSampleRate is the sample rate of the audio Plivo sends, which is
// converted to the pipeline's input rate.
func (s *Serializer) AudioInSampleRate() int { return s.codec.AudioInSampleRate() }

// AudioOutSampleRate is the sample rate of the audio sent to Plivo, which audio is
// converted to before it is encoded.
func (s *Serializer) AudioOutSampleRate() int { return s.codec.AudioOutSampleRate() }

// Close releases the resamplers.
func (s *Serializer) Close() { s.codec.Close() }

// Serialize converts an outbound frame to a Plivo message.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	switch fr := f.(type) {
	// Every kind of output audio is sent the same way, so match the family
	// rather than each concrete frame.
	case frames.OutputAudioFrame:
		return s.media(fr.AudioData())
	case *frames.InterruptionFrame:
		s.codec.ResetOut()
		return s.clear()
	case *frames.EndFrame, *frames.CancelFrame:
		s.hangup()
		return wsserver.Message{}, nil
	case frames.OutputTransportMessage:
		// An application message the pipeline addressed to the client. RTVI is
		// dropped here: it is the protocol a browser client speaks, and a
		// provider expecting its own control messages has no use for it.
		if s.ShouldIgnoreFrame(f) {
			return wsserver.Message{}, nil
		}
		return wsserver.TextMessage(json.Marshal(fr.TransportMessage()))
	default:
		return wsserver.Message{}, nil
	}
}

// Deserialize converts a Plivo message to a frame.
func (s *Serializer) Deserialize(data []byte) (frames.Frame, error) {
	var m inbound
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	switch m.Event {
	case "media":
		ulaw, err := base64.StdEncoding.DecodeString(m.Media.Payload)
		if err != nil {
			return nil, err
		}
		pcm, err := s.codec.Decode(ulaw, wsserver.EncodingULaw)
		if err != nil {
			return nil, err
		}
		if len(pcm) == 0 {
			// The conversion has nothing to emit yet; no audio, no frame.
			return nil, nil //nolint:nilnil // no audio to carry
		}
		return frames.NewInputAudioRawFrame(pcm, s.codec.SampleRate(), 1), nil
	case "start":
		s.mu.Lock()
		s.streamID = m.Start.StreamID
		s.callID = m.Start.CallID
		s.mu.Unlock()
		return nil, nil //nolint:nilnil // handshake message carries no frame
	case "dtmf":
		// Only a key on the keypad is a keypress: anything else the provider
		// sends is dropped rather than typed into the conversation.
		key := frames.KeypadEntry(m.DTMF.Digit)
		if !key.Valid() {
			slog.Warn("wsserver: ignoring a DTMF digit that is not a keypad key", "digit", m.DTMF.Digit)
			return nil, nil //nolint:nilnil // not a keypress
		}
		return frames.NewInputDTMFFrame(key), nil
	default: // connected, checkpoint, clearedAudio
		return nil, nil //nolint:nilnil // message carries no frame
	}
}

func (s *Serializer) media(a *frames.AudioRawData) (wsserver.Message, error) {
	s.mu.Lock()
	id := s.streamID
	s.mu.Unlock()
	if id == "" {
		return wsserver.Message{}, nil
	}
	ulaw, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingULaw)
	if err != nil {
		return wsserver.Message{}, err
	}
	if len(ulaw) == 0 {
		// The conversion has nothing to emit yet; no audio, no message.
		return wsserver.Message{}, nil
	}
	out := playAudio{Event: "playAudio", StreamID: id}
	out.Media.ContentType = "audio/x-mulaw"
	// The rate the payload is at, which is the wire's, not the pipeline's.
	out.Media.SampleRate = s.codec.AudioOutSampleRate()
	out.Media.Payload = base64.StdEncoding.EncodeToString(ulaw)
	return wsserver.TextMessage(json.Marshal(out))
}

func (s *Serializer) clear() (wsserver.Message, error) {
	s.mu.Lock()
	id := s.streamID
	s.mu.Unlock()
	if id == "" {
		return wsserver.Message{}, nil
	}
	return wsserver.TextMessage(json.Marshal(clearAudio{Event: "clearAudio", StreamID: id}))
}

// hangUpTimeout bounds the hang-up request. The tests shorten it.
var hangUpTimeout = wsserver.HangUpTimeout //nolint:gochecknoglobals // shortened by the tests

// hangup ends the call once, the first time a frame ending the run is
// serialized.
func (s *Serializer) hangup() {
	if !s.cfg.autoHangUp() {
		return
	}
	s.mu.Lock()
	ready := !s.hungUp && s.callID != "" && s.cfg.AuthID != "" && s.cfg.AuthToken != ""
	if ready {
		s.hungUp = true
	}
	callID := s.callID
	s.mu.Unlock()
	if !ready {
		return
	}
	s.hangUpCall(callID)
}

// hangUpCall ends the call over Plivo's REST API by deleting it. It runs inline,
// so the frame ending the run goes no further until the call is over, and within
// hangUpTimeout, so an API that never answers cannot hold the run open for good.
// A failure is logged rather than returned: the run is ending either way.
func (s *Serializer) hangUpCall(callID string) {
	ctx, cancel := context.WithTimeout(context.Background(), hangUpTimeout)
	defer cancel()

	endpoint := fmt.Sprintf(hangupURL, s.cfg.AuthID, callID)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		slog.Error("plivo: failed to hang up call", "err", err)
		return
	}
	req.SetBasicAuth(s.cfg.AuthID, s.cfg.AuthToken)
	// The request waits off the loop, so the rest of the session runs while the
	// provider answers.
	var resp *http.Response
	tasks.Await(func() { resp, err = s.http.Do(req) }) //nolint:bodyclose // closed below, outside the closure
	if err != nil {
		slog.Error("plivo: failed to hang up call", "err", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusNoContent:
		slog.Debug("plivo: terminated call", "call_id", callID)
	case http.StatusNotFound:
		slog.Debug("plivo: call already terminated", "call_id", callID)
	default:
		var text []byte
		tasks.Await(func() { text, _ = io.ReadAll(io.LimitReader(resp.Body, wsserver.HangUpErrorBodyLimit)) })
		slog.Error("plivo: failed to terminate call",
			"call_id", callID, "status", resp.StatusCode, "response", string(text))
	}
}

// The JSON field names below are Plivo's wire protocol (camelCase), so the
// snake_case house style does not apply.

type playAudio struct {
	Event string `json:"event"`
	Media struct {
		ContentType string `json:"contentType"` //nolint:tagliatelle // Plivo wire field
		SampleRate  int    `json:"sampleRate"`  //nolint:tagliatelle // Plivo wire field
		Payload     string `json:"payload"`
	} `json:"media"`
	StreamID string `json:"streamId"` //nolint:tagliatelle // Plivo wire field
}

type clearAudio struct {
	Event    string `json:"event"`
	StreamID string `json:"streamId"` //nolint:tagliatelle // Plivo wire field
}

type inbound struct {
	Event string `json:"event"`
	Media struct {
		Payload string `json:"payload"`
	} `json:"media"`
	Start struct {
		StreamID string `json:"streamId"` //nolint:tagliatelle // Plivo wire field
		CallID   string `json:"callId"`   //nolint:tagliatelle // Plivo wire field
	} `json:"start"`
	DTMF struct {
		Digit string `json:"digit"`
	} `json:"dtmf"`
}
