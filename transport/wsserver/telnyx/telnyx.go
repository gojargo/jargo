// Package telnyx is the wsserver.Serializer for Telnyx Media Streaming. Telnyx
// streams call audio as base64 companded 8 kHz mono (μ-law or A-law) in JSON
// text messages; this serializer converts those to and from jargo audio frames,
// emits a "clear" message on barge-in, and optionally hangs the call up over
// Telnyx's REST API when the pipeline ends.
package telnyx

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

	"github.com/gojargo/jargo/audio/g711"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport/wsserver"
)

// Serializer implements wsserver.Serializer.
var _ wsserver.Serializer = (*Serializer)(nil)

// sampleRate is the rate Telnyx streams at, both ways, unless the configuration
// names another.
const sampleRate = 8000

const (
	hangupURL = "https://api.telnyx.com/v2/calls/%s/actions/hangup"

	// eventMedia is the Telnyx message event carrying base64 audio.
	eventMedia = "media"

	// EncodingPCMU selects G.711 μ-law, one of Telnyx's media_format.encoding
	// values.
	EncodingPCMU = "PCMU"
	// EncodingPCMA selects G.711 A-law, one of Telnyx's media_format.encoding
	// values.
	EncodingPCMA = "PCMA"
)

// Config configures the Telnyx serializer beyond the stream it serves.
type Config struct {
	// CallControlID is the Call Control ID of the Telnyx call, which the REST
	// hang-up targets. Required while AutoHangUp is on.
	CallControlID string
	// APIKey authorizes the REST hang-up call (Bearer token). Required while
	// AutoHangUp is on.
	APIKey string
	// AutoHangUp ends the Telnyx call over the REST API when the pipeline sends an
	// EndFrame or CancelFrame.
	//
	// Nil, the default, ends it. A pipeline that has finished leaves the caller
	// listening to silence, and the leg billing, until something hangs up. Set
	// it to false for a bot that is one step of a longer call the provider goes
	// on to route elsewhere.
	AutoHangUp *bool
	// HTTPClient is used for the hang-up request; nil uses http.DefaultClient.
	HTTPClient *http.Client
	// Audio configures the conversion between Telnyx's 8 kHz companded wire
	// audio and the rate the pipeline runs at. The zero value converts to and
	// from whatever the StartFrame carries, so the pipeline is free to run at a
	// rate its services are happier with than 8 kHz.
	Audio wsserver.AudioConfig
}

// ErrHangUpCredentials reports a configuration that is to hang the call up but
// is missing what the hang-up needs.
var ErrHangUpCredentials = errors.New("telnyx: AutoHangUp is enabled but missing required parameters")

// ErrUnsupportedEncoding reports an encoding other than PCMU and PCMA, met when
// audio is to be encoded or decoded with it.
var ErrUnsupportedEncoding = errors.New("telnyx: unsupported encoding")

// ErrMalformedMessage reports a message that is JSON but not shaped as Telnyx
// sends it, or whose audio payload is not base64.
var ErrMalformedMessage = errors.New("telnyx: malformed message")

// autoHangUp reports whether the call is ended when the pipeline finishes, which
// it is unless the configuration says otherwise.
func (c Config) autoHangUp() bool { return c.AutoHangUp == nil || *c.AutoHangUp }

// Validate reports whether the configuration is usable. A serializer that is to
// hang the call up needs the call to hang up and the key to authorize it, so a
// missing one is refused when the serializer is built rather than discovered
// later as a call that never ended.
func (c Config) Validate() error {
	if !c.autoHangUp() {
		return nil
	}
	var missing []string
	if c.CallControlID == "" {
		missing = append(missing, "CallControlID")
	}
	if c.APIKey == "" {
		missing = append(missing, "APIKey")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s", ErrHangUpCredentials, strings.Join(missing, ", "))
	}
	return nil
}

// Serializer implements wsserver.Serializer for Telnyx, for one stream.
type Serializer struct {
	wsserver.BaseSerializer

	cfg              Config
	http             *http.Client
	codec            *wsserver.Codec
	streamID         string
	outboundEncoding string
	inboundEncoding  string

	mu     sync.Mutex
	hungUp bool
}

// New builds a Telnyx serializer for the stream streamID.
//
// outboundEncoding is the encoding of the audio received from Telnyx, and
// inboundEncoding the encoding of the audio sent to Telnyx (Telnyx's own
// naming, from the call's point of view): EncodingPCMU or EncodingPCMA. The
// stream ID and the outbound encoding are in Telnyx's "start" message, whose
// stream_id and start.media_format.encoding the caller reads before building
// the serializer; the serializer does not read them from the stream.
//
// It fails with ErrHangUpCredentials when AutoHangUp is on and cfg names no
// CallControlID or no APIKey.
func New(streamID, outboundEncoding, inboundEncoding string, cfg Config) (*Serializer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	h := cfg.HTTPClient
	if h == nil {
		h = http.DefaultClient
	}
	return &Serializer{
		cfg:              cfg,
		http:             h,
		codec:            wsserver.NewCodec(cfg.Audio, sampleRate),
		streamID:         streamID,
		outboundEncoding: outboundEncoding,
		inboundEncoding:  inboundEncoding,
	}, nil
}

// StreamID is the Telnyx stream the serializer serves.
func (s *Serializer) StreamID() string { return s.streamID }

// Setup learns the pipeline's sample rate, so the 8 kHz companded audio on the
// wire can be converted to it and back.
func (s *Serializer) Setup(st processor.Setup) error {
	s.codec.Setup(st)
	return nil
}

// AudioInSampleRate is the sample rate of the audio Telnyx sends, which is
// converted to the pipeline's input rate.
func (s *Serializer) AudioInSampleRate() int { return s.codec.AudioInSampleRate() }

// AudioOutSampleRate is the sample rate of the audio sent to Telnyx, which audio is
// converted to before it is encoded.
func (s *Serializer) AudioOutSampleRate() int { return s.codec.AudioOutSampleRate() }

// Close releases the resamplers.
func (s *Serializer) Close() { s.codec.Close() }

// Serialize converts an outbound frame to a Telnyx message. Audio fails with
// ErrUnsupportedEncoding when the inbound encoding is neither PCMU nor PCMA.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	switch fr := f.(type) {
	case *frames.EndFrame, *frames.CancelFrame:
		s.hangup()
		return wsserver.Message{}, nil
	case *frames.InterruptionFrame:
		s.codec.ResetOut()
		return wsserver.TextMessage(json.Marshal(event{Event: "clear"}))
	// Every kind of output audio is sent the same way, so match the family
	// rather than each concrete frame.
	case frames.OutputAudioFrame:
		return s.media(fr.AudioData())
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

// Deserialize converts a Telnyx message to a frame.
//
// A message that is not JSON is logged and yields no frame, as does a media
// event with no payload, a DTMF digit that is not a keypad key, and any other
// event. It fails with ErrMalformedMessage on a message whose fields are not
// the shape Telnyx sends, on a payload that is not base64, and, for audio,
// with ErrUnsupportedEncoding when the outbound encoding is neither PCMU nor
// PCMA.
func (s *Serializer) Deserialize(data []byte) (frames.Frame, error) {
	var parsed any
	if err := json.Unmarshal(data, &parsed); err != nil {
		slog.Warn("telnyx: failed to parse JSON message", "message", string(data))
		return nil, nil //nolint:nilnil,nilerr // not a message, no frame
	}
	message, ok := parsed.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: not a JSON object: %s", ErrMalformedMessage, data)
	}
	switch message["event"] {
	case eventMedia:
		return s.deserializeMedia(message)
	case "dtmf":
		return deserializeDTMF(message)
	default: // connected, start, mark, stop
		return nil, nil //nolint:nilnil // message carries no frame
	}
}

// deserializeMedia converts a media event to the audio it carries.
func (s *Serializer) deserializeMedia(message map[string]any) (frames.Frame, error) {
	media, err := object(message, "media")
	if err != nil {
		return nil, err
	}
	payloadBase64 := media["payload"]
	if !truthy(payloadBase64) {
		return nil, nil //nolint:nilnil // no audio to carry
	}
	encoded, ok := payloadBase64.(string)
	if !ok {
		return nil, fmt.Errorf("%w: media payload is a %T, not a string", ErrMalformedMessage, payloadBase64)
	}
	payload, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: media payload: %w", ErrMalformedMessage, err)
	}
	var pcm []byte
	switch s.outboundEncoding {
	case EncodingPCMU:
		pcm = g711.DecodeULaw(payload)
	case EncodingPCMA:
		pcm = g711.DecodeALaw(payload)
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedEncoding, s.outboundEncoding)
	}
	audio, err := s.codec.Decode(pcm, wsserver.EncodingLinear)
	if err != nil {
		return nil, err
	}
	if len(audio) == 0 {
		// The conversion has nothing to emit yet; no audio, no frame.
		return nil, nil //nolint:nilnil // no audio to carry
	}
	return frames.NewInputAudioRawFrame(audio, s.codec.SampleRate(), 1), nil
}

// deserializeDTMF converts a DTMF event to the keypress it carries. Only a key
// on the keypad is a keypress: anything else the provider sends is dropped
// rather than typed into the conversation.
func deserializeDTMF(message map[string]any) (frames.Frame, error) {
	dtmf, err := object(message, "dtmf")
	if err != nil {
		return nil, err
	}
	digit, _ := dtmf["digit"].(string)
	key := frames.KeypadEntry(digit)
	if !key.Valid() {
		return nil, nil //nolint:nilnil // not a keypress
	}
	return frames.NewInputDTMFFrame(key), nil
}

// object returns the object a message holds under key, or an empty one when it
// holds nothing there. It fails when the key holds anything but an object.
func object(message map[string]any, key string) (map[string]any, error) {
	v, present := message[key]
	if !present {
		return map[string]any{}, nil
	}
	o, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: %q is a %T, not an object", ErrMalformedMessage, key, v)
	}
	return o, nil
}

// truthy reports whether a JSON value is anything but null, false, zero or
// empty.
func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case float64:
		return x != 0
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	default:
		return true
	}
}

func (s *Serializer) media(a *frames.AudioRawData) (wsserver.Message, error) {
	data, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingLinear)
	if err != nil {
		return wsserver.Message{}, err
	}
	if len(data) == 0 {
		// The conversion has nothing to emit yet; no audio, no message.
		return wsserver.Message{}, nil
	}
	var serialized []byte
	switch s.inboundEncoding {
	case EncodingPCMU:
		serialized, err = g711.EncodeULaw(data)
	case EncodingPCMA:
		serialized, err = g711.EncodeALaw(data)
	default:
		return wsserver.Message{}, fmt.Errorf("%w: %s", ErrUnsupportedEncoding, s.inboundEncoding)
	}
	if err != nil {
		return wsserver.Message{}, err
	}
	out := mediaOut{Event: eventMedia}
	out.Media.Payload = base64.StdEncoding.EncodeToString(serialized)
	return wsserver.TextMessage(json.Marshal(out))
}

// hangUpTimeout bounds the hang-up request. The tests shorten it.
var hangUpTimeout = wsserver.HangUpTimeout //nolint:gochecknoglobals // shortened by the tests

// errCallAlreadyEnded is Telnyx's error code for a hang-up of a call that has
// already ended.
const errCallAlreadyEnded = "90018"

// hangup ends the call once, the first time a frame ending the run is
// serialized. New has made sure there is a call to end and a key to end it
// with whenever AutoHangUp is on.
func (s *Serializer) hangup() {
	if !s.cfg.autoHangUp() {
		return
	}
	s.mu.Lock()
	attempted := s.hungUp
	s.hungUp = true
	s.mu.Unlock()
	if attempted {
		return
	}
	s.hangUpCall(s.cfg.CallControlID)
}

// hangUpCall ends the call over Telnyx's Call Control API. It runs inline, so
// the frame ending the run goes no further until the call is over, and within
// hangUpTimeout, so an API that never answers cannot hold the run open for good.
// A failure is logged rather than returned: the run is ending either way.
func (s *Serializer) hangUpCall(callCtrl string) {
	ctx, cancel := context.WithTimeout(context.Background(), hangUpTimeout)
	defer cancel()

	endpoint := fmt.Sprintf(hangupURL, callCtrl)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		slog.Error("telnyx: failed to hang up call", "err", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	// The request waits off the loop, so the rest of the session runs while the
	// provider answers.
	var resp *http.Response
	tasks.Await(func() { resp, err = s.http.Do(req) }) //nolint:bodyclose // closed below, outside the closure
	if err != nil {
		slog.Error("telnyx: failed to hang up call", "err", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusOK {
		slog.Info("telnyx: terminated call", "call_control_id", callCtrl)
		return
	}
	var text []byte
	tasks.Await(func() { text, _ = io.ReadAll(io.LimitReader(resp.Body, wsserver.HangUpErrorBodyLimit)) })
	if resp.StatusCode == http.StatusUnprocessableEntity && alreadyEnded(text) {
		slog.Debug("telnyx: call was already terminated", "call_control_id", callCtrl)
		return
	}
	slog.Error("telnyx: failed to terminate call",
		"call_control_id", callCtrl, "status", resp.StatusCode, "response", string(text))
}

// alreadyEnded reports whether a hang-up error response says the call had
// already ended.
func alreadyEnded(body []byte) bool {
	var e struct {
		Errors []struct {
			Code string `json:"code"`
		} `json:"errors"`
	}
	if json.Unmarshal(body, &e) != nil {
		return false
	}
	for _, x := range e.Errors {
		if x.Code == errCallAlreadyEnded {
			return true
		}
	}
	return false
}

type event struct {
	Event string `json:"event"`
}

type mediaOut struct {
	Event string `json:"event"`
	Media struct {
		Payload string `json:"payload"`
	} `json:"media"`
}
