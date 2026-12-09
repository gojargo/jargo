// Package twilio is the wsserver.Serializer for Twilio Media Streams. Twilio
// streams call audio as base64 μ-law 8 kHz mono in JSON text messages; this
// serializer converts those to and from jargo audio frames, emits a "clear"
// message on barge-in, and optionally hangs the call up over Twilio's REST API
// when the pipeline ends.
package twilio

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/jsonmsg"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport/wsserver"
)

// Serializer implements wsserver.Serializer.
var _ wsserver.Serializer = (*Serializer)(nil)

// sampleRate is the rate Twilio streams at, both ways, unless the configuration
// names another.
const sampleRate = 8000

// defaultAPIRoot is Twilio's API host when no region, edge or explicit root is
// named. callResourceURL hangs the path off whichever root applies.
const defaultAPIRoot = "https://api.twilio.com"

// callResourcePath is the REST path of one Call resource, under the API root.
const callResourcePath = "/2010-04-01/Accounts/%s/Calls/%s.json"

// Config configures the Twilio serializer beyond the stream it serves.
type Config struct {
	// CallSID is the Twilio call the stream belongs to, which the hang-up
	// ends. It is required unless AutoHangUp is turned off.
	CallSID string
	// AccountSID is the account the call belongs to, which the hang-up is
	// addressed under. It is required unless AutoHangUp is turned off.
	AccountSID string
	// AuthToken authorizes the REST hang-up call. Either it or the API key pair
	// below is required unless AutoHangUp is turned off, and not both.
	AuthToken string
	// APIKeySID and APIKeySecret are a Twilio API key ("SK..."), which
	// authorizes the hang-up in place of AuthToken. They are given together.
	APIKeySID    string
	APIKeySecret string
	// AutoHangUp ends the Twilio call over the REST API when the pipeline sends
	// an EndFrame or CancelFrame.
	//
	// Nil, the default, ends it. A pipeline that has finished leaves the caller
	// listening to silence, and the leg billing, until something hangs up. Set
	// it to false for a bot that is one step of a longer call the provider goes
	// on to route elsewhere.
	AutoHangUp *bool
	// Region and Edge name the Twilio region and edge the hang-up is sent to,
	// giving the host api.{Edge}.{Region}.twilio.com. A call carried on a
	// regional edge is ended there, not at the global host.
	//
	// Twilio's host format needs both, so naming one without the other is
	// refused. Neither is needed when BaseURL is set, which replaces the host
	// outright.
	Region string
	Edge   string
	// BaseURL is the API root the hang-up is sent to, scheme and host, used
	// verbatim: "https://api.example.test". It is for a Twilio-compatible or
	// self-hosted backend, and it takes the place of Region and Edge rather than
	// combining with them.
	BaseURL string
	// HTTPClient is used for the hang-up request; nil uses http.DefaultClient.
	HTTPClient *http.Client
	// Audio configures the conversion between Twilio's 8 kHz μ-law wire audio
	// and the rate the pipeline runs at. The zero value converts to and from
	// whatever the StartFrame carries, so the pipeline is free to run at a rate
	// its services are happier with than 8 kHz.
	Audio wsserver.AudioConfig
}

// ErrHangUpCredentials reports a configuration that is to hang the call up but
// is missing what the hang-up needs.
var ErrHangUpCredentials = errors.New("twilio: AutoHangUp is enabled but missing required parameters")

// ErrHangUpCredentialsConflict reports a configuration naming the auth token
// alongside an API key, or half an API key. A token left deployed next to the
// key that replaced it would otherwise go unnoticed.
var ErrHangUpCredentialsConflict = errors.New("twilio: give either AuthToken or APIKeySID and APIKeySecret")

// ErrRegionEdgePair reports a configuration naming one half of Twilio's
// region-and-edge host and not the other.
var ErrRegionEdgePair = errors.New("twilio: Region and Edge are set together or not at all")

// ErrMalformedMessage reports a message that is JSON but not shaped as Twilio
// sends it, or whose audio payload is not base64.
var ErrMalformedMessage = errors.New("twilio: malformed message")

// autoHangUp reports whether the call is ended when the pipeline finishes, which
// it is unless the configuration says otherwise.
func (c Config) autoHangUp() bool { return c.AutoHangUp == nil || *c.AutoHangUp }

// Validate reports whether the configuration is usable. A serializer that is to
// hang the call up needs the call to hang up and the credentials to do it, so a
// missing one is refused when the serializer is built rather than discovered
// later as a call that never ended.
func (c Config) Validate() error {
	if !c.autoHangUp() {
		return nil
	}
	var missing []string
	if c.CallSID == "" {
		missing = append(missing, "CallSID")
	}
	if c.AccountSID == "" {
		missing = append(missing, "AccountSID")
	}
	if c.AuthToken == "" && c.APIKeySID == "" && c.APIKeySecret == "" {
		missing = append(missing, "AuthToken or APIKeySID + APIKeySecret")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s", ErrHangUpCredentials, strings.Join(missing, ", "))
	}
	if c.AuthToken != "" && (c.APIKeySID != "" || c.APIKeySecret != "") {
		return fmt.Errorf("%w, not both", ErrHangUpCredentialsConflict)
	}
	if (c.APIKeySID == "") != (c.APIKeySecret == "") {
		half := "APIKeySecret"
		if c.APIKeySID == "" {
			half = "APIKeySID"
		}
		return fmt.Errorf("%w: missing %s", ErrHangUpCredentialsConflict, half)
	}
	// The host is built from both halves, so one on its own would silently
	// address a host that does not exist. A BaseURL replaces the host outright,
	// which is why the pairing does not apply there.
	if c.BaseURL == "" && (c.Region == "") != (c.Edge == "") {
		return fmt.Errorf("%w: Region=%q Edge=%q", ErrRegionEdgePair, c.Region, c.Edge)
	}
	return nil
}

// callResourceURL is the REST URL of the call resource to hang up.
//
// BaseURL, when set, is the API root as given. Otherwise the root is Twilio's
// own host, with the edge and region worked into it when they are named.
func (c Config) callResourceURL(callSID string) string {
	root := defaultAPIRoot
	switch {
	case c.BaseURL != "":
		root = strings.TrimRight(c.BaseURL, "/")
	case c.Region != "" || c.Edge != "":
		var host strings.Builder
		host.WriteString("https://api.")
		if c.Edge != "" {
			host.WriteString(c.Edge + ".")
		}
		if c.Region != "" {
			host.WriteString(c.Region + ".")
		}
		host.WriteString("twilio.com")
		root = host.String()
	}
	return root + fmt.Sprintf(callResourcePath, c.AccountSID, callSID)
}

// Serializer implements wsserver.Serializer for Twilio, for one stream.
type Serializer struct {
	wsserver.BaseSerializer

	cfg       Config
	http      *http.Client
	codec     *wsserver.Codec
	streamSID string

	mu     sync.Mutex
	hungUp bool
}

// New builds a Twilio serializer for the media stream streamSID. The stream
// SID and the call SID are in Twilio's "start" message (start.streamSid and
// start.callSid), which the caller reads before building the serializer; the
// serializer does not read them from the stream.
//
// With AutoHangUp on, it fails with ErrHangUpCredentials when cfg names no
// CallSID, no AccountSID, or neither AuthToken nor an API key, with
// ErrHangUpCredentialsConflict when it names AuthToken alongside an API key or
// half an API key, and with ErrRegionEdgePair when it names one of Region and
// Edge without the other and no BaseURL.
func New(streamSID string, cfg Config) (*Serializer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	h := cfg.HTTPClient
	if h == nil {
		h = http.DefaultClient
	}
	return &Serializer{cfg: cfg, http: h, codec: wsserver.NewCodec(cfg.Audio, sampleRate), streamSID: streamSID}, nil
}

// Setup learns the pipeline's sample rate, so the 8 kHz μ-law on the wire can be
// converted to it and back.
func (s *Serializer) Setup(st processor.Setup) error {
	s.codec.Setup(st)
	return nil
}

// AudioInSampleRate is the sample rate of the audio Twilio sends, which is
// converted to the pipeline's input rate.
func (s *Serializer) AudioInSampleRate() int { return s.codec.AudioInSampleRate() }

// AudioOutSampleRate is the sample rate of the audio sent to Twilio, which audio is
// converted to before it is encoded.
func (s *Serializer) AudioOutSampleRate() int { return s.codec.AudioOutSampleRate() }

// Close releases the resamplers.
func (s *Serializer) Close() { s.codec.Close() }

// Serialize converts an outbound frame to a Twilio message.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	switch fr := f.(type) {
	case *frames.EndFrame, *frames.CancelFrame:
		s.hangup()
		return wsserver.Message{}, nil
	case *frames.InterruptionFrame:
		s.codec.ResetOut()
		return wsserver.TextMessage(json.Marshal(clearOut{Event: "clear", StreamSID: s.streamSID}))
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

// Deserialize converts a Twilio message to a frame.
//
// A message that is not JSON is logged and yields no frame, as does a media
// event with no payload, a DTMF digit that is not a keypad key, and any other
// event. It fails with ErrMalformedMessage on a message whose fields are not
// the shape Twilio sends, and on a payload that is not base64.
func (s *Serializer) Deserialize(data []byte) (frames.Frame, error) {
	var parsed any
	if err := json.Unmarshal(data, &parsed); err != nil {
		slog.Warn("twilio: failed to parse JSON message", "message", string(data))
		return nil, nil //nolint:nilnil,nilerr // not a message, no frame
	}
	message, ok := parsed.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: not a JSON object: %s", ErrMalformedMessage, data)
	}
	switch message["event"] {
	case "media":
		return s.deserializeMedia(message)
	case "dtmf":
		return deserializeDTMF(message)
	default: // connected, start, mark, stop
		return nil, nil //nolint:nilnil // message carries no frame
	}
}

// deserializeMedia converts a media event to the audio it carries.
func (s *Serializer) deserializeMedia(message map[string]any) (frames.Frame, error) {
	media, err := jsonmsg.Object(message, "media", ErrMalformedMessage)
	if err != nil {
		return nil, err
	}
	payloadBase64 := media["payload"]
	if !jsonmsg.Truthy(payloadBase64) {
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
	audio, err := s.codec.Decode(payload, wsserver.EncodingULaw)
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
	dtmf, err := jsonmsg.Object(message, "dtmf", ErrMalformedMessage)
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

func (s *Serializer) media(a *frames.AudioRawData) (wsserver.Message, error) {
	ulaw, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingULaw)
	if err != nil {
		return wsserver.Message{}, err
	}
	if len(ulaw) == 0 {
		// The conversion has nothing to emit yet; no audio, no message.
		return wsserver.Message{}, nil
	}
	out := mediaOut{Event: "media", StreamSID: s.streamSID}
	out.Media.Payload = base64.StdEncoding.EncodeToString(ulaw)
	return wsserver.TextMessage(json.Marshal(out))
}

// hangUpTimeout bounds the hang-up request. The tests shorten it.
var hangUpTimeout = wsserver.HangUpTimeout //nolint:gochecknoglobals // shortened by the tests

// errCallNotFound is Twilio's error code for a call resource that does not
// exist, which is what a call that has already ended answers with.
const errCallNotFound = 20404

// hangup ends the call once, the first time a frame ending the run is
// serialized. New has made sure there is a call to end and the credentials to
// end it with whenever AutoHangUp is on.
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
	s.hangUpCall(s.cfg.CallSID)
}

// hangUpCall ends the call over Twilio's REST API by setting its status to
// completed. It runs inline, so the frame ending the run goes no further until
// the call is over, and within hangUpTimeout, so an API that never answers
// cannot hold the run open for good. A failure is logged rather than returned:
// the run is ending either way.
func (s *Serializer) hangUpCall(callSID string) {
	ctx, cancel := context.WithTimeout(context.Background(), hangUpTimeout)
	defer cancel()

	endpoint := s.cfg.callResourceURL(callSID)
	body := strings.NewReader(url.Values{"Status": {"completed"}}.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		slog.Error("twilio: failed to hang up call", "err", err)
		return
	}
	// An API key authorizes as itself; the account stays in the URL.
	if s.cfg.APIKeySID != "" {
		req.SetBasicAuth(s.cfg.APIKeySID, s.cfg.APIKeySecret)
	} else {
		req.SetBasicAuth(s.cfg.AccountSID, s.cfg.AuthToken)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	// The request waits off the loop, so the rest of the session runs while the
	// provider answers.
	var resp *http.Response
	tasks.Await(func() { resp, err = s.http.Do(req) }) //nolint:bodyclose // closed below, outside the closure
	if err != nil {
		slog.Error("twilio: failed to hang up call", "err", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusOK {
		slog.Info("twilio: terminated call", "call_sid", callSID)
		return
	}
	var text []byte
	tasks.Await(func() { text, _ = io.ReadAll(io.LimitReader(resp.Body, wsserver.HangUpErrorBodyLimit)) })
	if resp.StatusCode == http.StatusNotFound {
		var e struct {
			Code int `json:"code"`
		}
		if json.Unmarshal(text, &e) == nil && e.Code == errCallNotFound {
			slog.Debug("twilio: call was already terminated", "call_sid", callSID)
			return
		}
	}
	slog.Error("twilio: failed to terminate call",
		"call_sid", callSID, "status", resp.StatusCode, "response", string(text))
}

// The JSON field names below are Twilio's wire protocol (camelCase), so the
// snake_case house style does not apply.

type mediaOut struct {
	Event     string `json:"event"`
	StreamSID string `json:"streamSid"` //nolint:tagliatelle // Twilio wire field
	Media     struct {
		Payload string `json:"payload"`
	} `json:"media"`
}

type clearOut struct {
	Event     string `json:"event"`
	StreamSID string `json:"streamSid"` //nolint:tagliatelle // Twilio wire field
}
