package twilio

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio/g711"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/transport/wsserver"
)

// pcm builds a deterministic 16-bit PCM buffer to push through the codec.
func pcm() []byte {
	b := make([]byte, 160*2)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

// wireRate is what Twilio streams at, whatever the pipeline runs at.
const wireRate = 8000

// streamSID is the stream the tests' serializers serve, and callSID the call
// they would hang up.
const (
	streamSID = "stream-1"
	callSID   = "call-1"
)

// ready returns a serializer set up for a pipeline running at rate. Every
// serializer is set up before it converts anything, so a test that skips it is
// testing a state the transport never puts it in.
//
// A configuration naming no credentials has the hang-up turned off, since New
// refuses one that is to hang up with nothing to authorize it. These tests are
// about the wire format, not about ending the call. One naming them is for the
// call callSID.
func ready(t *testing.T, cfg Config, rate int) *Serializer {
	t.Helper()
	if cfg.AutoHangUp == nil && cfg.AccountSID == "" {
		off := false
		cfg.AutoHangUp = &off
	}
	if cfg.AccountSID != "" {
		cfg.CallSID = callSID
	}
	s, err := New(streamSID, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setup := processor.Setup{AudioInSampleRate: rate, AudioOutSampleRate: rate}
	if err := s.Setup(setup); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// started is ready at the wire rate. At that rate no conversion happens, which
// keeps a test about the wire format about the wire format.
func started(t *testing.T, cfg Config) *Serializer {
	t.Helper()
	return ready(t, cfg, wireRate)
}

// TestSetupTakesThePipelineRate checks the serializer converts to whatever rate
// the pipeline runs at, rather than forcing the pipeline down to the wire's.
func TestSetupTakesThePipelineRate(t *testing.T) {
	t.Parallel()
	for _, rate := range []int{8000, 16000, 24000} {
		s := ready(t, Config{}, rate)
		if got := s.codec.SampleRate(); got != rate {
			t.Errorf("pipeline rate = %d, want %d", got, rate)
		}
		if got := s.codec.AudioOutSampleRate(); got != wireRate {
			t.Errorf("wire rate = %d, want %d", got, wireRate)
		}
	}
}

// TestSampleRateHasNoEffect checks the deprecated SampleRate leaves incoming
// audio converted to the rate the pipeline runs at.
func TestSampleRateHasNoEffect(t *testing.T) {
	t.Parallel()
	deprecated := wsserver.AudioConfig{SampleRate: 24000} //nolint:staticcheck // pins the deprecated field
	s := ready(t, Config{Audio: deprecated}, 16000)
	if got := s.codec.SampleRate(); got != 16000 {
		t.Errorf("pipeline rate = %d, want the pipeline's 16000: SampleRate has no effect", got)
	}
}

func TestDeserializeMediaDecodesULaw(t *testing.T) {
	t.Parallel()
	s := ready(t, Config{}, wireRate)
	ulaw := encodeULaw(t, pcm())
	payload := base64.StdEncoding.EncodeToString(ulaw)

	f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"media","media":{"payload":"` + payload + `"}}`)))
	if err != nil {
		t.Fatalf("deserialize media: %v", err)
	}
	af, ok := f.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("media frame type = %T, want *frames.InputAudioRawFrame", f)
	}
	if af.SampleRate != wireRate {
		t.Errorf("sample rate = %d, want %d", af.SampleRate, wireRate)
	}
	if af.NumChannels != 1 {
		t.Errorf("channels = %d, want 1", af.NumChannels)
	}
	// μ-law is lossy, so the check is against the codec, not the original PCM.
	if !bytes.Equal(af.Audio, g711.DecodeULaw(ulaw)) {
		t.Error("audio was not μ-law decoded")
	}
}

func TestDeserializeFailsOnAPayloadThatIsNotBase64(t *testing.T) {
	t.Parallel()
	const bad = `{"event":"media","media":{"payload":"!!not base64!!"}}`
	if _, err := wstest.OnlyFrame(started(t, Config{}).Deserialize([]byte(bad))); !errors.Is(err, ErrMalformedMessage) {
		t.Errorf("Deserialize = %v, want ErrMalformedMessage", err)
	}
}

func TestDeserializeFailsOnAMessageOfAnotherShape(t *testing.T) {
	t.Parallel()
	for _, msg := range []string{
		`[1]`, `"media"`, `null`, `{"event":"media","media":"x"}`, `{"event":"media","media":null}`,
		`{"event":"media","media":{"payload":5}}`, `{"event":"dtmf","dtmf":null}`,
	} {
		if f, err := wstest.OnlyFrame(started(t, Config{}).Deserialize([]byte(msg))); !errors.Is(err, ErrMalformedMessage) {
			t.Errorf("Deserialize(%s) = %v, %v; want ErrMalformedMessage", msg, f, err)
		}
	}
}

func TestMalformedJSONIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(started(t, Config{}).Deserialize([]byte("not json")))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestMediaEventMissingPayloadIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(started(t, Config{}).Deserialize([]byte(`{"event":"media","media":{}}`)))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestMessageMissingEventKeyIsIgnoredNotRaised(t *testing.T) {
	t.Parallel()
	f, err := wstest.OnlyFrame(started(t, Config{}).Deserialize([]byte(`{"foo":"bar"}`)))
	if f != nil || err != nil {
		t.Fatalf("Deserialize = %v, %v; want nil, nil", f, err)
	}
}

func TestDeserializeDTMF(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		msg   string
		want  frames.KeypadEntry
		frame bool
	}{
		{"digit", `{"event":"dtmf","dtmf":{"digit":"5"}}`, frames.KeypadFive, true},
		{"pound", `{"event":"dtmf","dtmf":{"digit":"#"}}`, frames.KeypadPound, true},
		{"empty keypress is dropped", `{"event":"dtmf","dtmf":{"digit":""}}`, "", false},
		{"missing digit is dropped", `{"event":"dtmf","dtmf":{}}`, "", false},
		{"missing dtmf is dropped", `{"event":"dtmf"}`, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, err := wstest.OnlyFrame(ready(t, Config{}, wireRate).Deserialize([]byte(tt.msg)))
			if err != nil {
				t.Fatalf("deserialize dtmf: %v", err)
			}
			if !tt.frame {
				if f != nil {
					t.Errorf("want no frame, got %T", f)
				}
				return
			}
			df, ok := f.(*frames.InputDTMFFrame)
			if !ok {
				t.Fatalf("frame type = %T, want *frames.InputDTMFFrame", f)
			}
			if df.Button != tt.want {
				t.Errorf("button = %q, want %q", df.Button, tt.want)
			}
		})
	}
}

// TestDeserializeIgnoredEvents covers the messages Twilio sends that carry no
// audio or input. The start message is one: the stream it names is the one the
// serializer was built for.
func TestDeserializeIgnoredEvents(t *testing.T) {
	t.Parallel()
	for _, msg := range []string{
		`{"event":"connected"}`,
		`{"event":"start","start":{"streamSid":"stream-2","callSid":"call-2"}}`,
		`{"event":"mark"}`,
		`{"event":"stop"}`,
	} {
		f, err := wstest.OnlyFrame(ready(t, Config{}, wireRate).Deserialize([]byte(msg)))
		if err != nil {
			t.Errorf("deserialize %s: %v", msg, err)
		}
		if f != nil {
			t.Errorf("deserialize %s produced %T, want no frame", msg, f)
		}
	}
}

func TestSerializeAudio(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		frame frames.Frame
	}{
		{"tts audio", frames.NewTTSAudioRawFrame(pcm(), wireRate, 1)},
		{"output audio", frames.NewOutputAudioRawFrame(pcm(), wireRate, 1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := started(t, Config{})
			msg, err := serialized(s.Serialize(tt.frame))
			if err != nil {
				t.Fatalf("serialize: %v", err)
			}
			var out mediaOut
			if err := json.Unmarshal(msg, &out); err != nil {
				t.Fatalf("unmarshal media: %v", err)
			}
			if out.Event != "media" {
				t.Errorf("event = %q, want media", out.Event)
			}
			if out.StreamSID != streamSID {
				t.Errorf("streamSid = %q, want the SID the serializer was built for", out.StreamSID)
			}
			raw, err := base64.StdEncoding.DecodeString(out.Media.Payload)
			if err != nil {
				t.Fatalf("decode payload: %v", err)
			}
			if !bytes.Equal(raw, encodeULaw(t, pcm())) {
				t.Error("payload was not μ-law encoded")
			}
		})
	}
}

// TestSerializeAfterAStartForAnotherStream checks a start message read by the
// serializer leaves the stream it addresses as the one it was built for.
func TestSerializeAfterAStartForAnotherStream(t *testing.T) {
	t.Parallel()
	s := started(t, Config{})
	start := `{"event":"start","start":{"streamSid":"stream-2","callSid":"call-2"}}`
	if _, err := wstest.OnlyFrame(s.Deserialize([]byte(start))); err != nil {
		t.Fatalf("deserialize start: %v", err)
	}
	msg, err := serialized(s.Serialize(frames.NewInterruptionFrame()))
	if err != nil {
		t.Fatalf("serialize interruption: %v", err)
	}
	var out clearOut
	if err := json.Unmarshal(msg, &out); err != nil || out.StreamSID != streamSID {
		t.Errorf("clear = %+v, %v; want it addressed to %s", out, err, streamSID)
	}
}

func TestSerializeInterruption(t *testing.T) {
	t.Parallel()
	s := started(t, Config{})
	msg, err := serialized(s.Serialize(frames.NewInterruptionFrame()))
	if err != nil {
		t.Fatalf("serialize interruption: %v", err)
	}
	var out clearOut
	if err := json.Unmarshal(msg, &out); err != nil {
		t.Fatalf("unmarshal clear: %v", err)
	}
	if out.Event != "clear" || out.StreamSID != streamSID {
		t.Errorf("clear = %+v, want a clear for %s", out, streamSID)
	}
}

// TestSerializeUnhandledFrame checks frames Twilio has no representation for are
// silently skipped rather than erroring the connection.
func TestSerializeUnhandledFrame(t *testing.T) {
	t.Parallel()
	s := started(t, Config{})
	msg, err := serialized(s.Serialize(frames.NewUserSpeakingFrame()))
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	if msg != nil {
		t.Errorf("want no wire message, got %q", msg)
	}
}

// hangupServer stands in for Twilio's REST API and reports each hang-up it
// receives.
func hangupServer(t *testing.T) (*httptest.Server, chan *http.Request) {
	t.Helper()
	got := make(chan *http.Request, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse hang-up form: %v", err)
		}
		got <- r
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

// redirectToServer rewrites Twilio's REST host to the test server, since the
// endpoint is built from a package constant.
func redirectToServer(srv *httptest.Server) *http.Client {
	return &http.Client{
		Transport: rewriteHost{target: srv.URL, base: srv.Client().Transport},
	}
}

type rewriteHost struct {
	target string
	base   http.RoundTripper
}

func (r rewriteHost) RoundTrip(req *http.Request) (*http.Response, error) {
	u, err := url.Parse(r.target)
	if err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.URL.Scheme, req.URL.Host, req.Host = u.Scheme, u.Host, u.Host
	return r.base.RoundTrip(req)
}

// TestNewRefusesAHangUpMissingItsParameters checks a serializer that is to end
// the call but is missing the call to end, the account, or a credential is
// refused when it is built, naming what is missing.
func TestNewRefusesAHangUpMissingItsParameters(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{"nothing", Config{}, ": CallSID, AccountSID, AuthToken or APIKeySID + APIKeySecret"},
		{"no call SID", Config{AccountSID: "AC123", AuthToken: "token"}, ": CallSID"},
		{"no account SID", Config{CallSID: callSID, AuthToken: "token"}, ": AccountSID"},
		{"no credentials", Config{CallSID: callSID, AccountSID: "AC123"}, ": AuthToken or APIKeySID + APIKeySecret"},
	}
	for _, tt := range tests {
		s, err := New(streamSID, tt.cfg)
		if !errors.Is(err, ErrHangUpCredentials) || !strings.HasSuffix(err.Error(), tt.want) {
			t.Errorf("%s: New = %v, %v, want ErrHangUpCredentials naming %s", tt.name, s, err, tt.want)
		}
	}
}

// TestNewNeedsNoHangUpParametersWithAutoHangUpOff checks the call SID and the
// credentials are asked for only when the serializer is going to use them.
func TestNewNeedsNoHangUpParametersWithAutoHangUpOff(t *testing.T) {
	t.Parallel()
	off := false
	s, err := New(streamSID, Config{AutoHangUp: &off})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Setup(processor.Setup{}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
}

// TestAutoHangUp checks the REST hang-up: it targets the configured call SID,
// authorizes with the account credentials, and fires once.
func TestAutoHangUp(t *testing.T) {
	t.Parallel()
	srv, got := hangupServer(t)
	s := started(t, Config{
		AccountSID: "AC123",
		AuthToken:  "token",
		HTTPClient: redirectToServer(srv),
	})

	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}

	var req *http.Request
	select {
	case req = <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("no hang-up request arrived")
	}

	if req.Method != http.MethodPost {
		t.Errorf("method = %s, want POST", req.Method)
	}
	if want := "/2010-04-01/Accounts/AC123/Calls/call-1.json"; req.URL.Path != want {
		t.Errorf("path = %q, want %q", req.URL.Path, want)
	}
	user, pass, ok := req.BasicAuth()
	if !ok || user != "AC123" || pass != "token" {
		t.Errorf("basic auth = (%q, %q, %v), want the account credentials", user, pass, ok)
	}
	if got := req.PostFormValue("Status"); got != "completed" {
		t.Errorf("Status = %q, want completed", got)
	}

	// A CancelFrame after the EndFrame must not hang the call up twice.
	if _, err := s.Serialize(frames.NewCancelFrame()); err != nil {
		t.Fatalf("serialize cancel: %v", err)
	}
	select {
	case <-got:
		t.Error("hang-up fired twice")
	case <-time.After(200 * time.Millisecond):
	}
}

// TestNoHangUpWithAutoHangUpOff checks a serializer told not to end the call
// does not reach the API.
func TestNoHangUpWithAutoHangUpOff(t *testing.T) {
	t.Parallel()
	off := false
	srv, got := hangupServer(t)
	s := started(t, Config{AccountSID: "AC123", AuthToken: "token", AutoHangUp: &off, HTTPClient: redirectToServer(srv)})

	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}
	select {
	case <-got:
		t.Error("hang-up should not have been attempted")
	case <-time.After(200 * time.Millisecond):
	}
}

// TestNewDefaultsHTTPClient checks a caller that supplies no client still gets a
// usable one.
func TestNewDefaultsHTTPClient(t *testing.T) {
	t.Parallel()
	if started(t, Config{}).http != http.DefaultClient {
		t.Error("a nil HTTPClient should fall back to http.DefaultClient")
	}
}

// TestConvertsBetweenWireAndPipelineRates is the point of the codec. Twilio is
// 8 kHz μ-law and always will be, but a pipeline that runs at 8 kHz throughout
// hands 8 kHz to its transcriber and asks its voice for 8 kHz back. Converting
// once at each edge lets everything between them run at a rate it is happier
// with.
func TestConvertsBetweenWireAndPipelineRates(t *testing.T) {
	t.Parallel()
	const pipelineRate = 16000
	up := ready(t, Config{}, pipelineRate)

	// Inbound: 8 kHz on the wire arrives as 16 kHz in the pipeline, so twice the
	// samples, and the frame says so.
	const (
		wireSamples = 160 // 20ms at 8kHz
		// Enough audio that the filter length the resampler keeps in flight is
		// a small fraction of it, so what is measured is the steady-state rate
		// ratio rather than the startup transient.
		chunks = 200
	)
	ulaw := make([]byte, wireSamples)
	payload := base64.StdEncoding.EncodeToString(ulaw)

	var got int
	for range chunks {
		f, err := wstest.OnlyFrame(up.Deserialize([]byte(`{"event":"media","media":{"payload":"` + payload + `"}}`)))
		if err != nil {
			t.Fatalf("deserialize media: %v", err)
		}
		if f == nil {
			continue // the resampler is still holding the filter delay back
		}
		af, ok := f.(*frames.InputAudioRawFrame)
		if !ok {
			t.Fatalf("media frame type = %T, want *frames.InputAudioRawFrame", f)
		}
		if af.SampleRate != pipelineRate {
			t.Fatalf("frame sample rate = %d, want the pipeline's %d", af.SampleRate, pipelineRate)
		}
		got += len(af.Audio) / 2
	}
	if want := chunks * wireSamples * pipelineRate / wireRate; got < want*9/10 || got > want*11/10 {
		t.Errorf("inbound produced %d samples, want about %d", got, want)
	}

	// Outbound: 16 kHz from the pipeline leaves as 8 kHz on the wire, so half
	// the samples, and one byte each once companded.
	const pipelineSamples = 320 // 20ms at 16kHz
	sent := 0
	for range chunks {
		msg, err := serialized(up.Serialize(frames.NewTTSAudioRawFrame(make([]byte, pipelineSamples*2), pipelineRate, 1)))
		if err != nil {
			t.Fatalf("serialize: %v", err)
		}
		if msg == nil {
			continue // nothing to send yet
		}
		var out mediaOut
		if err := json.Unmarshal(msg, &out); err != nil {
			t.Fatalf("unmarshal media: %v", err)
		}
		raw, err := base64.StdEncoding.DecodeString(out.Media.Payload)
		if err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		sent += len(raw)
	}
	if want := chunks * pipelineSamples * wireRate / pipelineRate; sent < want*9/10 || sent > want*11/10 {
		t.Errorf("outbound produced %d μ-law bytes, want about %d", sent, want)
	}
}

// TestAudioRoundTripsThroughThePipelineRate checks the two conversions are
// inverses: what the pipeline sends comes back at the rate and length it left
// at, so a leg running above the wire rate is not quietly stretched or clipped.
func TestAudioRoundTripsThroughThePipelineRate(t *testing.T) {
	t.Parallel()
	const pipelineRate = 16000
	s := ready(t, Config{}, pipelineRate)

	// A sine, so the check is on audio rather than on silence, which survives
	// any conversion. Long enough that the filter length each of the two
	// conversions holds in flight is a small part of it.
	const samples = 32000 // 2s at 16kHz
	in := make([]byte, samples*2)
	for i := range samples {
		v := int16(8000 * math.Sin(2*math.Pi*440*float64(i)/pipelineRate))
		binary.LittleEndian.PutUint16(in[i*2:], uint16(v))
	}

	msg, err := serialized(s.Serialize(frames.NewTTSAudioRawFrame(in, pipelineRate, 1)))
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	if msg == nil {
		t.Fatal("200ms of audio produced no message")
	}

	f, err := wstest.OnlyFrame(s.Deserialize(msg))
	if err != nil {
		t.Fatalf("deserialize: %v", err)
	}
	af, ok := f.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("frame type = %T, want *frames.InputAudioRawFrame", f)
	}
	if af.SampleRate != pipelineRate {
		t.Errorf("sample rate = %d, want %d", af.SampleRate, pipelineRate)
	}
	// Both directions hold a filter length back, so the round trip is a little
	// short of what went in rather than exactly it.
	if got := len(af.Audio) / 2; got < samples*8/10 || got > samples {
		t.Errorf("round trip returned %d samples of %d sent", got, samples)
	}
}

// TestSerializeApplicationMessage covers the message path: a message the
// pipeline addresses to the client is sent as the provider's own JSON, and an
// RTVI message is not. RTVI is the protocol a browser client speaks, and Twilio
// expects its own control messages on this socket.
func TestSerializeApplicationMessage(t *testing.T) {
	t.Parallel()
	s := started(t, Config{})

	out, err := serialized(s.Serialize(frames.NewOutputTransportMessageUrgentFrame(
		map[string]any{"event": "provider-control"})))
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("Serialize produced %q: %v", out, err)
	}
	if got["event"] != "provider-control" {
		t.Errorf("Serialize = %q, want the provider's own message", out)
	}

	rtviMsg := rtvi.Message{Label: rtvi.MessageLabel, Type: rtvi.TypeBotReady}
	out, err = serialized(s.Serialize(frames.NewOutputTransportMessageUrgentFrame(rtviMsg)))
	if err != nil || out != nil {
		t.Errorf("Serialize(RTVI message) = %q, %v; want nil, nil", out, err)
	}
}

// errSeveralPayloads is a frame serialized to more payloads than the one a
// test expects.
var errSeveralPayloads = errors.New("serialized to several payloads, want one")

// serialized unwraps a serializer result to the bytes of its one payload, nil
// for none. These tests are about the wire format, not about how the message
// carrying it is framed.
func serialized(payloads []wsserver.Message, err error) ([]byte, error) {
	if err != nil || len(payloads) == 0 {
		return nil, err
	}
	if len(payloads) > 1 {
		return nil, fmt.Errorf("%w: %d", errSeveralPayloads, len(payloads))
	}
	return payloads[0].Data, nil
}

// hungServer stands in for a REST API that accepts the hang-up and never
// answers. released is closed once the client gives up on the request.
func hungServer(t *testing.T) (srv *httptest.Server, arrived, released chan struct{}) {
	t.Helper()
	arrived, released = make(chan struct{}), make(chan struct{})
	stop := make(chan struct{})
	srv = httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// The body is read first: only then does the server watch the
		// connection, and so see the client hang up.
		_, _ = io.Copy(io.Discard, r.Body)
		close(arrived)
		select {
		case <-r.Context().Done():
			close(released)
		case <-stop:
		}
	}))
	// Cleanups run last first, so the handler is let go before the server
	// waits for it to return.
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stop) })
	return srv, arrived, released
}

// The hang-up is authorized by an API key in place of the auth token: the key
// is the Basic Auth login, and the account stays in the URL, on the default
// host and on a base URL alike.
func TestHangUpWithAnAPIKey(t *testing.T) {
	t.Parallel()
	for _, viaBaseURL := range []bool{false, true} {
		srv, got := hangupServer(t)
		cfg := Config{AccountSID: "AC123", APIKeySID: "SK456", APIKeySecret: "secret"}
		if viaBaseURL {
			cfg.BaseURL = srv.URL
		} else {
			cfg.HTTPClient = redirectToServer(srv)
		}
		s := started(t, cfg)
		if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
			t.Fatalf("serialize end: %v", err)
		}
		select {
		case r := <-got:
			user, pass, ok := r.BasicAuth()
			if !ok || user != "SK456" || pass != "secret" {
				t.Errorf("basic auth = %q/%q (%v), want the API key", user, pass, ok)
			}
			if !strings.Contains(r.URL.Path, "/Accounts/AC123/") {
				t.Errorf("path = %s, want the account in it", r.URL.Path)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("no hang-up request")
		}
	}
}

// The credentials are the auth token or a whole API key, exactly one of them.
func TestHangUpCredentialRules(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		cfg  Config
		want error
		says string
	}{
		{"auth token alone", Config{AuthToken: "t"}, nil, ""},
		{"api key pair alone", Config{APIKeySID: "SK1", APIKeySecret: "s"}, nil, ""},
		{"api key sid without secret", Config{APIKeySID: "SK1"}, ErrHangUpCredentialsConflict, "missing APIKeySecret"},
		{"api key secret without sid", Config{APIKeySecret: "s"}, ErrHangUpCredentialsConflict, "missing APIKeySID"},
		{"token and sid", Config{AuthToken: "t", APIKeySID: "SK1"}, ErrHangUpCredentialsConflict, "not both"},
		{"token and secret", Config{AuthToken: "t", APIKeySecret: "s"}, ErrHangUpCredentialsConflict, "not both"},
		{
			"token and full pair",
			Config{AuthToken: "t", APIKeySID: "SK1", APIKeySecret: "s"},
			ErrHangUpCredentialsConflict, "not both",
		},
		{"no credentials", Config{}, ErrHangUpCredentials, "AuthToken or APIKeySID + APIKeySecret"},
	}
	for _, tc := range cases {
		cfg := tc.cfg
		cfg.CallSID, cfg.AccountSID = callSID, "AC1"
		s, err := New(streamSID, cfg)
		switch {
		case tc.want == nil && (err != nil || s == nil):
			t.Errorf("%s: New = %v, %v; want a serializer", tc.name, s, err)
		case tc.want != nil && (!errors.Is(err, tc.want) || !strings.HasSuffix(err.Error(), tc.says)):
			t.Errorf("%s: New = %v, want %v ending %q", tc.name, err, tc.want, tc.says)
		}
	}
}

// TestHangUpIsBoundedAgainstAHungAPI checks a hang-up the API never answers is
// given up on once its timeout passes. Left unbounded, the request would hold
// the frame ending the run, and a connection, for as long as the API stays
// silent.
func TestHangUpIsBoundedAgainstAHungAPI(t *testing.T) {
	saved := hangUpTimeout
	hangUpTimeout = 100 * time.Millisecond
	t.Cleanup(func() { hangUpTimeout = saved })

	srv, arrived, released := hungServer(t)
	s := started(t, Config{AccountSID: "AC123", AuthToken: "token", HTTPClient: redirectToServer(srv)})

	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
			t.Errorf("serialize end: %v", err)
		}
	}()

	for _, step := range []struct {
		name string
		ch   chan struct{}
	}{
		{"the hang-up request to arrive", arrived},
		{"the hang-up request to be given up on", released},
		{"Serialize to return", done},
	} {
		select {
		case <-step.ch:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for %s", step.name)
		}
	}
}

// TestHangUpFinishesBeforeTheEndingFrameIsSerialized checks the hang-up is made
// inline: by the time the frame ending the run has been serialized, the call
// has been ended, rather than a request being left in flight behind it.
func TestHangUpFinishesBeforeTheEndingFrameIsSerialized(t *testing.T) {
	t.Parallel()
	srv, got := hangupServer(t)
	s := started(t, Config{AccountSID: "AC123", AuthToken: "token", HTTPClient: redirectToServer(srv)})

	if _, err := s.Serialize(frames.NewEndFrame()); err != nil {
		t.Fatalf("serialize end: %v", err)
	}
	select {
	case <-got:
	default:
		t.Fatal("Serialize returned before the hang-up request was made")
	}
}

// encodeULaw encodes pcm as μ-law, failing the test on an error.
func encodeULaw(t *testing.T, pcm []byte) []byte {
	t.Helper()
	out, err := g711.EncodeULaw(pcm)
	if err != nil {
		t.Fatalf("encode μ-law: %v", err)
	}
	return out
}
