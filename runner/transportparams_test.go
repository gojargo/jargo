package runner

import (
	"context"
	"errors"
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/transport"
	"github.com/gojargo/jargo/transport/wsserver/evalws"
	"github.com/gojargo/jargo/transport/wsserver/protobuf"
)

// passFilter is an audio filter that passes audio through.
type passFilter struct{}

func (passFilter) Start(context.Context, int) error                              { return nil }
func (passFilter) Stop(context.Context) error                                    { return nil }
func (passFilter) Filter(_ context.Context, pcm []byte) ([]byte, error)          { return pcm, nil }
func (passFilter) ProcessFrame(context.Context, frames.FilterControlFrame) error { return nil }

func TestDefaultTransportParamsAudioOnWithoutParams(t *testing.T) {
	for _, key := range []string{"webrtc", "livekit"} {
		params, err := TransportParams{}.mediaParams(key, key, nil, nil)
		if err != nil || !params.AudioInEnabled || !params.AudioOutEnabled {
			t.Fatalf("%s: params = %+v, %v, want audio in and out", key, params, err)
		}
	}
}

func TestDefaultTransportParamsTelephonyGetsWebSocketParams(t *testing.T) {
	for _, key := range []string{"twilio", "telnyx", "plivo", "exotel", "amazon_connect", "websocket"} {
		params, err := TransportParams{}.webSocketParams(key, nil)
		if err != nil || !params.AudioInEnabled {
			t.Fatalf("%s: params = %+v, %v, want audio in", key, params, err)
		}
	}
}

func TestDefaultTransportParamsWebSocketClientGetsTheProtobufSerializer(t *testing.T) {
	params, err := TransportParams{}.webSocketParams("websocket", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := params.Serializer.(*protobuf.Serializer); !ok {
		t.Fatalf("serializer = %T, want the protobuf serializer", params.Serializer)
	}
	if params.AddWAVHeader {
		t.Fatal("AddWAVHeader set, want it off")
	}
}

func TestDefaultTransportParamsEvalGetsEvalParams(t *testing.T) {
	params, err := TransportParams{}.evalTransportParams(nil)
	if err != nil || params.Serializer == nil || !params.AudioInEnabled {
		t.Fatalf("params = %+v, %v, want eval params with audio and a serializer", params, err)
	}
}

func TestDefaultTransportParamsGivenParamsStillRequiredToHaveTheKey(t *testing.T) {
	given := TransportParams{WebRTC: func() transport.Params { return transport.Params{} }}
	if _, err := given.mediaParams("livekit", "LiveKit", given.LiveKit, nil); !errors.Is(err, ErrMissingTransportParams) {
		t.Fatalf("livekit err = %v, want ErrMissingTransportParams", err)
	}
	if _, err := given.webSocketParams("twilio", nil); !errors.Is(err, ErrMissingTransportParams) {
		t.Fatalf("twilio err = %v, want ErrMissingTransportParams", err)
	}
	if _, err := given.evalTransportParams(nil); !errors.Is(err, ErrMissingTransportParams) {
		t.Fatalf("eval err = %v, want ErrMissingTransportParams", err)
	}
}

func TestTransportOverridesApplyToEveryDefaultTransport(t *testing.T) {
	var filter passFilter
	set := []TransportOverride{func(p *transport.Params) { p.AudioInFilter = filter }}
	check := func(key string, p transport.Params) {
		t.Helper()
		if p.AudioInFilter != filter || !p.AudioInEnabled || !p.AudioOutEnabled {
			t.Errorf("%s: params = %+v, want the filter with audio in and out", key, p)
		}
	}
	for _, key := range []string{"webrtc", "livekit"} {
		p, err := TransportParams{}.mediaParams(key, key, nil, set)
		if err != nil {
			t.Fatal(err)
		}
		check(key, p)
	}
	for _, key := range []string{"websocket", "twilio"} {
		p, err := TransportParams{}.webSocketParams(key, set)
		if err != nil {
			t.Fatal(err)
		}
		check(key, p.Params.Params)
	}
	p, err := TransportParams{}.evalTransportParams(set)
	if err != nil {
		t.Fatal(err)
	}
	check("eval", p.Params.Params)
}

func TestTransportOverridesKeepTheTransportParamsAndTheirSettings(t *testing.T) {
	params, err := TransportParams{}.webSocketParams("websocket",
		[]TransportOverride{func(p *transport.Params) { p.VideoInEnabled = true }})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := params.Serializer.(*protobuf.Serializer); !ok || !params.VideoInEnabled {
		t.Fatalf("serializer = %T, video in = %v, want protobuf with video in", params.Serializer, params.VideoInEnabled)
	}
}

func TestTransportOverridesApplyOnTopOfGivenParams(t *testing.T) {
	given := TransportParams{WebRTC: func() transport.Params {
		return transport.Params{AudioInEnabled: true, AudioOutChannels: 2}
	}}
	params, err := given.mediaParams("webrtc", "WebRTC", given.WebRTC,
		[]TransportOverride{func(p *transport.Params) { p.AudioOutEnabled = true }})
	if err != nil {
		t.Fatal(err)
	}
	if !params.AudioInEnabled || !params.AudioOutEnabled || params.AudioOutChannels != 2 {
		t.Fatalf("params = %+v, want the given ones with audio out", params)
	}
}

func TestTransportOverridesWinOverGivenParams(t *testing.T) {
	given := TransportParams{WebRTC: func() transport.Params { return transport.Params{AudioInEnabled: true} }}
	params, err := given.mediaParams("webrtc", "WebRTC", given.WebRTC,
		[]TransportOverride{func(p *transport.Params) { p.AudioInEnabled = false }})
	if err != nil || params.AudioInEnabled {
		t.Fatalf("params = %+v, %v, want audio in off", params, err)
	}
}

func TestTransportOverridesEvalKeepsItsSerializer(t *testing.T) {
	params, err := TransportParams{}.evalTransportParams(
		[]TransportOverride{func(p *transport.Params) { p.VideoInEnabled = true }})
	if err != nil || params.Serializer == nil || !params.VideoInEnabled {
		t.Fatalf("params = %+v, %v, want the eval serializer with video in", params, err)
	}
}

func TestTransportOverridesAreValidated(t *testing.T) {
	_, err := TransportParams{}.mediaParams("webrtc", "WebRTC", nil, []TransportOverride{func(p *transport.Params) {
		p.VideoInSources = map[string]transport.VideoInSourceParams{"camera": {}}
	}})
	if err == nil {
		t.Fatal("video sources without video in accepted")
	}
}

func TestCreateTransportOverridesReachTheTransport(t *testing.T) {
	var filter passFilter
	args := telephonySocket(t, evalws.ConnectMessage(evalws.ConnectionFlags{}))
	tr, err := CreateTransport(context.Background(), args, TransportParams{},
		func(p *transport.Params) { p.AudioInFilter = filter })
	if err != nil {
		t.Fatal(err)
	}
	evalTr, ok := tr.(*evalws.Transport)
	if !ok {
		t.Fatalf("transport = %T, want the eval transport", tr)
	}
	if evalTr.Params().AudioInFilter != filter {
		t.Fatal("the override did not reach the transport")
	}
}
