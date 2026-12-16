package wsserver_test

// A DTMF digit that is not one of the twelve keypad keys is dropped, not pushed
// as a keypress.

import (
	"testing"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/wstest"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
	"github.com/gojargo/jargo/transport/wsserver/exotel"
	"github.com/gojargo/jargo/transport/wsserver/plivo"
	"github.com/gojargo/jargo/transport/wsserver/telnyx"
	"github.com/gojargo/jargo/transport/wsserver/twilio"
)

// telephonySerializers is every telephony serializer, set up at 8 kHz.
func telephonySerializers(t *testing.T) map[string]wsserver.Serializer {
	t.Helper()
	off := false
	tx, err := telnyx.New("stream-1", telnyx.EncodingPCMU, telnyx.EncodingPCMU, telnyx.Config{AutoHangUp: &off})
	if err != nil {
		t.Fatalf("telnyx: %v", err)
	}
	tw, err := twilio.New("stream-1", twilio.Config{AutoHangUp: &off})
	if err != nil {
		t.Fatalf("twilio: %v", err)
	}
	pl, err := plivo.New("stream-1", plivo.Config{AutoHangUp: &off})
	if err != nil {
		t.Fatalf("plivo: %v", err)
	}
	all := map[string]wsserver.Serializer{
		"twilio": tw,
		"telnyx": tx,
		"plivo":  pl,
		"exotel": exotel.New("stream-1", exotel.Config{}),
	}
	for name, s := range all {
		if err := s.Setup(processor.Setup{AudioInSampleRate: 8000, AudioOutSampleRate: 8000}); err != nil {
			t.Fatalf("%s: setup: %v", name, err)
		}
	}
	return all
}

func TestDeserializeDropsANonKeypadDigit(t *testing.T) {
	t.Parallel()
	for name, s := range telephonySerializers(t) {
		for _, digit := range []string{"A", "D", "x", "12", ""} {
			f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"dtmf","dtmf":{"digit":"` + digit + `"}}`)))
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if f != nil {
				t.Errorf("%s: digit %q became %T, want nothing", name, digit, f)
			}
		}
		f, err := wstest.OnlyFrame(s.Deserialize([]byte(`{"event":"dtmf","dtmf":{"digit":"#"}}`)))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if d, ok := f.(*frames.InputDTMFFrame); !ok || d.Button != frames.KeypadPound {
			t.Errorf("%s: # became %T %+v, want the keypress", name, f, f)
		}
	}
}
