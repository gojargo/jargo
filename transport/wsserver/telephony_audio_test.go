package wsserver_test

import (
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestOnlyTheBotsAudioIsSent checks a telephony serializer sends any kind of
// output audio it is handed, and no input audio: the output hands every frame
// it writes to the serializer, and only the bot's audio goes to the call.
func TestOnlyTheBotsAudioIsSent(t *testing.T) {
	t.Parallel()
	for name, s := range telephonySerializers(t) {
		for _, f := range []frames.Frame{
			frames.NewOutputAudioRawFrame(make([]byte, 320), 8000, 1),
			frames.NewTTSAudioRawFrame(make([]byte, 320), 8000, 1),
		} {
			payloads, err := s.Serialize(f)
			if err != nil || len(payloads) != 1 {
				t.Errorf("%s: Serialize(%T) = %d payloads, %v; want the audio sent", name, f, len(payloads), err)
			}
		}
		f := frames.NewInputAudioRawFrame(make([]byte, 320), 8000, 1)
		if payloads, err := s.Serialize(f); err != nil || len(payloads) != 0 {
			t.Errorf("%s: Serialize(%T) = %d payloads, %v; want nothing sent", name, f, len(payloads), err)
		}
	}
}
