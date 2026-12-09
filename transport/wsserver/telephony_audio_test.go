package wsserver_test

import (
	"testing"

	"github.com/gojargo/jargo/frames"
)

// TestEveryKindOfAudioIsSent checks a telephony serializer sends any audio
// frame it is handed, input audio as well as output audio.
func TestEveryKindOfAudioIsSent(t *testing.T) {
	t.Parallel()
	for name, s := range telephonySerializers(t) {
		for _, f := range []frames.Frame{
			frames.NewOutputAudioRawFrame(make([]byte, 320), 8000, 1),
			frames.NewTTSAudioRawFrame(make([]byte, 320), 8000, 1),
			frames.NewInputAudioRawFrame(make([]byte, 320), 8000, 1),
		} {
			m, err := s.Serialize(f)
			if err != nil || m.Empty() {
				t.Errorf("%s: Serialize(%T) = %q, %v; want the audio sent", name, f, m.Data, err)
			}
		}
	}
}
