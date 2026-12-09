// Package jambonz is the wsserver.Serializer for the WebSocket protocol of the
// jambonz listen verb (https://docs.jambonz.org/verbs/verbs/listen), which
// forks call audio to a WebSocket, with bidirectionalAudio providing the
// return path. Its wire differs from the other telephony providers' in five
// ways:
//
//   - Audio has no envelope. It arrives and leaves as raw 16-bit signed
//     little-endian mono PCM in binary messages, not base64 inside a JSON
//     event.
//   - Text and audio share the socket. The first text message is the preamble;
//     later ones are events. With passDtmf set, a digit arrives as
//     {"event":"dtmf","dtmf":"5",...}, and mark and playDone replies arrive the
//     same way. Only the first is read as the preamble, so an event cannot
//     overwrite the call's identifiers.
//   - The audio geometry is per call. The verb's sampleRate and mixType are
//     stated by jambonz in the JSON preamble it sends before any audio, so both
//     are read from the connection rather than configured. The return path's
//     rate is not in the preamble. Only mono is handled: stereo sends both legs
//     as two interleaved channels, which read as mono would play at double
//     speed with the channels alternating, and mixed is a single channel
//     holding both legs summed, which carries the bot's own audio back to it.
//   - The bot can end the call. Sending disconnect ends the listen verb, after
//     which jambonz runs the verb's actionHook if it has one and otherwise
//     hangs up. No API credentials are involved.
//   - Interruptions need no gap. killAudio flushes playing and buffered audio,
//     and jambonz reads the socket on a single loop, so binary messages sent
//     after it are queued normally rather than racing it.
//
// The verb needs three things set explicitly:
//
//	{
//	    "verb": "listen",
//	    "url": "wss://your-bot.example.com/ws",
//	    "sampleRate": 16000,
//	    "mixType": "mono",
//	    "bidirectionalAudio": {
//	        "enabled": true,
//	        "streaming": true,
//	        "sampleRate": 16000
//	    }
//	}
//
// streaming defaults to false, and binary audio sent back is ignored entirely
// while it is; nothing reports this, the caller simply hears nothing.
// sampleRate defaults to 8000; the other allowed values are 16000, 24000, 48000
// and 64000. bidirectionalAudio.sampleRate has no default: omitted, the audio
// sent back is read at the call's negotiated codec rate (8 kHz for PCMU and
// PCMA, higher for a wideband codec), so it depends on the carrier and should
// always be stated.
//
// jambonz reads the audio sent back at bidirectionalAudio.sampleRate, whatever
// sampleRate is, and nothing on the connection reports it. The serializer sends
// at the sampleRate it read from the preamble unless Config.Audio sets
// AudioOutSampleRate. So set bidirectionalAudio.sampleRate to the same value as
// sampleRate, or set AudioOutSampleRate to it. Mismatched, playback runs fast
// or slow.
package jambonz

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"strconv"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/jsonmsg"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/transport/wsserver"
)

// Serializer implements wsserver.Serializer, and wsserver.MessageDeserializer
// to tell the audio, which comes as binary, from the preamble and the events,
// which come as text.
var (
	_ wsserver.Serializer          = (*Serializer)(nil)
	_ wsserver.MessageDeserializer = (*Serializer)(nil)
)

// mixTypeMono is the only channel layout whose audio the serializer reads.
const mixTypeMono = "mono"

// Config configures the jambonz serializer.
type Config struct {
	// Audio configures the conversion between the audio on the wire and the
	// rate the pipeline runs at. Leave AudioInSampleRate at zero so the rate
	// jambonz forks at is taken from the connection's preamble, which is what
	// the listen verb actually negotiated; set it to override that rate.
	// AudioOutSampleRate is the rate jambonz reads the audio sent back at, the
	// verb's bidirectionalAudio.sampleRate; leave it at zero to send at the
	// preamble's rate, which is right when the verb sets both rates to the same
	// value.
	Audio wsserver.AudioConfig
	// DisconnectOnEnd sends disconnect when the pipeline sends an EndFrame or
	// CancelFrame, which ends the listen verb so jambonz runs the verb's
	// actionHook or hangs up. Unlike a REST hang-up it needs no API
	// credentials.
	//
	// Nil, the default, sends it. Set it to false for an application that ends
	// the verb itself, or wants the call to outlive the pipeline.
	DisconnectOnEnd *bool
}

// disconnectOnEnd reports whether the verb is ended when the pipeline
// finishes, which it is unless the configuration says otherwise.
func (c Config) disconnectOnEnd() bool { return c.DisconnectOnEnd == nil || *c.DisconnectOnEnd }

// Serializer implements wsserver.Serializer for the jambonz listen verb, for
// one connection.
type Serializer struct {
	wsserver.BaseSerializer

	cfg   Config
	codec *wsserver.Codec

	callSID  string
	traceID  string
	callMeta map[string]any
	// preambleSeen is set by the first text message. jambonz sends exactly one
	// preamble, immediately, and every text message after it is an event, so
	// a DTMF digit must never be read as one and replace the call's
	// identifiers.
	preambleSeen bool
	// disconnectSent is set once disconnect is sent. An EndFrame and a
	// CancelFrame can both arrive on one shutdown, and a second disconnect
	// would be written to a socket jambonz has closed.
	disconnectSent bool
	mixType        string
	// warnedMixType is set once an unusable mixType has been reported. The
	// preamble arrives once but audio arrives fifty times a second, so it is
	// reported once rather than per message.
	warnedMixType bool
}

// New builds a jambonz serializer. The wire rates Config.Audio leaves at zero
// are taken from the preamble when it arrives; until then audio that has no
// rate to be converted at is dropped.
func New(cfg Config) *Serializer {
	return &Serializer{
		cfg:      cfg,
		codec:    wsserver.NewCodec(cfg.Audio, 0),
		callMeta: map[string]any{},
	}
}

// Setup learns the pipeline's sample rate, so the PCM jambonz sends can be
// converted to it and back.
func (s *Serializer) Setup(st processor.Setup) error {
	s.codec.Setup(st)
	return nil
}

// AudioInSampleRate is the rate jambonz is forking this call at, configured or
// read from the preamble, or zero before the preamble when none is configured.
func (s *Serializer) AudioInSampleRate() int { return s.codec.AudioInSampleRate() }

// AudioOutSampleRate is the rate jambonz reads the bot's audio at, configured
// or read from the preamble, or zero before the preamble when none is
// configured.
func (s *Serializer) AudioOutSampleRate() int { return s.codec.AudioOutSampleRate() }

// MixType is the channel layout jambonz stated in the preamble, or empty if it
// stated none.
func (s *Serializer) MixType() string { return s.mixType }

// CallSID is the jambonz call identifier, for correlating with jambonz logs.
func (s *Serializer) CallSID() string { return s.callSID }

// TraceID is the jambonz trace identifier, for correlating with jambonz logs.
func (s *Serializer) TraceID() string { return s.traceID }

// CallMeta is the whole preamble, for the fields the serializer does not
// expose, with its numbers as json.Number. It is a copy, so a caller cannot
// edit the serializer's own record of the call.
func (s *Serializer) CallMeta() map[string]any { return maps.Clone(s.callMeta) }

// Close releases the resamplers.
func (s *Serializer) Close() { s.codec.Close() }

// Serialize converts an outbound frame to a jambonz message. Audio goes out as
// raw PCM in a binary message: a text message would be read by jambonz as a
// command rather than as audio. The disconnect and killAudio commands and
// application messages go out as JSON text.
func (s *Serializer) Serialize(f frames.Frame) (wsserver.Message, error) {
	switch f.(type) {
	case *frames.EndFrame, *frames.CancelFrame:
		if s.cfg.disconnectOnEnd() && !s.disconnectSent {
			s.disconnectSent = true
			return wsserver.TextMessage(json.Marshal(command{Type: "disconnect"}))
		}
		return wsserver.Message{}, nil
	}
	switch fr := f.(type) {
	case *frames.InterruptionFrame:
		s.codec.ResetOut()
		return wsserver.TextMessage(json.Marshal(command{Type: "killAudio"}))
	// Every kind of audio is sent the same way, so match the family rather
	// than each concrete frame.
	case frames.AudioFrame:
		return s.media(fr.AudioData())
	case frames.OutputTransportMessage:
		// RTVI is dropped here: it is the protocol a browser client speaks,
		// and jambonz would read it as a command.
		if s.ShouldIgnoreFrame(f) {
			return wsserver.Message{}, nil
		}
		return wsserver.TextMessage(json.Marshal(fr.TransportMessage()))
	default:
		return wsserver.Message{}, nil
	}
}

// DeserializeMessage converts a jambonz message to a frame: a binary message is
// audio, and a text message is the preamble or an event (see Deserialize).
//
// Audio becomes mono input audio at the pipeline's rate. It is dropped, and
// logged at warning, while there is no rate to read it at (no preamble has
// arrived and none is configured), and when the preamble stated a mixType
// other than mono, which is logged once.
func (s *Serializer) DeserializeMessage(m wsserver.Message) (frames.Frame, error) {
	if m.Binary {
		return s.deserializeAudio(m.Data)
	}
	return s.Deserialize(m.Data)
}

// Deserialize converts a jambonz text message to a frame. Audio comes as binary
// messages, which the transport hands to DeserializeMessage.
//
// The first text message is the preamble, which carries the negotiated audio
// geometry and the call's identifiers, and yields no frame. Every later one is
// an event: a DTMF digit yields the keypress, and anything else, a digit off
// the keypad and a message that is not JSON included, is logged at debug and
// yields no frame.
func (s *Serializer) Deserialize(data []byte) (frames.Frame, error) {
	if !s.preambleSeen {
		// Set whether or not it parses: jambonz sends one preamble and it is
		// this message, so a later event must never be read as one.
		s.preambleSeen = true
		s.handlePreamble(data)
		return nil, nil //nolint:nilnil // the preamble carries no frame
	}
	return s.handleEvent(data), nil
}

// deserializeAudio converts a binary message, which is the call's audio, to an
// audio frame at the pipeline's rate.
func (s *Serializer) deserializeAudio(data []byte) (frames.Frame, error) {
	if s.codec.AudioInSampleRate() <= 0 {
		slog.Warn("jambonz: dropping audio: no audio preamble has arrived yet")
		return nil, nil //nolint:nilnil // no rate to read the audio at
	}
	if s.mixType != "" && s.mixType != mixTypeMono {
		if !s.warnedMixType {
			s.warnedMixType = true
			// The two layouts are unusable for different reasons, and the
			// reason is what tells someone which setting to change.
			why := "it interleaves two channels, which read as mono plays at double speed " +
				"with the channels alternating"
			if s.mixType == "mixed" {
				why = "it is both legs summed into one channel, so it carries the bot's own audio " +
					"back to it"
			}
			slog.Warn("jambonz: dropping audio: jambonz is sending mixType="+strconv.Quote(s.mixType)+
				" and "+why+". Set mixType to \"mono\" on the listen verb.", "mix_type", s.mixType)
		}
		return nil, nil //nolint:nilnil // audio this layout cannot be read as
	}
	audio, err := s.codec.Decode(data, wsserver.EncodingLinear)
	if err != nil {
		return nil, err
	}
	if len(audio) == 0 {
		// No audio, or the conversion has nothing to emit yet: no frame.
		return nil, nil //nolint:nilnil // no audio to carry
	}
	return frames.NewInputAudioRawFrame(audio, s.codec.SampleRate(), 1), nil
}

// handleEvent reads a text message that arrived after the preamble.
func (s *Serializer) handleEvent(data []byte) frames.Frame {
	parsed, ok := decode(data)
	if !ok {
		slog.Debug("jambonz: ignoring an undecodable text message")
		return nil
	}
	event, ok := parsed.(map[string]any)
	if !ok {
		return nil
	}

	// The digit is keyed on "event" and carries the digit directly, rather
	// than nested under "dtmf" as {"digit": ...}.
	if event["event"] == "dtmf" {
		digit := event["dtmf"]
		if text, ok := digit.(string); ok {
			if key := frames.KeypadEntry(text); key.Valid() {
				return frames.NewInputDTMFFrame(key)
			}
		}
		slog.Debug("jambonz: ignoring a DTMF digit that is not on a keypad", "digit", digit)
		return nil
	}

	// mark and playDone replies, and anything jambonz adds later. Debug rather
	// than warning: these are normal traffic, not faults.
	name := event["type"]
	if !jsonmsg.Truthy(name) {
		name = event["event"]
	}
	slog.Debug("jambonz: ignoring an unhandled event", "event", name)
	return nil
}

// handlePreamble reads the JSON message jambonz sends before the audio starts.
func (s *Serializer) handlePreamble(data []byte) {
	parsed, ok := decode(data)
	if !ok {
		slog.Warn("jambonz: ignoring an undecodable text message")
		return
	}
	meta, ok := parsed.(map[string]any)
	if !ok {
		return
	}

	s.callMeta = meta
	s.callSID, _ = meta["callSid"].(string)
	s.traceID, _ = meta["traceId"].(string)

	if mixType, ok := meta["mixType"].(string); ok && mixType != "" {
		s.mixType = mixType
	}

	if n, ok := meta["sampleRate"].(json.Number); ok {
		if rate, err := strconv.Atoi(string(n)); err == nil && rate > 0 {
			s.codec.FillWireRate(rate)
			slog.Debug("jambonz: forking this call at " + strconv.Itoa(rate) + " Hz")
		}
	}
}

// decode parses a whole text message as one JSON value, numbers kept as
// json.Number so that an integer can be told from a fraction. It reports false
// for a message that is not JSON.
func decode(data []byte) (any, bool) {
	var parsed any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&parsed); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		return nil, false
	}
	return parsed, true
}

// media converts outgoing audio to the rate jambonz reads it at and sends it
// as raw PCM in a binary message. Audio is dropped, and logged at warning,
// while there is no rate to send it at.
func (s *Serializer) media(a *frames.AudioRawData) (wsserver.Message, error) {
	if s.codec.AudioOutSampleRate() <= 0 {
		slog.Warn("jambonz: dropping audio: no audio preamble has arrived yet")
		return wsserver.Message{}, nil
	}
	pcm, err := s.codec.Encode(a.Audio, a.SampleRate, wsserver.EncodingLinear)
	if err != nil {
		return wsserver.Message{}, err
	}
	if len(pcm) == 0 {
		// The conversion has nothing to emit yet; no audio, no message.
		return wsserver.Message{}, nil
	}
	return wsserver.BinaryMessage(pcm, nil)
}

// command is a control message sent to jambonz: disconnect to end the listen
// verb, killAudio to flush the audio playing and buffered.
type command struct {
	Type string `json:"type"`
}
