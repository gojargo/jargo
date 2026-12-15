// Package localaudio is a transport that captures from the local microphone and
// plays back through the local speaker, for running a bot on the same machine
// with no browser or telephony leg. It speaks the PulseAudio native protocol
// through the pure-Go github.com/jfreymuth/pulse client, so it stays cgo-free;
// it needs a running PulseAudio or PipeWire (pulse-compatible) server, which is
// the default on Linux desktops.
//
// Audio is 16-bit signed mono PCM. Capture runs at the pipeline's input rate and
// playback at its output rate; PulseAudio resamples to and from the device, so
// the pipeline can run at whatever rate its STT and TTS want.
package localaudio

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
	"github.com/jfreymuth/pulse"
	"github.com/jfreymuth/pulse/proto"
)

// Interface checks.
var (
	_ transport.Transport    = (*Transport)(nil)
	_ transport.InputDriver  = (*inputTransport)(nil)
	_ transport.OutputDriver = (*outputTransport)(nil)
)

// Default sample rates used when the StartFrame does not carry one.
const (
	defaultInRate  = 16000
	defaultOutRate = 24000
	// maxBufferSeconds bounds the playback backlog, so a stalled speaker cannot
	// grow the output buffer without limit.
	maxBufferSeconds = 10
)

// channelMap is the PulseAudio channel map of a stream of n interleaved
// channels: mono, stereo, or auxiliary channels beyond that.
func channelMap(n int) proto.ChannelMap {
	switch n = max(n, 1); n {
	case 1:
		return proto.ChannelMap{proto.ChannelMono}
	case 2:
		return proto.ChannelMap{proto.ChannelFrontLeft, proto.ChannelFrontRight}
	}
	m := make(proto.ChannelMap, n)
	for i := range m {
		m[i] = byte(proto.ChannelAux0 + i)
	}
	return m
}

// Config configures the local-audio transport.
type Config struct {
	// AppName is the client name PulseAudio shows for the streams; "" uses "jargo".
	AppName string
	// Params configures audio input and output; see transport.DefaultParams.
	Params transport.Params
	// InputDevice is the name of the PulseAudio source to capture from; ""
	// uses the default source.
	InputDevice string
	// OutputDevice is the name of the PulseAudio sink to play to; "" uses the
	// default sink.
	OutputDevice string
}

// Transport captures from the microphone and plays to the speaker over a single
// PulseAudio client connection.
type Transport struct {
	transport.BaseTransport
	client *pulse.Client
	in     *inputTransport
	out    *outputTransport
}

// New connects to the local PulseAudio server and builds the transport. It
// returns an error if no server is reachable.
func New(cfg Config) (*Transport, error) {
	name := cfg.AppName
	if name == "" {
		name = "jargo"
	}
	client, err := pulse.NewClient(pulse.ClientApplicationName(name))
	if err != nil {
		return nil, fmt.Errorf("localaudio: connect to PulseAudio: %w", err)
	}
	t := &Transport{
		Name:   "LocalAudioTransport",
		client: client,
		in:     newInput(client, cfg.Params, cfg.InputDevice),
		out:    newOutput(client, cfg.Params, cfg.OutputDevice),
	}
	t.in.Events().Register(transport.EventClientConnected, false)
	t.in.onClientConnected = t.onClientConnected
	return t, nil
}

// Events returns the registry of the events the transport raises. The local
// user is present from the start, so transport.EventClientConnected is raised
// once the input starts, with a nil client.
func (t *Transport) Events() *event.Registry { return t.in.Events() }

func (t *Transport) onClientConnected(ctx context.Context) {
	t.in.Events().Call(ctx, transport.EventClientConnected, t, nil)
}

// Input returns the input processor.
func (t *Transport) Input() processor.Processor { return t.in }

// Output returns the output processor.
func (t *Transport) Output() processor.Processor { return t.out }

// Close closes the PulseAudio connection. Call it after the pipeline stops.
func (t *Transport) Close() { t.client.Close() }

//
// Input: microphone capture
//

type inputTransport struct {
	*transport.BaseInput
	client *pulse.Client
	// device is the source to capture from, "" for the default.
	device string
	// onClientConnected raises the transport's client connected event.
	onClientConnected func(ctx context.Context)

	mu     sync.Mutex
	stream *pulse.RecordStream
	ctx    context.Context
}

func newInput(client *pulse.Client, params transport.Params, device string) *inputTransport {
	in := &inputTransport{client: client, device: device}
	in.BaseInput = transport.NewBaseInput("LocalAudioInput", params, in)
	return in
}

// StartReading opens the capture stream at the input sample rate and starts
// it, makes the input ready for its audio, then reports the local user
// connected.
func (in *inputTransport) StartReading(ctx context.Context) error {
	rate := in.SampleRate()
	if rate == 0 {
		rate = defaultInRate
	}
	in.mu.Lock()
	in.ctx = ctx
	in.mu.Unlock()

	// Talking to the sound server waits off the loop. The captured audio
	// arrives on the client's own goroutine, which only queues it.
	var (
		stream *pulse.RecordStream
		err    error
	)
	tasks.Await(func() {
		opts := []pulse.RecordOption{
			pulse.RecordSampleRate(rate),
			pulse.RecordChannels(channelMap(in.Params().AudioInChannels)),
		}
		if in.device != "" {
			var source *pulse.Source
			if source, err = in.client.SourceByID(in.device); err != nil {
				err = fmt.Errorf("find source %q: %w", in.device, err)
				return
			}
			opts = append(opts, pulse.RecordSource(source))
		}
		stream, err = in.client.NewRecord(pulse.Int16Writer(in.onSamples), opts...)
	})
	if err != nil {
		return fmt.Errorf("localaudio: open capture stream: %w", err)
	}
	in.mu.Lock()
	in.stream = stream
	in.mu.Unlock()
	tasks.Await(stream.Start)
	in.SetTransportReady(ctx)

	// The local user is present from the start.
	if in.onClientConnected != nil {
		in.onClientConnected(ctx)
	}
	in.PushClientConnected(ctx)
	return nil
}

// onSamples receives captured interleaved S16 samples from PulseAudio and
// pushes them downstream as an input audio frame.
func (in *inputTransport) onSamples(samples []int16) (int, error) {
	in.mu.Lock()
	ctx := in.ctx
	in.mu.Unlock()
	if ctx == nil || len(samples) == 0 {
		return len(samples), nil
	}
	rate := in.SampleRate()
	if rate == 0 {
		rate = defaultInRate
	}
	pcm := int16ToPCM(samples)
	in.PushAudioFrame(ctx, frames.NewInputAudioRawFrame(pcm, rate, max(in.Params().AudioInChannels, 1)))
	return len(samples), nil
}

// Cleanup cleans the input up, then stops and closes the capture stream. An
// end or a cancel leaves the stream open: the audio it captures after the
// audio task has stopped goes nowhere.
func (in *inputTransport) Cleanup(ctx context.Context) error {
	err := in.BaseInput.Cleanup(ctx)
	in.mu.Lock()
	stream := in.stream
	in.stream = nil
	in.mu.Unlock()
	if stream != nil {
		in.EventLoop().Run(func() {
			tasks.Await(func() {
				stream.Stop()
				stream.Close()
			})
		})
	}
	return err
}

//
// Output: speaker playback
//

type outputTransport struct {
	*transport.BaseOutput
	client *pulse.Client
	// device is the sink to play to, "" for the default.
	device string

	mu     sync.Mutex
	stream *pulse.PlaybackStream
	buf    []byte
}

func newOutput(client *pulse.Client, params transport.Params, device string) *outputTransport {
	out := &outputTransport{client: client, device: device}
	out.BaseOutput = transport.NewBaseOutput("LocalAudioOutput", params, out)
	return out
}

// ProcessFrame drops the buffered audio on a barge-in.
func (out *outputTransport) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := out.BaseOutput.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	if dir != processor.Downstream {
		return nil
	}
	if _, ok := f.(*frames.InterruptionFrame); ok {
		out.mu.Lock()
		out.buf = nil
		out.mu.Unlock()
	}
	return nil
}

// Cleanup closes the playback stream once the base output has stopped.
func (out *outputTransport) Cleanup(ctx context.Context) error {
	err := out.BaseOutput.Cleanup(ctx)
	out.closeStream()
	return err
}

// StartWriting opens the playback stream, so the device is running before the
// base starts queueing audio for it.
func (out *outputTransport) StartWriting(context.Context) error {
	return out.openStream()
}

func (out *outputTransport) openStream() error {
	rate := out.SampleRate()
	if rate == 0 {
		rate = defaultOutRate
	}
	// Talking to the sound server waits off the loop.
	var (
		stream *pulse.PlaybackStream
		err    error
	)
	tasks.Await(func() {
		opts := []pulse.PlaybackOption{
			pulse.PlaybackSampleRate(rate),
			pulse.PlaybackChannels(channelMap(out.Params().AudioOutChannels)),
		}
		if out.device != "" {
			var sink *pulse.Sink
			if sink, err = out.client.SinkByID(out.device); err != nil {
				err = fmt.Errorf("find sink %q: %w", out.device, err)
				return
			}
			opts = append(opts, pulse.PlaybackSink(sink))
		}
		stream, err = out.client.NewPlayback(pulse.Int16Reader(out.fill), opts...)
	})
	if err != nil {
		return fmt.Errorf("localaudio: open playback stream: %w", err)
	}
	out.mu.Lock()
	out.stream = stream
	out.mu.Unlock()
	tasks.Await(stream.Start)
	return nil
}

// drainPoll is how often WriteAudio rechecks the playback backlog while waiting
// for the device to take what it queued.
const drainPoll = 2 * time.Millisecond

// writeAudioFrame queues one chunk of S16 PCM for playback and waits until the device
// has taken all but the last chunk of it, so audio is written at the rate it
// plays rather than the rate it is produced. Without that wait a whole turn is
// queued at once, and a barge-in can only drop what the device has not already
// consumed.
//
// PulseAudio pulls through fill rather than accepting a blocking write, so the
// wait is on the backlog draining instead of on a write returning, polled with
// the rest of the session running in between. It ends early if the stream
// closes or the pipeline stops, so a stop is never held up.
func (out *outputTransport) writeAudioFrame(ctx context.Context, f frames.OutputAudioFrame) (bool, error) {
	pcm := f.AudioData().Audio

	out.mu.Lock()
	out.buf = append(out.buf, pcm...)
	if limit := maxBufferBytes(out.SampleRate(), out.Params().AudioOutChannels); len(out.buf) > limit {
		out.buf = out.buf[len(out.buf)-limit:]
	}
	out.mu.Unlock()

	// One chunk of slack, so the device always has something to pull and never
	// underruns between callbacks.
	for {
		out.mu.Lock()
		queued, open := len(out.buf), out.stream != nil
		out.mu.Unlock()
		if !open {
			// The device is gone, so what is buffered for it never plays.
			return false, nil
		}
		if queued <= len(pcm) {
			return true, nil
		}
		if err := tasks.Sleep(ctx, drainPoll); err != nil {
			return false, err
		}
	}
}

// WriteFrame plays audio on the output device; the device takes nothing else.
func (out *outputTransport) WriteFrame(ctx context.Context, f frames.Frame) (bool, error) {
	if af, ok := f.(frames.OutputAudioFrame); ok {
		return out.writeAudioFrame(ctx, af)
	}
	return false, nil
}

// fill supplies the next samples to PulseAudio, draining the queued PCM and
// padding any shortfall with silence so the stream keeps flowing.
func (out *outputTransport) fill(samples []int16) (int, error) {
	out.mu.Lock()
	n := 0
	for n < len(samples) && len(out.buf) >= 2 {
		samples[n] = int16(binary.LittleEndian.Uint16(out.buf))
		out.buf = out.buf[2:]
		n++
	}
	out.mu.Unlock()
	for i := n; i < len(samples); i++ {
		samples[i] = 0
	}
	return len(samples), nil
}

func (out *outputTransport) closeStream() {
	out.mu.Lock()
	stream := out.stream
	out.stream = nil
	out.buf = nil
	out.mu.Unlock()
	if stream != nil {
		tasks.Await(func() {
			stream.Stop()
			stream.Close()
		})
	}
}

// int16ToPCM packs native S16 samples into S16LE bytes, jargo's PCM layout.
func int16ToPCM(samples []int16) []byte {
	pcm := make([]byte, len(samples)*2)
	for i, s := range samples {
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(s))
	}
	return pcm
}

func maxBufferBytes(rate, channels int) int {
	if rate == 0 {
		rate = defaultOutRate
	}
	return rate * 2 * max(channels, 1) * maxBufferSeconds
}
