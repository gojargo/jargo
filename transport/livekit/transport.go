package livekit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/gojargo/jargo/audio/opus"
	"github.com/gojargo/jargo/audio/resample"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/tasks"
	"github.com/gojargo/jargo/transport"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

// readDeadline bounds a blocking RTP read so the reading task can notice
// cancellation between packets.
const readDeadline = 500 * time.Millisecond

// Transport is a LiveKit room transport. It provides the input and output
// processors for a pipeline.
type Transport struct {
	transport.BaseTransport
	in  *inputTransport
	out *outputTransport
}

// options are the LiveKit-specific settings of a Transport.
type options struct {
	audioInUserTracks bool
	base              []transport.Option
}

// Option sets a LiveKit-specific setting of a Transport.
type Option func(*options)

// WithAudioInUserTracks says how several participants' audio enters the
// pipeline. Enabled, the default, each participant's audio is its own stream
// of UserAudioRawFrames tagged with their identity. All of these streams enter
// the pipeline through the one input transport, so a pipeline that runs a
// single speech-to-text and VAD should only receive one of them. Disabled, the
// participants' audio is mixed into a single stream of InputAudioRawFrames,
// which a pipeline with one speech-to-text and VAD can follow however many
// participants publish a microphone.
func WithAudioInUserTracks(enabled bool) Option {
	return func(o *options) { o.audioInUserTracks = enabled }
}

// WithInputName names the transport's input processor.
func WithInputName(name string) Option {
	return func(o *options) { o.base = append(o.base, transport.WithInputName(name)) }
}

// WithOutputName names the transport's output processor.
func WithOutputName(name string) Option {
	return func(o *options) { o.base = append(o.base, transport.WithOutputName(name)) }
}

// The participant events a LiveKit transport raises, with the participant's
// identity as their argument. It also raises transport.EventClientConnected and
// transport.EventClientDisconnected for the same arrivals and departures, with a
// Client, the way every transport reports its clients.
const (
	EventParticipantConnected    = "on_participant_connected"
	EventParticipantDisconnected = "on_participant_disconnected"
	// EventParticipantLeft fires on a departure with the identity and the
	// reason, "disconnected".
	EventParticipantLeft = "on_participant_left"
	// EventFirstParticipantJoined fires when the first other participant joins
	// the room, with their identity; again once the room has emptied.
	EventFirstParticipantJoined = "on_first_participant_joined"
	// EventDataReceived fires for every data packet, with its bytes and the
	// sender's identity ("" when a server sent it).
	EventDataReceived = "on_data_received"
	// EventAudioTrackSubscribed fires when the room subscribes to a
	// participant's audio track, with their identity.
	EventAudioTrackSubscribed = "on_audio_track_subscribed"
	// EventAudioTrackUnsubscribed fires when a participant's audio track is
	// unsubscribed, with their identity.
	EventAudioTrackUnsubscribed = "on_audio_track_unsubscribed"
)

// The room events a LiveKit transport raises.
const (
	// EventConnected fires once the bot is in the room and the transport is
	// running, with no argument.
	EventConnected = "on_connected"
	// EventDisconnected fires once the room has disconnected, whether the bot
	// left it or the server closed it, with no argument.
	EventDisconnected = "on_disconnected"
	// EventBeforeDisconnect fires just before the bot leaves the room as the
	// pipeline stops, while it is still connected, with no argument. Its
	// handlers run synchronously, so what they send still reaches the room.
	EventBeforeDisconnect = "on_before_disconnect"
	// EventDTMF fires for every key a caller presses on a SIP leg of the room,
	// with a DTMFEvent. A valid key also enters the pipeline as an
	// InputDTMFFrame.
	EventDTMF = "on_dtmf_event"
	// EventActiveSpeakerChanged fires when the room's loudest speaker changes,
	// with a Client naming them. The bot can be the speaker.
	EventActiveSpeakerChanged = "on_active_speaker_changed"
	// EventCallStateUpdated is registered for a handler to listen for a call's
	// state changing, with the state; LiveKit itself raises nothing for it.
	EventCallStateUpdated = "on_call_state_updated"
)

// Client is the client the client events carry: a participant in the room.
type Client struct {
	// ID is the participant's identity.
	ID string
}

// NewTransport builds a transport for the configured LiveKit room. The transport
// owns its connection to the room: it joins the room as the pipeline sets it up,
// and leaves it once both its input and its output have stopped.
func NewTransport(cfg Config, params transport.Params, opts ...Option) (*Transport, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return newTransport(newConnection(cfg, channels(params.AudioOutChannels)), params, opts...), nil
}

// newTransport builds a transport over conn.
func newTransport(conn *Connection, params transport.Params, opts ...Option) *Transport {
	o := options{audioInUserTracks: true}
	for _, opt := range opts {
		opt(&o)
	}
	t := &Transport{Name: "LiveKitTransport"}
	t.Apply(o.base...)
	t.in = newInput(conn, params, o, t.InputName)
	t.out = newOutput(conn, params, t.OutputName)
	ev := t.in.Events()
	for _, name := range []string{
		EventParticipantConnected, EventParticipantDisconnected, EventParticipantLeft,
		EventFirstParticipantJoined, EventDataReceived,
		EventAudioTrackSubscribed, EventAudioTrackUnsubscribed,
		EventConnected, EventDisconnected, EventDTMF, EventActiveSpeakerChanged, EventCallStateUpdated,
		transport.EventClientConnected, transport.EventClientDisconnected, transport.EventAppMessage,
	} {
		ev.Register(name, false)
	}
	ev.Register(EventBeforeDisconnect, true)
	// The room's own lifecycle is raised whether or not the input is still
	// reading: leaving the room comes as the pipeline stops.
	conn.OnBeforeDisconnect(func() {
		ev.Call(context.Background(), EventBeforeDisconnect, t.in)
	})
	conn.OnDisconnected(func() {
		ev.Call(context.Background(), EventDisconnected, t.in)
	})
	return t
}

// Input returns the input processor.
func (t *Transport) Input() processor.Processor { return t.in }

// Room is the LiveKit room the transport joins, for what the transport does not
// cover itself: the room's participants, or the statistics of its connection.
func (t *Transport) Room() *lksdk.Room { return t.in.conn.Room() }

// Events returns the registry of the events the transport raises.
func (t *Transport) Events() *event.Registry { return t.in.Events() }

// GetClientID returns the identity of the participant a client event carries,
// which is the participant id image requests take. A client that is not a
// Client has none.
func (t *Transport) GetClientID(client any) string {
	if c, ok := client.(Client); ok {
		return c.ID
	}
	return ""
}

// Output returns the output processor.
func (t *Transport) Output() processor.Processor { return t.out }

// ParticipantID is the bot's own identity in the room, "" before it joined.
func (t *Transport) ParticipantID() string { return t.in.conn.ParticipantID() }

// GetParticipants returns the identities of the other participants in the
// room.
func (t *Transport) GetParticipants() []string { return t.in.conn.GetParticipants() }

// GetParticipantMetadata returns what the room says about a participant, and
// the zero value for one not in it.
func (t *Transport) GetParticipantMetadata(participantID string) ParticipantMetadata {
	return t.in.conn.GetParticipantMetadata(participantID)
}

// SetMetadata sets the bot's own metadata in the room.
func (t *Transport) SetMetadata(metadata string) { t.in.conn.SetParticipantMetadata(metadata) }

// MuteParticipant stops the bot hearing a participant.
func (t *Transport) MuteParticipant(participantID string) error {
	return t.in.conn.MuteParticipant(participantID)
}

// UnmuteParticipant lets the bot hear a participant again.
func (t *Transport) UnmuteParticipant(participantID string) error {
	return t.in.conn.UnmuteParticipant(participantID)
}

// SendAudio queues audio on the output, to be played after what is queued
// already.
func (t *Transport) SendAudio(ctx context.Context, f *frames.OutputAudioRawFrame) error {
	var err error
	t.out.EventLoop().Run(func() { err = t.out.QueueFrame(ctx, f, processor.Downstream) })
	return err
}

// SendMessage sends message to the participant whose identity is
// participantID, or to the whole room when it is "", writing it right away.
func (t *Transport) SendMessage(ctx context.Context, message any, participantID string) error {
	_, err := t.out.WriteFrame(ctx, NewLiveKitOutputTransportMessageFrame(message, participantID))
	return err
}

// SendMessageUrgent is SendMessage with an urgent message frame.
func (t *Transport) SendMessageUrgent(ctx context.Context, message any, participantID string) error {
	_, err := t.out.WriteFrame(ctx, NewLiveKitOutputTransportMessageUrgentFrame(message, participantID))
	return err
}

func channels(n int) int {
	if n == 0 {
		return 1
	}
	return n
}

// The mix is made of 10 ms chunks, and waits for a participant with nothing
// buffered until another has 50 ms.
const (
	mixChunkMs   = 10
	mixMaxWaitMs = 50
)

// participantAudio is one decoded frame of a participant's audio at the
// codec's rate, or, with released set, word that their track is gone.
type participantAudio struct {
	participant string
	pcm         []byte
	released    bool
}

// inputTransport reads Opus RTP from every subscribed remote audio track,
// decodes it to PCM, and pushes it into the pipeline at the input sample rate:
// each participant's as UserAudioRawFrames, or all of them mixed into
// InputAudioRawFrames.
type inputTransport struct {
	*transport.BaseInput
	conn *Connection
	opts options

	// partMu guards participants and otherJoined.
	partMu sync.Mutex
	// participants are the other participants in the room.
	participants map[string]struct{}
	// otherJoined records that another participant has joined since the room
	// was last empty.
	otherJoined bool

	// audio carries every participant's decoded audio to the audio task, which
	// converts and pushes it, in the order it was decoded. mu guards it.
	audio *tasks.Queue[participantAudio]
	// audioInTask is the audio task.
	audioInTask *tasks.Task
	// resamplers convert each participant's audio from the 48 kHz the codec
	// decodes to into the rate the transport reads at, one each: a stream
	// resampler keeps filter state between calls, so sharing one would mix
	// the audio of participants who talk at once. Only the audio task touches
	// them.
	resamplers map[string]*resample.Resampler
	// mixer and mixedResampler serve the mixed stream, with user tracks off.
	mixer          *participantAudioMixer
	mixedResampler *resample.Resampler

	mu         sync.Mutex // guards audio, readCancel, readers and readerTasks
	readCancel context.CancelFunc
	// readers are the tasks reading each participant's track, by identity.
	readers map[string]*tasks.Task
	// readerTasks are every track reading task started, for StopReading to
	// wait for, the ones a newer track replaced included.
	readerTasks []*tasks.Task
}

func newInput(conn *Connection, params transport.Params, opts options, name string) *inputTransport {
	in := &inputTransport{conn: conn, opts: opts, participants: map[string]struct{}{}}
	in.BaseInput = transport.NewBaseInput("LiveKitInput", params, in, processor.WithName(name))
	return in
}

// Setup joins the room, or counts the input in when the output joined it first.
func (in *inputTransport) Setup(ctx context.Context, s processor.Setup) error {
	if err := in.BaseInput.Setup(ctx, s); err != nil {
		return err
	}
	if err := in.conn.connect(ctx); err != nil {
		return err
	}
	slog.Info("livekit: input connected")
	return nil
}

// StartReading starts the audio task, and has the connection's events handled
// from here on.
//
// The connection raises its events on goroutines of its own. Each is handled
// by a task of the session created for it, so what it pushes and the state it
// touches take turns with the session's tasks, in the order the events came.
func (in *inputTransport) StartReading(ctx context.Context) error {
	readCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	audio := tasks.NewQueue[participantAudio]()
	in.resamplers = map[string]*resample.Resampler{}
	in.mixer, in.mixedResampler = nil, nil
	in.mu.Lock()
	in.readCancel = cancel
	in.readers = map[string]*tasks.Task{}
	in.readerTasks = nil
	in.audio = audio
	in.mu.Unlock()
	in.audioInTask = in.CreateTask(readCtx, "audio_in_task_handler", func(ctx context.Context) {
		in.audioInTaskHandler(ctx, audio)
	})

	// handle runs fn as a task of the session, unless the input has stopped
	// reading. fn works under readCtx, which outlives the task, as what it
	// raises and pushes may.
	handle := func(name string, fn func()) {
		if readCtx.Err() != nil {
			return
		}
		in.CreateTask(readCtx, name, func(context.Context) { fn() })
	}
	// handleAlways is handle for an event reported even once the input has
	// stopped reading, under a context that is never canceled.
	detached := context.WithoutCancel(readCtx)
	handleAlways := func(name string, fn func()) {
		in.CreateTask(detached, name, func(context.Context) { fn() })
	}

	in.conn.OnAudioTrack(func(track *webrtc.TrackRemote, participant string) {
		handle("on_track_subscribed", func() {
			in.Events().Call(readCtx, EventAudioTrackSubscribed, in, participant)
			// Nothing would take the decoded audio without audio input.
			if !in.Params().AudioInEnabled {
				return
			}
			in.readTrack(readCtx, audio, track, participant)
		})
	})
	in.conn.OnAudioTrackUnsubscribed(func(participant string) {
		// Queued at once, behind the audio already decoded, so the
		// participant's resampler goes after the last of their audio.
		audio.Put(participantAudio{participant: participant, released: true})
		handleAlways("on_track_unsubscribed", func() {
			in.Events().Call(detached, EventAudioTrackUnsubscribed, in, participant)
		})
	})
	in.conn.OnActiveSpeakerChanged(func(identity string) {
		handle("on_active_speaker_changed", func() {
			in.Events().Call(readCtx, EventActiveSpeakerChanged, in, Client{ID: identity})
		})
	})

	in.conn.OnMessage(func(raw []byte, sender string) {
		handle("on_data_received", func() { in.dataReceived(readCtx, raw, sender) })
	})
	// A key a SIP caller presses becomes a frame, so the DTMF aggregator works
	// on a LiveKit call the same way it does on a telephony one.
	in.conn.OnDTMF(func(e DTMFEvent) {
		handle("on_sip_dtmf_received", func() { in.dtmfReceived(readCtx, e) })
	})

	// The bot is a participant in the room like any other, and it joined as the
	// transport was set up, before frames could flow. So the join is reported
	// here rather than waited for: by the time the input reads, it has already
	// happened.
	in.PushBotConnected(readCtx)
	in.Events().Call(readCtx, EventConnected, in)

	in.conn.OnParticipantConnected(func(identity string) {
		handle("on_participant_connected", func() { in.participantConnected(readCtx, identity) })
	})
	in.conn.OnParticipantDisconnected(func(identity string) {
		handleAlways("on_participant_disconnected", func() { in.participantDisconnected(detached, identity) })
	})
	return nil
}

// dtmfReceived raises a key a SIP caller pressed and, when it is a keypad key,
// pushes it into the pipeline so the DTMF aggregator works on a LiveKit call the
// way it does on a telephony one.
func (in *inputTransport) dtmfReceived(ctx context.Context, e DTMFEvent) {
	in.Events().Call(ctx, EventDTMF, in, e)
	button := frames.KeypadEntry(e.Tone)
	if !button.Valid() {
		slog.Warn("livekit: ignoring an unsupported DTMF tone", "tone", e.Tone)
		return
	}
	_ = in.PushFrame(ctx, frames.NewInputDTMFFrame(button), processor.Downstream)
}

// participantConnected reports a participant in the room, and whether they are
// the first.
func (in *inputTransport) participantConnected(ctx context.Context, identity string) {
	slog.Info("livekit: participant connected", "participant", identity)
	ev := in.Events()
	ev.Call(ctx, EventParticipantConnected, in, identity)
	// Also reported as a client, the way every transport reports its clients.
	ev.Call(ctx, transport.EventClientConnected, in, Client{ID: identity})
	in.PushClientConnected(ctx)

	in.partMu.Lock()
	in.participants[identity] = struct{}{}
	first := !in.otherJoined
	in.otherJoined = true
	in.partMu.Unlock()
	if first {
		ev.Call(ctx, EventFirstParticipantJoined, in, identity)
	}
}

// participantDisconnected reports a participant leaving the room. Once nobody
// else is left, the next arrival is the first again.
func (in *inputTransport) participantDisconnected(ctx context.Context, identity string) {
	slog.Info("livekit: participant disconnected", "participant", identity)
	in.PushClientDisconnected(ctx, identity)
	ev := in.Events()
	ev.Call(ctx, EventParticipantDisconnected, in, identity)
	ev.Call(ctx, EventParticipantLeft, in, identity, "disconnected")
	ev.Call(ctx, transport.EventClientDisconnected, in, Client{ID: identity})

	in.partMu.Lock()
	delete(in.participants, identity)
	if len(in.participants) == 0 {
		in.otherJoined = false
	}
	in.partMu.Unlock()
}

// dataReceived handles a data packet. One holding a JSON object is an
// application message: it enters the pipeline and is raised as one. Every
// packet is raised as data received.
func (in *inputTransport) dataReceived(ctx context.Context, raw []byte, sender string) {
	var message map[string]any
	if err := json.Unmarshal(raw, &message); err != nil || message == nil {
		slog.Debug("livekit: ignoring data that is not a JSON object", "participant", sender)
	} else {
		in.PushParticipantMessage(ctx, raw, sender)
		in.Events().Call(ctx, transport.EventAppMessage, in, json.RawMessage(raw), sender)
	}
	in.Events().Call(ctx, EventDataReceived, in, raw, sender)
}

// StopReading tears the input down on a graceful end (see teardown).
func (in *inputTransport) StopReading(ctx context.Context, _ *frames.EndFrame) error {
	return in.teardown(ctx)
}

// CancelReading tears the input down on a cancel (see teardown).
func (in *inputTransport) CancelReading(ctx context.Context, _ *frames.CancelFrame) error {
	return in.teardown(ctx)
}

// Cleanup cleans the input up, then tears it down for a pipeline that never
// delivered an end or cancel frame (see teardown).
func (in *inputTransport) Cleanup(ctx context.Context) error {
	err := in.BaseInput.Cleanup(ctx)
	in.EventLoop().Run(func() { _ = in.teardown(ctx) })
	return err
}

// teardown lets go of the room, then stops the reading tasks and waits for
// them. It runs as an end or a cancel stops the input, and again at cleanup;
// the room is left once the output has let go of it too.
//
// The audio task is waited for without a bound, since the resamplers it uses
// are closed right after; it ends as soon as it is canceled.
func (in *inputTransport) teardown(ctx context.Context) error {
	ctx = context.WithoutCancel(ctx)
	_ = in.conn.disconnect()
	in.mu.Lock()
	cancel := in.readCancel
	readers := in.readerTasks
	in.readerTasks = nil
	in.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for _, task := range readers {
		_ = in.CancelTask(ctx, task, processor.DefaultCancelTaskTimeout)
	}
	if in.audioInTask != nil {
		_ = in.CancelTask(ctx, in.audioInTask, 0)
		in.audioInTask = nil
	}
	for id, r := range in.resamplers {
		r.Close()
		delete(in.resamplers, id)
	}
	if in.mixedResampler != nil {
		in.mixedResampler.Close()
		in.mixedResampler = nil
	}
	return nil
}

// sampleRate is the rate the transport reads at, falling back to the codec's
// own rate when none was settled.
func (in *inputTransport) sampleRate() int {
	if r := in.SampleRate(); r > 0 {
		return r
	}
	return opus.SampleRate
}

// readTrack starts the task reading a participant's audio track. A participant
// who publishes again (a mute and unmute cycle, say) has the reader of their
// previous track canceled first, so two readers never feed the audio task for
// the same participant.
func (in *inputTransport) readTrack(
	ctx context.Context, audio *tasks.Queue[participantAudio], track *webrtc.TrackRemote, participant string,
) {
	ch := channels(in.Params().AudioInChannels)
	dec, err := opus.NewDecoder(ch)
	if err != nil {
		slog.Error("livekit can't decode a participant's audio", "participant", participant, "err", err)
		return
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	in.readers[participant].Cancel()
	task := in.CreateTask(ctx, "process_audio_stream", func(ctx context.Context) {
		in.processAudioStream(ctx, audio, track, dec, participant)
	})
	in.readers[participant] = task
	in.readerTasks = append(in.readerTasks, task)
}

// processAudioStream decodes one participant's track, queueing each frame for
// the audio task, until the track ends or ctx is done. The reading and the
// decoding are done off the loop.
func (in *inputTransport) processAudioStream(
	ctx context.Context, audio *tasks.Queue[participantAudio], track *webrtc.TrackRemote, dec *opus.Decoder,
	participant string,
) {
	for ctx.Err() == nil {
		var (
			pcm  []byte
			gone bool
		)
		tasks.Await(func() { pcm, gone = readPacket(track, dec) })
		if gone {
			return
		}
		if len(pcm) == 0 {
			continue
		}
		audio.Put(participantAudio{participant: participant, pcm: pcm})
	}
}

// readPacket reads the next packet of a track and decodes it. It returns no
// audio when there was none to decode this time, and reports whether the track
// has ended.
func readPacket(track *webrtc.TrackRemote, dec *opus.Decoder) (pcm []byte, gone bool) {
	_ = track.SetReadDeadline(time.Now().Add(readDeadline))
	pkt, _, err := track.ReadRTP()
	if err != nil {
		// A deadline lets the task re-check ctx.
		return nil, !errors.Is(err, os.ErrDeadlineExceeded)
	}
	if len(pkt.Payload) == 0 {
		return nil, false
	}
	pcm, err = dec.Decode(pkt.Payload)
	if err != nil {
		return nil, false
	}
	return pcm, false
}

// audioInTaskHandler converts the participants' audio and pushes it into the
// pipeline, in the order it was decoded. Audio that cannot be converted ends
// the task, with the error logged.
func (in *inputTransport) audioInTaskHandler(ctx context.Context, audio *tasks.Queue[participantAudio]) {
	t := tasks.Current()
	for {
		a, ok := audio.Get(ctx, t)
		if !ok {
			return
		}
		if err := in.handleAudio(ctx, a); err != nil {
			slog.Error("unexpected error in task", "task", t.Name(), "err", err)
			return
		}
	}
}

// handleAudio pushes one frame of a participant's audio, or drops their
// resampler once their track is gone.
func (in *inputTransport) handleAudio(ctx context.Context, a participantAudio) error {
	if a.released {
		if r := in.resamplers[a.participant]; r != nil {
			r.Close()
			delete(in.resamplers, a.participant)
		}
		return nil
	}
	if !in.opts.audioInUserTracks {
		return in.pushMixedAudio(ctx, a)
	}
	r, err := in.resamplerFor(a.participant)
	if err != nil {
		return err
	}
	// The codec always decodes at 48 kHz; the pipeline gets the rate it asked
	// for.
	pcm, err := r.Process(a.pcm)
	if err != nil {
		return err
	}
	if len(pcm) == 0 {
		return nil
	}
	ch := channels(in.Params().AudioInChannels)
	in.PushAudioFrame(ctx, frames.NewUserAudioRawFrame(a.participant, pcm, in.sampleRate(), ch))
	return nil
}

// resamplerFor returns a participant's resampler, building it on their first
// audio. Their audio is one continuous stream, so it keeps its filter history
// for as long as their track lasts.
func (in *inputTransport) resamplerFor(participant string) (*resample.Resampler, error) {
	if r := in.resamplers[participant]; r != nil {
		return r, nil
	}
	r, err := newStreamResampler(in.sampleRate(), channels(in.Params().AudioInChannels))
	if err != nil {
		return nil, err
	}
	in.resamplers[participant] = r
	return r, nil
}

// pushMixedAudio mixes a participant's audio into the room's stream and pushes
// what is ready.
func (in *inputTransport) pushMixedAudio(ctx context.Context, a participantAudio) error {
	ch := channels(in.Params().AudioInChannels)
	if in.mixer == nil {
		in.mixer = newParticipantAudioMixer(opus.SampleRate, ch, mixChunkMs, mixMaxWaitMs)
	}
	if in.mixedResampler == nil {
		r, err := newStreamResampler(in.sampleRate(), ch)
		if err != nil {
			return err
		}
		in.mixedResampler = r
	}
	chunks, err := in.mixer.add(a.participant, a.pcm)
	if err != nil {
		return err
	}
	for _, chunk := range chunks {
		pcm, err := in.mixedResampler.Process(chunk)
		if err != nil {
			return err
		}
		if len(pcm) == 0 {
			continue
		}
		in.PushAudioFrame(ctx, frames.NewInputAudioRawFrame(pcm, in.sampleRate(), ch))
	}
	return nil
}

// newStreamResampler builds a resampler from the codec's rate to rate for one
// continuous stream, which keeps its filter history for as long as it lasts.
func newStreamResampler(rate, ch int) (*resample.Resampler, error) {
	return resample.NewWithConfig(opus.SampleRate, rate, ch, resample.Config{ClearAfter: resample.NeverClear})
}

// outputTransport encodes outgoing PCM chunks into Opus and writes them to the
// published track.
type outputTransport struct {
	*transport.BaseOutput
	conn *Connection
	enc  *opus.Encoder
	tail []byte
	// frameBytes is the size of one 20 ms frame at the output sample rate. The
	// transport writes at that rate and the encoder brings it to the codec's
	// own.
	frameBytes int
	nextSend   time.Time
}

func newOutput(conn *Connection, params transport.Params, name string) *outputTransport {
	out := &outputTransport{conn: conn}
	out.BaseOutput = transport.NewBaseOutput("LiveKitOutput", params, out, processor.WithName(name))
	return out
}

// Setup joins the room, or counts the output in when the input joined it first.
func (out *outputTransport) Setup(ctx context.Context, s processor.Setup) error {
	if err := out.BaseOutput.Setup(ctx, s); err != nil {
		return err
	}
	if err := out.conn.connect(ctx); err != nil {
		return err
	}
	slog.Info("livekit: output connected")
	return nil
}

// StopWriting lets go of the room once the queued audio has been sent, before
// the base pushes the EndFrame on. The room is left once the input has let go
// of it too.
func (out *outputTransport) StopWriting(context.Context, *frames.EndFrame) error {
	return out.conn.disconnect()
}

// CancelWriting lets go of the room before the base pushes the CancelFrame on.
func (out *outputTransport) CancelWriting(context.Context, *frames.CancelFrame) error {
	return out.conn.disconnect()
}

// Cleanup lets go of the room for a teardown that delivered no end or cancel.
func (out *outputTransport) Cleanup(ctx context.Context) error {
	err := out.BaseOutput.Cleanup(ctx)
	_ = out.conn.disconnect()
	return err
}

// WriteFrame writes the frames the room carries: audio on the bot's track,
// transport messages as data packets, and DTMF as SIP telephone events. It
// reports any other frame as not written.
func (out *outputTransport) WriteFrame(ctx context.Context, f frames.Frame) (bool, error) {
	switch fr := f.(type) {
	case frames.OutputAudioFrame:
		return out.writeAudioFrame(ctx, fr)
	case frames.OutputTransportMessage:
		return true, out.sendMessage(ctx, fr)
	case frames.DTMFOutput:
		out.writeDTMF(ctx, fr)
		return true, nil
	}
	return false, nil
}

// sendMessage publishes an application message to the room. The payload is
// encoded here rather than by the base, because what a wire carries is the
// transport's own business: a message that is already text is published as it
// is, and anything else is marshaled to JSON.
func (out *outputTransport) sendMessage(_ context.Context, f frames.OutputTransportMessage) error {
	data, err := encodeMessage(f.TransportMessage())
	if err != nil {
		return err
	}
	// Publishing waits off the loop.
	destination := messageDestination(f)
	tasks.Await(func() { out.conn.SendMessage(data, destination) })
	return nil
}

// SupportsNativeDTMF reports that LiveKit carries keypresses itself, as SIP
// telephone events.
func (out *outputTransport) SupportsNativeDTMF() bool { return true }

// writeDTMF presses each key in order on the room's SIP legs. LiveKit sends a
// single tone per call, so each key is published in turn; a failure is
// reported as an error and the remaining keys are not sent.
func (out *outputTransport) writeDTMF(ctx context.Context, f frames.DTMFOutput) {
	var err error
	// Publishing waits off the loop.
	tasks.Await(func() {
		for _, key := range f.Keys() {
			if err = out.conn.SendDTMF(key); err != nil {
				return
			}
		}
	})
	if err != nil {
		out.PushError(ctx, fmt.Sprintf("Error sending DTMF: %v", err), err)
	}
}

// encodeMessage encodes an application message for the room.
func encodeMessage(message any) ([]byte, error) {
	if text, ok := message.(string); ok {
		return []byte(text), nil
	}
	return json.Marshal(message)
}

// writeAudioFrame encodes PCM at the output sample rate into 20 ms Opus frames and
// sends them, paced to
// wall-clock time. LiveKit's sample track packetizes and sends a frame the
// instant it is called, so writing a whole utterance back-to-back floods the
// client's jitter buffer; we pace explicitly, exactly as the Pion transport
// does. Audio that does not fill a whole frame is held until the next call.
func (out *outputTransport) writeAudioFrame(ctx context.Context, f frames.OutputAudioFrame) (bool, error) {
	pcm := f.AudioData().Audio
	ch := channels(out.Params().AudioOutChannels)
	if out.enc == nil {
		p := out.Params()
		rate := out.SampleRate()
		if rate <= 0 {
			rate = opus.SampleRate
		}
		enc, err := opus.NewEncoder(opus.EncoderConfig{
			Channels:   ch,
			SampleRate: rate,
			Bitrate:    p.AudioOutBitrate,
		})
		if err != nil {
			return false, err
		}
		out.enc = enc
		out.frameBytes = opus.FrameBytesAt(rate, ch)
	}

	frameBytes := out.frameBytes
	out.tail = append(out.tail, pcm...)
	for len(out.tail) >= frameBytes {
		packet, err := out.enc.Encode(out.tail[:frameBytes])
		if err != nil {
			return false, err
		}
		out.pace(ctx)
		// Sending waits off the loop.
		tasks.Await(func() { err = out.conn.WriteAudio(packet, opus.FrameDuration) })
		if err != nil {
			return false, err
		}
		out.tail = out.tail[frameBytes:]
	}
	return true, nil
}

// pace waits until it is time to send the next 20 ms Opus frame, keeping output
// at real time, while the rest of the session runs. The clock resets after a
// gap longer than one frame so playback resumes immediately rather than
// bursting to catch up.
func (out *outputTransport) pace(ctx context.Context) {
	now := time.Now()
	if out.nextSend.IsZero() || now.Sub(out.nextSend) > opus.FrameDuration {
		out.nextSend = now
	}
	if d := time.Until(out.nextSend); d > 0 {
		_ = tasks.Sleep(ctx, d)
	}
	out.nextSend = out.nextSend.Add(opus.FrameDuration)
}
