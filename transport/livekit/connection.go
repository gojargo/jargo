// Package livekit implements a jargo transport that joins a LiveKit room as a
// participant. It subscribes to a remote participant's Opus audio, decodes it to
// PCM frames for the pipeline, and publishes the pipeline's audio back as an
// Opus track. Room signaling and the access token are handled by the LiveKit
// server SDK; the media path mirrors the Pion transport (transport/rtc).
package livekit

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/shared"
	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/retry"
	"github.com/gojargo/jargo/tasks"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

// errConnectionClosed is returned when the room disconnects while a caller waits.
var errConnectionClosed = errors.New("livekit: connection closed")

// Config configures a LiveKit room connection. Either Token is an access token
// already minted for the room, or the SDK mints one from the API key and secret
// for RoomName and Identity.
type Config struct {
	// URL is the LiveKit server URL (ws(s)://...). Required.
	URL string `validate:"required"`
	// Token is an access token for the room, which names the room and the
	// participant itself. When set, the fields below are not needed.
	Token string
	// APIKey is the LiveKit API key. Required without Token.
	APIKey string `validate:"required_without=Token"`
	// APISecret is the LiveKit API secret. Required without Token.
	APISecret string `validate:"required_without=Token"`
	// RoomName is the room to join. Required without Token.
	RoomName string `validate:"required_without=Token"`
	// Identity is this participant's identity. Required without Token.
	Identity string `validate:"required_without=Token"`
	// RoomOptions are the options the room is joined with
	// (lksdk.WithAutoSubscribe, lksdk.WithICETransportPolicy, ...). Unset, the
	// bot subscribes to every track automatically. With auto subscribe off it
	// hears a participant only once it subscribes to their tracks itself.
	RoomOptions []lksdk.ConnectOption
}

// roomOptions are the options the room is joined with: the configured ones,
// or automatic subscription when none are.
func (c Config) roomOptions() []lksdk.ConnectOption {
	if c.RoomOptions != nil {
		return c.RoomOptions
	}
	return []lksdk.ConnectOption{lksdk.WithAutoSubscribe(true)}
}

// Joining the room is tried connectAttempts times, waiting between attempts
// with an exponential backoff of connectMultiplier seconds doubled per attempt,
// kept between connectMinWait and connectMaxWait.
const (
	connectAttempts   = 3
	connectMultiplier = 1.0
	connectMinWait    = 4 * time.Second
	connectMaxWait    = 10 * time.Second
)

// audioTrackName is the name the bot's audio track is published under.
const audioTrackName = "jargo-audio"

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }

// Connection is the transport's client for a LiveKit room. The transport's
// input and output each connect it as they are set up and disconnect it as they
// stop: the first to connect joins the room, and the last to disconnect leaves
// it. It owns the published audio track and hands on every subscribed remote
// audio track, with the participant publishing it. It is safe for concurrent
// use.
type Connection struct {
	room       *lksdk.Room
	localTrack *lksdk.LocalTrack

	// joinRoom joins the room and publishes the bot's track. It is nil for a
	// connection with no room to join.
	joinRoom func() error
	// cb is the room's callbacks, which every room joined is given.
	cb *lksdk.RoomCallback
	// connection counts the input and output holding the room joined.
	connection shared.Resource

	// mu guards room, localTrack and remoteAudio.
	mu          sync.Mutex
	remoteAudio *webrtc.TrackRemote
	remoteCh    chan *webrtc.TrackRemote

	closeOnce sync.Once
	closed    chan struct{}

	msgMu      sync.Mutex
	msgHandler func(data []byte, sender string)
	pendingIn  []dataMessage

	dtmfMu      sync.Mutex
	dtmfHandler func(DTMFEvent)
	pendingDTMF []DTMFEvent

	// disconnectMu guards the disconnect handlers, whether the bot is in the
	// room, and whether the room has been reported disconnected, which happens
	// once.
	disconnectMu sync.Mutex
	// connected is set once the bot has joined the room and published its
	// track, and cleared as it leaves: only a room the bot was in reports a
	// disconnect.
	connected          bool
	beforeDisconnect   func()
	disconnectHandler  func()
	disconnected       bool
	disconnectReported bool

	partMu      sync.Mutex
	partHandler func(identity string)
	pendingPart []string
	leftHandler func(identity string)
	pendingLeft []string

	audioMu      sync.Mutex
	audioHandler func(track *webrtc.TrackRemote, participant string)
	pendingAudio []remoteAudio
	unsubHandler func(participant string)
	pendingUnsub []string
	// audioTracks is the SID of each participant's current audio track. A
	// participant who publishes again is subscribed to the new track before
	// the old one is unsubscribed.
	audioTracks map[string]string

	speakerMu      sync.Mutex
	speakerHandler func(identity string)
	// activeSpeaker is the loudest speaker last reported, "" before any.
	activeSpeaker string
	// speakerPending reports that activeSpeaker changed before a handler was
	// registered, so the handler is told it when it is.
	speakerPending bool
}

// newConnection builds the client for the configured room, with the room's
// events wired up, without joining it. audioOutChannels is how many channels the
// bot's published track carries.
func newConnection(cfg Config, audioOutChannels int) *Connection {
	c := &Connection{
		remoteCh: make(chan *webrtc.TrackRemote, 1),
		closed:   make(chan struct{}),
	}

	cb := lksdk.NewRoomCallback()
	cb.OnTrackSubscribed = func(
		track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant,
	) {
		if track.Kind() != webrtc.RTPCodecTypeAudio {
			return
		}
		c.subscribedAudio(track, pub.SID(), rp.Identity())
	}
	cb.OnTrackUnsubscribed = func(
		track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant,
	) {
		slog.Info("livekit: track unsubscribed", "track", pub.SID(), "participant", rp.Identity())
		if track.Kind() != webrtc.RTPCodecTypeAudio {
			return
		}
		c.unsubscribedAudio(pub.SID(), rp.Identity())
	}
	cb.OnDataPacket = func(data lksdk.DataPacket, params lksdk.DataReceiveParams) {
		switch p := data.(type) {
		case *lksdk.UserDataPacket:
			// A packet sent by a server SDK comes with no sender identity.
			c.deliver(p.Payload, params.SenderIdentity)
		case *livekit.SipDTMF:
			// A key pressed by a caller on a SIP leg of the room.
			c.deliverDTMF(DTMFEvent{
				Tone: p.Digit, Digit: p.Digit, Code: p.Code, ParticipantID: params.SenderIdentity,
			})
		}
	}
	cb.OnParticipantConnected = func(p *lksdk.RemoteParticipant) { c.deliverParticipant(p.Identity()) }
	cb.OnParticipantDisconnected = func(p *lksdk.RemoteParticipant) { c.deliverParticipantLeft(p.Identity()) }
	cb.OnActiveSpeakersChanged = func(speakers []lksdk.Participant) {
		identities := make([]string, len(speakers))
		for i, p := range speakers {
			identities[i] = p.Identity()
		}
		c.activeSpeakersChanged(identities)
	}
	cb.OnDisconnected = c.roomDisconnected
	c.cb = cb

	c.joinRoom = func() error {
		// A room of its own for every attempt, so one that failed partway
		// leaves nothing behind for the next.
		room := lksdk.NewRoom(c.cb)
		var err error
		if cfg.Token != "" {
			err = room.JoinWithToken(cfg.URL, cfg.Token, cfg.roomOptions()...)
		} else {
			err = room.Join(cfg.URL, lksdk.ConnectInfo{
				APIKey:              cfg.APIKey,
				APISecret:           cfg.APISecret,
				RoomName:            cfg.RoomName,
				ParticipantIdentity: cfg.Identity,
			}, cfg.roomOptions()...)
		}
		if err != nil {
			return err
		}
		track, err := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
			MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2,
		})
		if err != nil {
			room.Disconnect()
			return err
		}
		// The track is the bot's microphone, as voice front ends look for an
		// agent's voice by that source.
		opts := &lksdk.TrackPublicationOptions{
			Name: audioTrackName, Source: livekit.TrackSource_MICROPHONE, Stereo: audioOutChannels == 2,
		}
		if _, err := room.LocalParticipant.PublishTrack(track, opts); err != nil {
			// Undo the half-made connection, so the next attempt starts over.
			room.Disconnect()
			return err
		}
		c.mu.Lock()
		c.room = room
		c.localTrack = track
		c.mu.Unlock()
		return nil
	}
	return c
}

// roomDisconnected handles the room reporting it disconnected. A disconnect the
// bot did not start (the server closing the room, say) is reported, once; one
// from a room the bot never finished joining, or is leaving itself, is not.
func (c *Connection) roomDisconnected() {
	c.disconnectMu.Lock()
	connected := c.connected
	c.connected = false
	c.disconnectMu.Unlock()
	if !connected {
		return
	}
	if c.closed != nil {
		c.closeOnce.Do(func() { close(c.closed) })
	}
	c.reportDisconnected()
}

// connect joins the room for one more holder. The first joins it, trying up to
// connectAttempts times; the rest only count themselves in. The participants
// already in the room are then reported as though each had just joined, since
// the room reports only who joins after the bot does.
func (c *Connection) connect(ctx context.Context) error {
	return c.connection.Acquire(func() error {
		if err := c.join(ctx); err != nil {
			return err
		}
		c.disconnectMu.Lock()
		c.connected = true
		c.disconnectMu.Unlock()
		room := c.Room()
		if room == nil {
			return nil
		}
		slog.Info("livekit: connected to the room", "identity", room.LocalParticipant.Identity())
		var present []string
		for _, p := range room.GetRemoteParticipants() {
			present = append(present, p.Identity())
		}
		c.reportPresent(present)
		return nil
	})
}

// join joins the room, trying up to connectAttempts times with a backoff
// between attempts. A connection with no room to join has nothing to do.
func (c *Connection) join(ctx context.Context) error {
	if c.joinRoom == nil {
		return nil
	}
	var err error
	for attempt := 1; attempt <= connectAttempts; attempt++ {
		if attempt > 1 {
			wait := retry.ExponentialBackoffTime(attempt-1, connectMinWait, connectMaxWait, connectMultiplier)
			if sleepErr := tasks.Sleep(ctx, wait); sleepErr != nil {
				return sleepErr
			}
		}
		slog.Info("livekit: connecting to the room")
		tasks.Await(func() { err = c.joinRoom() })
		if err == nil {
			return nil
		}
		slog.Error("livekit: error connecting to the room", "attempt", attempt, "err", err)
	}
	return err
}

// disconnect lets go of the room for one holder. The last leaves it: the
// before-disconnect handler runs first, while the bot is still in the room, and
// the disconnect is reported once it has left.
func (c *Connection) disconnect() error {
	return c.connection.Release(func() error {
		c.disconnectMu.Lock()
		connected := c.connected
		before := c.beforeDisconnect
		c.disconnectMu.Unlock()
		if !connected {
			return nil
		}
		slog.Info("livekit: disconnecting from the room")
		if before != nil {
			before()
		}
		// Marked disconnected before the room is left, so the room's own
		// report of it is not a second one.
		c.disconnectMu.Lock()
		c.connected = false
		c.disconnectMu.Unlock()
		if c.closed != nil {
			c.closeOnce.Do(func() { close(c.closed) })
		}
		if room := c.Room(); room != nil {
			tasks.Await(room.Disconnect)
		}
		c.reportDisconnected()
		slog.Info("livekit: disconnected from the room")
		return nil
	})
}

// reportPresent reports the participants who were in the room when the bot
// joined, as though each had just joined.
func (c *Connection) reportPresent(identities []string) {
	for _, identity := range identities {
		c.deliverParticipant(identity)
	}
}

// remoteAudio is a subscribed remote audio track and the participant
// publishing it.
type remoteAudio struct {
	track       *webrtc.TrackRemote
	participant string
}

// subscribedAudio records a remote audio track the room subscribed to and
// hands it on.
func (c *Connection) subscribedAudio(track *webrtc.TrackRemote, sid, participant string) {
	c.audioMu.Lock()
	if c.audioTracks == nil {
		c.audioTracks = make(map[string]string)
	}
	c.audioTracks[participant] = sid
	c.audioMu.Unlock()
	c.mu.Lock()
	c.remoteAudio = track
	c.mu.Unlock()
	select {
	case c.remoteCh <- track:
	default:
	}
	c.deliverAudioTrack(track, participant)
}

// OnAudioTrack registers the handler for a remote audio track the room
// subscribed to, called with the track and the identity of the participant
// publishing it. A participant who publishes again (a mute and unmute cycle,
// say) is handed the new track. Tracks subscribed before a handler was set
// are handed to it at once, in order.
func (c *Connection) OnAudioTrack(h func(track *webrtc.TrackRemote, participant string)) {
	c.audioMu.Lock()
	c.audioHandler = h
	pending := c.pendingAudio
	c.pendingAudio = nil
	c.audioMu.Unlock()
	for _, a := range pending {
		h(a.track, a.participant)
	}
}

// deliverAudioTrack hands one track to the handler, holding it when none is
// registered yet.
func (c *Connection) deliverAudioTrack(track *webrtc.TrackRemote, participant string) {
	c.audioMu.Lock()
	h := c.audioHandler
	if h == nil {
		c.pendingAudio = append(c.pendingAudio, remoteAudio{track: track, participant: participant})
		c.audioMu.Unlock()
		return
	}
	c.audioMu.Unlock()
	h(track, participant)
}

// OnAudioTrackUnsubscribed registers the handler for a participant's audio
// track being unsubscribed, called with their identity. Unsubscriptions before
// a handler was set are reported to it at once, in order.
func (c *Connection) OnAudioTrackUnsubscribed(h func(participant string)) {
	c.audioMu.Lock()
	c.unsubHandler = h
	pending := c.pendingUnsub
	c.pendingUnsub = nil
	c.audioMu.Unlock()
	for _, p := range pending {
		h(p)
	}
}

// unsubscribedAudio handles a participant's audio track being unsubscribed.
// The unsubscribe of a track a republish already replaced is ignored: the
// participant's audio is still there, on the new track.
func (c *Connection) unsubscribedAudio(sid, participant string) {
	c.audioMu.Lock()
	if current, ok := c.audioTracks[participant]; ok && current != sid {
		c.audioMu.Unlock()
		slog.Debug("livekit: ignoring unsubscribe of replaced audio track", "track", sid)
		return
	}
	delete(c.audioTracks, participant)
	c.audioMu.Unlock()
	c.deliverAudioUnsubscribed(participant)
}

// deliverAudioUnsubscribed reports one unsubscription to the handler, holding
// it when none is registered yet.
func (c *Connection) deliverAudioUnsubscribed(participant string) {
	c.audioMu.Lock()
	h := c.unsubHandler
	if h == nil {
		c.pendingUnsub = append(c.pendingUnsub, participant)
		c.audioMu.Unlock()
		return
	}
	c.audioMu.Unlock()
	h(participant)
}

// RemoteAudioTrack returns the first subscribed remote audio track, blocking
// until it arrives, ctx is done, or the connection closes.
func (c *Connection) RemoteAudioTrack(ctx context.Context) (*webrtc.TrackRemote, error) {
	c.mu.Lock()
	tr := c.remoteAudio
	c.mu.Unlock()
	if tr != nil {
		return tr, nil
	}
	select {
	case tr := <-c.remoteCh:
		return tr, nil
	case <-c.closed:
		return nil, errConnectionClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Room is the LiveKit room the connection joined, for what the transport does
// not cover itself: the room's participants, or the statistics of its
// connection.
//
// It is nil until the bot has joined the room.
func (c *Connection) Room() *lksdk.Room {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.room
}

// WriteAudio sends one Opus packet on the published track. dur is the packet's
// playback duration, used to advance RTP timestamps.
func (c *Connection) WriteAudio(packet []byte, dur time.Duration) error {
	c.mu.Lock()
	track := c.localTrack
	c.mu.Unlock()
	return track.WriteSample(media.Sample{Data: packet, Duration: dur}, nil)
}

// OnMessage registers the handler for data messages received in the room. It is
// given each message with the identity of the participant who sent it, empty for
// a message a server SDK sent. Any messages that arrived before a handler was
// set are delivered immediately.
func (c *Connection) OnMessage(h func(data []byte, sender string)) {
	c.msgMu.Lock()
	c.msgHandler = h
	in := c.pendingIn
	c.pendingIn = nil
	c.msgMu.Unlock()
	for _, m := range in {
		h(m.data, m.sender)
	}
}

// dataMessage is a data message held until a handler is set, with its sender.
type dataMessage struct {
	data   []byte
	sender string
}

func (c *Connection) deliver(data []byte, sender string) {
	c.msgMu.Lock()
	h := c.msgHandler
	if h == nil {
		c.pendingIn = append(c.pendingIn, dataMessage{data: data, sender: sender})
		c.msgMu.Unlock()
		return
	}
	c.msgMu.Unlock()
	h(data, sender)
}

// DTMFEvent is a key a caller pressed on a SIP leg of the room, as LiveKit
// reports it.
type DTMFEvent struct {
	// Tone is the key, as text: "0" to "9", "*" or "#".
	Tone string
	// Digit is the key too, under the name LiveKit gives it.
	Digit string
	// Code is the key's RFC 4733 event code.
	Code uint32
	// ParticipantID is the identity of the SIP participant who pressed it.
	ParticipantID string
}

// OnDTMF registers the handler for the keys a SIP caller presses. Keys that
// arrived before a handler was set are delivered immediately.
func (c *Connection) OnDTMF(h func(DTMFEvent)) {
	c.dtmfMu.Lock()
	c.dtmfHandler = h
	pending := c.pendingDTMF
	c.pendingDTMF = nil
	c.dtmfMu.Unlock()
	for _, e := range pending {
		h(e)
	}
}

// deliverDTMF hands one keypress to the handler, holding it when none is
// registered yet.
func (c *Connection) deliverDTMF(e DTMFEvent) {
	c.dtmfMu.Lock()
	h := c.dtmfHandler
	if h == nil {
		c.pendingDTMF = append(c.pendingDTMF, e)
		c.dtmfMu.Unlock()
		return
	}
	c.dtmfMu.Unlock()
	h(e)
}

// dtmfCodes are the RFC 4733 event codes of the keys a SIP leg carries.
//
//nolint:gochecknoglobals // fixed lookup table
var dtmfCodes = map[frames.KeypadEntry]uint32{
	"0": 0, "1": 1, "2": 2, "3": 3, "4": 4, "5": 5, "6": 6, "7": 7, "8": 8, "9": 9,
	"*": 10, "#": 11,
}

// SendDTMF presses a key on the room's SIP legs, as LiveKit's own telephone
// event rather than as a tone in the audio. A key that is not one of "0" to
// "9", "*" or "#" is refused with a warning.
func (c *Connection) SendDTMF(key frames.KeypadEntry) error {
	code, ok := dtmfCodes[key]
	if !ok {
		slog.Warn("livekit: not sending an invalid DTMF key", "key", string(key))
		return nil
	}
	return c.Room().LocalParticipant.PublishDTMF(code, string(key))
}

// OnBeforeDisconnect registers the handler run just before the bot leaves the
// room, while it is still connected.
func (c *Connection) OnBeforeDisconnect(h func()) {
	c.disconnectMu.Lock()
	c.beforeDisconnect = h
	c.disconnectMu.Unlock()
}

// OnDisconnected registers the handler for the room disconnecting, whether the
// bot left it or the server closed it. It is reported once; a disconnect that
// came before a handler was set is reported to it at once.
func (c *Connection) OnDisconnected(h func()) {
	c.disconnectMu.Lock()
	c.disconnectHandler = h
	report := c.disconnected && !c.disconnectReported
	if report {
		c.disconnectReported = true
	}
	c.disconnectMu.Unlock()
	if report {
		h()
	}
}

// reportDisconnected reports the room disconnecting, once.
func (c *Connection) reportDisconnected() {
	c.disconnectMu.Lock()
	c.disconnected = true
	h := c.disconnectHandler
	if h == nil || c.disconnectReported {
		c.disconnectMu.Unlock()
		return
	}
	c.disconnectReported = true
	c.disconnectMu.Unlock()
	h()
}

// OnParticipantConnected registers the handler for a remote participant joining
// the room. Participants that joined before a handler was set are reported
// immediately, in order.
//
// Holding them matters here because the room is joined as the transport is set
// up, before its input starts reading: someone arriving in that window would
// otherwise go unreported. Someone already in the room when the bot joined is
// reported the same way, as though they had just joined.
func (c *Connection) OnParticipantConnected(h func(identity string)) {
	c.partMu.Lock()
	c.partHandler = h
	pending := c.pendingPart
	c.pendingPart = nil
	c.partMu.Unlock()
	for _, identity := range pending {
		h(identity)
	}
}

// deliverParticipant hands one arrival to the handler, holding it when none is
// registered yet.
func (c *Connection) deliverParticipant(identity string) {
	c.partMu.Lock()
	h := c.partHandler
	if h == nil {
		c.pendingPart = append(c.pendingPart, identity)
		c.partMu.Unlock()
		return
	}
	c.partMu.Unlock()
	h(identity)
}

// OnParticipantDisconnected registers the handler for a remote participant
// leaving the room. Departures before a handler was set are reported
// immediately, in order.
func (c *Connection) OnParticipantDisconnected(h func(identity string)) {
	c.partMu.Lock()
	c.leftHandler = h
	pending := c.pendingLeft
	c.pendingLeft = nil
	c.partMu.Unlock()
	for _, identity := range pending {
		h(identity)
	}
}

// deliverParticipantLeft hands one departure to the handler, holding it when
// none is registered yet.
func (c *Connection) deliverParticipantLeft(identity string) {
	c.partMu.Lock()
	h := c.leftHandler
	if h == nil {
		c.pendingLeft = append(c.pendingLeft, identity)
		c.partMu.Unlock()
		return
	}
	c.partMu.Unlock()
	h(identity)
}

// OnActiveSpeakerChanged registers the handler for a change of the room's
// loudest speaker, called with their identity. The bot can be the speaker. A
// change that came before a handler was set is reported to it at once, the
// latest only.
func (c *Connection) OnActiveSpeakerChanged(h func(identity string)) {
	c.speakerMu.Lock()
	c.speakerHandler = h
	pending, speaker := c.speakerPending, c.activeSpeaker
	c.speakerPending = false
	c.speakerMu.Unlock()
	if pending {
		h(speaker)
	}
}

// activeSpeakersChanged takes the room's active speakers, loudest first, and
// reports the loudest when it changes. A room that falls quiet keeps the
// current speaker: only a change of speaker is reported.
func (c *Connection) activeSpeakersChanged(identities []string) {
	if len(identities) == 0 {
		return
	}
	speaker := identities[0]
	c.speakerMu.Lock()
	if speaker == c.activeSpeaker {
		c.speakerMu.Unlock()
		return
	}
	c.activeSpeaker = speaker
	h := c.speakerHandler
	if h == nil {
		c.speakerPending = true
	}
	c.speakerMu.Unlock()
	if h != nil {
		h(speaker)
	}
}

// SendMessage publishes an application message, reliably, so the messages
// arrive, and in the order they were sent: to the participant whose identity
// is participantID, or to the whole room when it is "". Nothing is sent while
// the bot is not in the room, and a publish that fails is logged, not
// returned.
func (c *Connection) SendMessage(data []byte, participantID string) {
	c.disconnectMu.Lock()
	connected := c.connected
	c.disconnectMu.Unlock()
	if !connected {
		return
	}
	opts := []lksdk.DataPublishOption{lksdk.WithDataPublishReliable(true)}
	if participantID != "" {
		opts = append(opts, lksdk.WithDataPublishDestination([]string{participantID}))
	}
	if err := c.Room().LocalParticipant.PublishDataPacket(&lksdk.UserDataPacket{Payload: data}, opts...); err != nil {
		slog.Error("livekit: error sending data", "err", err)
	}
}

// Done returns a channel closed when the room disconnects or the bot leaves it.
func (c *Connection) Done() <-chan struct{} { return c.closed }
