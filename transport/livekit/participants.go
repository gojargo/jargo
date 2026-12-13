package livekit

import (
	"errors"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

// ParticipantMetadata is what the room says about a participant.
type ParticipantMetadata struct {
	// ID is the participant's identity.
	ID string
	// Name is the participant's display name.
	Name string
	// Metadata is the participant's metadata, as the application set it.
	Metadata string
}

// ParticipantID is the bot's own identity in the room, "" before it joined.
func (c *Connection) ParticipantID() string {
	room := c.Room()
	if room == nil {
		return ""
	}
	return room.LocalParticipant.Identity()
}

// GetParticipants returns the identities of the other participants in the
// room.
func (c *Connection) GetParticipants() []string {
	room := c.Room()
	if room == nil {
		return nil
	}
	var ids []string
	for _, p := range room.GetRemoteParticipants() {
		ids = append(ids, p.Identity())
	}
	return ids
}

// GetParticipantMetadata returns what the room says about the participant
// whose identity is participantID, and the zero value for one not in it.
func (c *Connection) GetParticipantMetadata(participantID string) ParticipantMetadata {
	p := c.remoteParticipant(participantID)
	if p == nil {
		return ParticipantMetadata{}
	}
	return ParticipantMetadata{ID: p.Identity(), Name: p.Name(), Metadata: p.Metadata()}
}

// SetParticipantMetadata sets the bot's own metadata in the room.
func (c *Connection) SetParticipantMetadata(metadata string) {
	if room := c.Room(); room != nil {
		room.LocalParticipant.SetMetadata(metadata)
	}
}

// MuteParticipant stops the bot hearing a participant, by unsubscribing from
// their audio tracks.
func (c *Connection) MuteParticipant(participantID string) error {
	return c.setAudioSubscribed(participantID, false)
}

// UnmuteParticipant lets the bot hear a participant again, by subscribing to
// their audio tracks. With automatic subscription off (see
// Config.RoomOptions) it is how the bot starts hearing them.
func (c *Connection) UnmuteParticipant(participantID string) error {
	return c.setAudioSubscribed(participantID, true)
}

func (c *Connection) setAudioSubscribed(participantID string, subscribed bool) error {
	p := c.remoteParticipant(participantID)
	if p == nil {
		return nil
	}
	var errs []error
	for _, pub := range p.TrackPublications() {
		remote, ok := pub.(*lksdk.RemoteTrackPublication)
		if !ok || remote.Kind() != lksdk.TrackKindAudio {
			continue
		}
		if err := remote.SetSubscribed(subscribed); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *Connection) remoteParticipant(participantID string) *lksdk.RemoteParticipant {
	room := c.Room()
	if room == nil {
		return nil
	}
	return room.GetParticipantByIdentity(participantID)
}
