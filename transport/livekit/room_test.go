package livekit

import (
	"testing"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

// TestRoomIsTheJoinedRoom checks the connection hands out the room it joined.
func TestRoomIsTheJoinedRoom(t *testing.T) {
	t.Parallel()
	room := &lksdk.Room{}
	c := &Connection{room: room}
	if got := c.Room(); got != room {
		t.Errorf("Room() = %p, want the joined room %p", got, room)
	}
}
