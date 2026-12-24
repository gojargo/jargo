package livekit

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/livekit/protocol/auth"
)

// TestDeleteRoomByNamePostsToTheRoomService checks the request: the room
// service's DeleteRoom, the room named in the body, and a token allowed to
// create rooms, signed with the API secret.
func TestDeleteRoomByNamePostsToTheRoomService(t *testing.T) {
	t.Parallel()
	var (
		path, room string
		grants     *auth.ClaimGrants
	)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		room = body["room"]
		token, err := auth.ParseAPIToken(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if err == nil {
			_, grants, _ = token.Verify("secret")
		}
	}))
	t.Cleanup(srv.Close)

	h := &RESTHelper{APIKey: "key", APISecret: "secret", APIURL: srv.URL + "/"}
	ok, err := h.DeleteRoomByName(t.Context(), "coffee-order")
	if err != nil || !ok {
		t.Fatalf("DeleteRoomByName = %v, %v; want true, nil", ok, err)
	}
	if path != "/twirp/livekit.RoomService/DeleteRoom" {
		t.Errorf("path = %q, want the room service's DeleteRoom", path)
	}
	if room != "coffee-order" {
		t.Errorf("room = %q, want coffee-order", room)
	}
	if grants == nil || grants.Video == nil || !grants.Video.RoomCreate {
		t.Errorf("grants = %+v, want a verified token allowed to create rooms", grants)
	}
}

// TestDeleteRoomByNameFailsOnAnErrorStatus checks a refusal is an error naming
// the room and the status.
func TestDeleteRoomByNameFailsOnAnErrorStatus(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "room not found", http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	h := &RESTHelper{APIKey: "key", APISecret: "secret", APIURL: srv.URL}
	ok, err := h.DeleteRoomByName(t.Context(), "missing")
	if ok || !errors.Is(err, ErrDeleteRoom) || !strings.Contains(err.Error(), "[missing] (status: 404)") {
		t.Errorf("DeleteRoomByName = %v, %v; want false and an error naming the room and status", ok, err)
	}
}
