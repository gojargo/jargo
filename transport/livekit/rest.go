package livekit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/livekit/protocol/auth"
)

// ErrDeleteRoom reports a room the server refused to delete.
var ErrDeleteRoom = errors.New("livekit: failed to delete room")

// restTokenValidity is how long a token minted for one REST call is valid.
const restTokenValidity = 60 * time.Second

// RESTHelper calls the LiveKit server API, for the room management the
// transport does not cover itself.
type RESTHelper struct {
	// APIKey and APISecret sign the requests.
	APIKey    string
	APISecret string
	// APIURL is the LiveKit server's HTTP URL (https://...).
	APIURL string
	// HTTPClient sends the requests; nil uses http.DefaultClient.
	HTTPClient *http.Client
}

// createAccessToken mints a token valid for one minute, allowed to create
// (and so to delete) rooms when roomCreate is set.
func (h *RESTHelper) createAccessToken(roomCreate bool) (string, error) {
	return auth.NewAccessToken(h.APIKey, h.APISecret).
		SetIdentity(h.APIKey).
		SetValidFor(restTokenValidity).
		SetVideoGrant(&auth.VideoGrant{RoomCreate: roomCreate}).
		ToJWT()
}

// DeleteRoomByName deletes the room named roomName, disconnecting everyone in
// it. A server that does not answer 200 fails it with ErrDeleteRoom.
func (h *RESTHelper) DeleteRoomByName(ctx context.Context, roomName string) (bool, error) {
	token, err := h.createAccessToken(true)
	if err != nil {
		return false, fmt.Errorf("livekit: create access token: %w", err)
	}
	body, err := json.Marshal(map[string]string{"room": roomName})
	if err != nil {
		return false, err
	}
	url := strings.TrimRight(h.APIURL, "/") + "/twirp/livekit.RoomService/DeleteRoom"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")

	client := h.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		text, _ := io.ReadAll(resp.Body)
		return false, fmt.Errorf("%w [%s] (status: %d): %s", ErrDeleteRoom, roomName, resp.StatusCode, text)
	}
	return true, nil
}
