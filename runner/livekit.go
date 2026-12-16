package runner

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/livekit/protocol/auth"
)

// ErrLiveKitNotConfigured is returned when the LiveKit server or its
// credentials are not set in the environment.
var ErrLiveKitNotConfigured = errors.New(
	"runner: LIVEKIT_URL, LIVEKIT_API_KEY, and LIVEKIT_API_SECRET must be set in environment variables")

// tokenValidity is how long a minted LiveKit token stays valid.
const tokenValidity = 6 * time.Hour

func mintToken(roomName, participantName, apiKey, apiSecret string, agent bool) (string, error) {
	grant := &auth.VideoGrant{RoomJoin: true, Room: roomName, Agent: agent}
	return auth.NewAccessToken(apiKey, apiSecret).
		SetIdentity(participantName).
		SetName(participantName).
		SetVideoGrant(grant).
		SetValidFor(tokenValidity).
		ToJWT()
}

// GenerateToken mints a LiveKit access token for a participant to join
// roomName.
func GenerateToken(roomName, participantName, apiKey, apiSecret string) (string, error) {
	return mintToken(roomName, participantName, apiKey, apiSecret, false)
}

// GenerateTokenWithAgent mints a LiveKit access token for an agent
// participant, so LiveKit clients know an agent has joined.
func GenerateTokenWithAgent(roomName, participantName, apiKey, apiSecret string) (string, error) {
	return mintToken(roomName, participantName, apiKey, apiSecret, true)
}

// LiveKitCredentials returns the LiveKit server URL, API key and API secret
// from LIVEKIT_URL, LIVEKIT_API_KEY and LIVEKIT_API_SECRET.
func LiveKitCredentials() (url, apiKey, apiSecret string, err error) {
	url = os.Getenv("LIVEKIT_URL")
	apiKey = os.Getenv("LIVEKIT_API_KEY")
	apiSecret = os.Getenv("LIVEKIT_API_SECRET")
	if url == "" || apiKey == "" || apiSecret == "" {
		return "", "", "", ErrLiveKitNotConfigured
	}
	return url, apiKey, apiSecret, nil
}

// GenerateSessionTokens mints distinct tokens for the bot and the caller of
// one session. The identities carry the start of the session id, so sessions
// sharing a room do not collide: LiveKit evicts the earlier connection when
// another joins with the same identity.
func GenerateSessionTokens(roomName, sessionID, apiKey, apiSecret string) (agentToken, userToken string, err error) {
	suffix := sessionID
	if len(suffix) > 8 {
		suffix = suffix[:8]
	}
	agentToken, err = GenerateTokenWithAgent(roomName, "jargo Agent-"+suffix, apiKey, apiSecret)
	if err != nil {
		return "", "", err
	}
	userToken, err = GenerateToken(roomName, "User-"+suffix, apiKey, apiSecret)
	if err != nil {
		return "", "", err
	}
	return agentToken, userToken, nil
}

// ErrLiveKitRoomNotSet is returned by ConfigureLiveKit when no room is named.
var ErrLiveKitRoomNotSet = errors.New("runner: no LiveKit room specified: use the -r/--room option " +
	"from the command line, or set LIVEKIT_ROOM_NAME in your environment")

// ErrLiveKitURLNotSet is returned by ConfigureLiveKit when no server URL is
// given.
var ErrLiveKitURLNotSet = errors.New("runner: no LiveKit server URL specified: use the -u/--url option " +
	"from the command line, or set LIVEKIT_URL in your environment")

// ErrLiveKitKeyNotSet is returned by ConfigureLiveKit when the API key or
// secret is not set.
var ErrLiveKitKeyNotSet = errors.New(
	"runner: LIVEKIT_API_KEY and LIVEKIT_API_SECRET must be set in environment variables")

// ConfigureLiveKit is ConfigureLiveKitWithArgs over the program's command-line
// arguments.
func ConfigureLiveKit() (url, token, roomName string, err error) {
	return ConfigureLiveKitWithArgs(os.Args[1:])
}

// ConfigureLiveKitWithArgs reads the LiveKit room and server from the -r/--room
// and -u/--url options in args, or else from LIVEKIT_ROOM_NAME and LIVEKIT_URL,
// and the credentials from LIVEKIT_API_KEY and LIVEKIT_API_SECRET, and mints
// the bot's token for the room. Other arguments are ignored, so the program's
// own flags may sit alongside. It also mints a token for a user and logs it,
// for testing.
func ConfigureLiveKitWithArgs(args []string) (url, token, roomName string, err error) {
	room, urlArg, err := liveKitArgs(args)
	if err != nil {
		return "", "", "", err
	}
	roomName = cmp.Or(room, os.Getenv("LIVEKIT_ROOM_NAME"))
	url = cmp.Or(urlArg, os.Getenv("LIVEKIT_URL"))
	apiKey := os.Getenv("LIVEKIT_API_KEY")
	apiSecret := os.Getenv("LIVEKIT_API_SECRET")
	switch {
	case roomName == "":
		return "", "", "", ErrLiveKitRoomNotSet
	case url == "":
		return "", "", "", ErrLiveKitURLNotSet
	case apiKey == "" || apiSecret == "":
		return "", "", "", ErrLiveKitKeyNotSet
	}
	token, err = GenerateTokenWithAgent(roomName, "jargo Agent", apiKey, apiSecret)
	if err != nil {
		return "", "", "", err
	}
	userToken, err := GenerateToken(roomName, "User", apiKey, apiSecret)
	if err != nil {
		return "", "", "", err
	}
	slog.Info("runner: LiveKit user token", "token", userToken)
	return url, token, roomName, nil
}

// errLiveKitOptionValue reports a -r/--room or -u/--url option with no value.
var errLiveKitOptionValue = errors.New("runner: expected one argument")

// negativeNumberRE matches what argparse takes for a negative number rather
// than an option.
var negativeNumberRE = regexp.MustCompile(`^-\d+$|^-\d*\.\d+$`)

// looksLikeOption reports whether arg is an option rather than a value: it
// starts with "-", and is neither "-" alone nor a negative number.
func looksLikeOption(arg string) bool {
	return strings.HasPrefix(arg, "-") && arg != "-" && !negativeNumberRE.MatchString(arg)
}

// liveKitOption reads arg as one of the -r/--room and -u/--url options:
// which one ('r', 'u', or 0 for neither), and the value it carries, if any.
func liveKitOption(arg string) (option byte, value string, hasValue bool) {
	if long, ok := strings.CutPrefix(arg, "--"); ok {
		name, v, eq := strings.Cut(long, "=")
		if name == "" {
			return 0, "", false
		}
		for _, o := range []string{"room", "url"} {
			if strings.HasPrefix(o, name) {
				return o[0], v, eq
			}
		}
		return 0, "", false
	}
	if len(arg) < 2 || arg[0] != '-' || (arg[1] != 'r' && arg[1] != 'u') {
		return 0, "", false
	}
	if rest := arg[2:]; rest != "" {
		return arg[1], strings.TrimPrefix(rest, "="), true
	}
	return arg[1], "", false
}

// liveKitArgs reads the -r/--room and -u/--url options from args, leaving the
// rest alone. An option is written "-r room", "-rroom", "-r=room", "--room
// room" or "--room=room", and a long one may be shortened to any prefix of
// it ("--ro"). The last one given wins.
func liveKitArgs(args []string) (room, url string, err error) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		option, value, hasValue := liveKitOption(arg)
		var target *string
		switch option {
		case 'r':
			target = &room
		case 'u':
			target = &url
		default:
			continue
		}
		if !hasValue {
			if i+1 >= len(args) || looksLikeOption(args[i+1]) {
				return "", "", fmt.Errorf("%w for %s", errLiveKitOptionValue, arg)
			}
			i++
			value = args[i]
		}
		*target = value
	}
	return room, url, nil
}
