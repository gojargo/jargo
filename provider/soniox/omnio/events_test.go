package omnio_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/gojargo/jargo/provider/soniox/omnio"
)

// A modeled message parses into its type, keeping the fields not modeled; an
// unmodeled type is kept as unknown; a message that is not an object with a
// string type, or lacks a required field, is refused.
func TestParseServerEvent(t *testing.T) {
	t.Parallel()
	evt, err := omnio.ParseServerEvent([]byte("{\"type\": \"agent_output_start\", \"output_index\": 3, \"extra\": 1}"))
	if err != nil {
		t.Fatal(err)
	}
	start, ok := evt.(*omnio.AgentOutputStartEvent)
	if !ok || start.OutputIndex != 3 || !strings.Contains(string(start.Raw), "extra") {
		t.Fatalf("event = %#v", evt)
	}

	evt, err = omnio.ParseServerEvent([]byte("{\"type\": \"something_new\", \"field\": 1}"))
	if err != nil {
		t.Fatal(err)
	}
	if unknown, ok := evt.(*omnio.UnknownServerEvent); !ok || unknown.EventType() != "something_new" {
		t.Fatalf("event = %#v", evt)
	}

	for _, bad := range []string{
		"not json",
		"[1]",
		"{\"type\": 1}",
		"{\"type\": \"agent_output_start\"}",
		"{\"type\": \"tool_call\", \"call_id\": \"c\", \"name\": \"n\", \"arguments\": null}",
		"{\"type\": \"agent_output_audio\", \"output_index\": 0, \"timestamps\": {\"characters\": []}}",
		"{\"type\": \"agent_output_text\", \"output_index\": \"0\", \"text\": \"\"}",
	} {
		if _, err := omnio.ParseServerEvent([]byte(bad)); err == nil {
			t.Errorf("%s parsed", bad)
		}
	}
}

// Optional fields left unset are left out of a client message, so the server
// applies its defaults; a state's content is sent even when nil.
func TestClientEventsLeaveOutUnsetFields(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		event omnio.ClientEvent
		want  string
	}{
		{
			omnio.CreateEvent{Model: "m", Voice: "v", Instructions: "i"},
			"{\"type\":\"create\",\"model\":\"m\",\"voice\":\"v\",\"instructions\":\"i\"}",
		},
		{
			omnio.EventReportEvent{Content: "c", Source: omnio.SourceSystem},
			"{\"type\":\"event\",\"content\":\"c\",\"source\":\"system\"}",
		},
		{omnio.StateEvent{Name: "cart"}, "{\"type\":\"state\",\"name\":\"cart\",\"content\":null}"},
		{omnio.ToolResultEvent{CallID: "c"}, "{\"type\":\"tool_result\",\"call_id\":\"c\"}"},
		{omnio.StopEvent{}, "{\"type\":\"stop\"}"},
	} {
		got, err := json.Marshal(tc.event)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != tc.want {
			t.Errorf("%T = %s, want %s", tc.event, got, tc.want)
		}
	}
}
