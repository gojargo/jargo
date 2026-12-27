package flows_test

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/flows"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
)

// A flow is a graph of nodes. Each node says what the assistant is after and
// which functions it may call. A function that returns a node is an edge: when
// the model calls it, the conversation moves there.
func ExampleFlowManager() {
	goodbye := &flows.NodeConfig{
		Name:         "goodbye",
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "Thank the guest and say goodbye."}},
		PostActions:  []flows.ActionConfig{{Type: "end_conversation"}},
	}
	partySize := &flows.NodeConfig{
		Name:         "party_size",
		RoleMessage:  "You take reservations for a restaurant.",
		TaskMessages: []frames.Message{{Role: frames.RoleDeveloper, Text: "Ask how many people are coming."}},
		Functions: []flows.FunctionSchema{{
			Name:        "record_party_size",
			Description: "Record how many people are coming.",
			Properties:  map[string]any{"size": map[string]any{"type": "integer"}},
			Required:    []string{"size"},
			Handler: func(
				_ context.Context, args json.RawMessage, fm *flows.FlowManager,
			) (string, *flows.NodeConfig, error) {
				var in struct {
					Size int `json:"size"`
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", nil, err
				}
				fm.State().Set("party_size", in.Size)
				return `{"status": "recorded"}`, goodbye, nil
			},
		}},
	}

	// A real pipeline holds the transport and the STT, LLM and TTS services.
	worker := pipeline.NewWorker(pipeline.New(), pipeline.WorkerConfig{})
	fm, err := flows.New(flows.Config{Worker: worker})
	if err != nil {
		panic(err)
	}
	event.On(fm.Events(), flows.EventNodeEntered, func(_ context.Context, e flows.NodeEntered) {
		fmt.Printf("entered %s from %q\n", e.Node, e.PreviousNode)
	})

	ctx := context.Background()
	if err := fm.Initialize(ctx, partySize); err != nil {
		panic(err)
	}
	// No model runs here to call record_party_size, so move on by hand.
	if err := fm.SetNodeFromConfig(ctx, goodbye); err != nil {
		panic(err)
	}
	// Output:
	// entered party_size from ""
	// entered goodbye from "party_size"
}

// The graph can also be data. The config names the functions and where each one
// leads, and the code behind them is joined to it by name.
func ExampleNewFlow() {
	config, err := flows.FlowConfigFromYAML(`
initial_node: party_size
nodes:
  party_size:
    task_messages:
      - role: developer
        content: Ask how many people are coming.
    functions:
      - name: record_party_size
        transition_to: goodbye
  goodbye:
    task_messages:
      - role: developer
        content: Thank the guest and say goodbye.
`, "")
	if err != nil {
		panic(err)
	}

	flow, err := flows.NewFlow(config, flows.Handlers{
		"record_party_size": flows.FunctionSchema{
			Name:        "record_party_size",
			Description: "Record how many people are coming.",
			Properties:  map[string]any{"size": map[string]any{"type": "integer"}},
			Required:    []string{"size"},
			Handler: func(
				_ context.Context, args json.RawMessage, _ *flows.FlowManager,
			) (string, *flows.NodeConfig, error) {
				fmt.Println("recorded", string(args))
				return `{"status": "recorded"}`, flows.TransitionInYAML, nil
			},
		},
	})
	if err != nil {
		panic(err)
	}

	node := flow.InitialNode()
	fmt.Println("start at", node.Name)

	// The model makes this call during a conversation.
	_, next, err := node.Functions[0].Handler(context.Background(), json.RawMessage(`{"size": 4}`), nil)
	if err != nil {
		panic(err)
	}
	fmt.Println("then go to", next.Name)
	// Output:
	// start at party_size
	// recorded {"size": 4}
	// then go to goodbye
}
