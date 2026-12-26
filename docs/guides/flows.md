---
title: Conversation flows
linkTitle: Conversation flows
weight: 9
description: Build a conversation as a series of steps with the experimental flows package.
---

> **Experimental:** the `flows` package is still experimental, so its API may change. Pin a version and expect to adjust your code when you upgrade.

A flow builds a conversation as a series of steps, called nodes. Each node gives the model a role and a task for that step, plus the functions it may call while it is there. When a function handler returns the next node, the conversation moves to that step and the model gets the new node's instructions.

Use a flow when the conversation has a shape you want to enforce, such as taking an order, booking a table or collecting a few details in order. For an open-ended chat with no fixed steps, a single system prompt is simpler.

## A small example

The [hello_world example](https://github.com/gojargo/jargo/tree/main/examples/flows/hello_world) has two nodes. The first asks for the user's favourite colour:

```go
func createInitialNode() *flows.NodeConfig {
	return &flows.NodeConfig{
		Name:        "initial",
		RoleMessage: "You are an inquisitive child. Use very simple language. " +
			"Ask simple questions. You must ALWAYS use one of the available " +
			"functions to progress the conversation.",
		TaskMessages: []frames.Message{{
			Role: frames.RoleDeveloper,
			Text: "Say 'Hello world' and ask what is the user's favorite color. " +
				"Wait for the user to answer; call record_favorite_color only " +
				"with the color they tell you.",
		}},
		Functions: []flows.FunctionSchema{{
			Name:        "record_favorite_color",
			Description: "Record the color the user said is their favorite.",
			Properties: map[string]any{
				"color": map[string]any{"type": "string", "description": "The user's favorite color."},
			},
			Required: []string{"color"},
			Handler:  recordFavoriteColor,
		}},
	}
}
```

Step by step:

1. `Name` identifies the node.
2. `RoleMessage` sets who the bot is for this step.
3. `TaskMessages` say what to do in this step. Here the bot greets the user and asks one question.
4. `Functions` lists the tools the model may call in this node. Each function has a name, a description, its arguments in `Properties` and `Required`, and a `Handler` in your code.

## Moving to the next step

The handler does the work, then returns the next node:

```go
func recordFavoriteColor(
	_ context.Context, args json.RawMessage, _ *flows.FlowManager,
) (string, *flows.NodeConfig, error) {
	var in struct {
		Color string `json:"color"`
	}
	if err := json.Unmarshal(args, &in); err != nil {
		return "", nil, err
	}
	fmt.Println("Your favorite color is: " + in.Color)
	result, err := json.Marshal(in.Color)
	if err != nil {
		return "", nil, err
	}
	return string(result), createEndNode(), nil
}
```

The three return values are the function result for the model, the next node, and an error. Returning `createEndNode()` moves the conversation to that node, which thanks the user and ends the conversation. Returning a nil node keeps the conversation in the current step.

The end node is an ordinary node whose task is to say goodbye. It can end the call with the built-in `end_conversation` post-action after speaking, as the example shows.

To start the flow, build a manager with the initial node and add it to your pipeline. The example wires this up in `onBotReady`:

```go
flowManager, err := flows.NewFlowManager(
	worker, llm, contextAggregator, createInitialNode(), nil,
)
if err != nil {
	return err
}
if err := flowManager.Initialize(); err != nil {
	return err
}
```

## The same flow in YAML

A flow can also be described as data, with no code in the config. Tools that need code are resolved by name from handlers you register in Go. The one exception is a `transition_only` function, which only moves the conversation to another node and needs no code:

```yaml
initial_node: greet
nodes:
  greet:
    role_message: You are a friendly order-taking assistant.
    task_messages:
      - role: developer
        content: Greet the caller and ask whether they want pizza or sushi.
    functions:
      - name: choose_pizza
        transition_only: true
        description: The caller wants to order pizza.
        transition_to: pizza
      - name: choose_sushi
        transition_only: true
        description: The caller wants to order sushi.
        transition_to: sushi
  pizza:
    task_messages:
      - role: developer
        content: Take a pizza order.
  sushi:
    task_messages:
      - role: developer
        content: Take a sushi order.
```

Load a YAML file with `flows.FlowConfigFromFile`, YAML text with `flows.FlowConfigFromYAML`, or JSON with `flows.FlowConfigFromJSON`. A config is validated when it loads: the initial node must exist, every transition must name a node, tool names must be unique within a node, and every action must be well formed.

## Where to look next

- The package comment in `flows/doc.go` explains the ideas in more depth.
- The [flows examples](https://github.com/gojargo/jargo/tree/main/examples/flows) include larger flows, such as food ordering and patient intake.
