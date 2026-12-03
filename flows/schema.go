package flows

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	"github.com/gojargo/jargo/internal/ordered"
)

//go:generate go run ./internal/writeschema

// jsonSchemaDialect is the draft the schema follows, declared so validators and
// editors apply its rules without guessing.
const jsonSchemaDialect = "https://json-schema.org/draft/2020-12/schema"

// The descriptions of the models a flow config document is made of.
const (
	schemaDescriptionFlowConfig = `A conversation flow described as data.

Load one with FlowConfigFromFile for a YAML or JSON file,
FlowConfigFromYAML for YAML text, FlowConfigFromJSON for JSON text, or
FlowConfigFromMap for a document that is already parsed.

!include resolves paths on the application's file system and can read
any file the process can read, so it belongs only in configs the
application ships. Load a config from another source, such as a request
body, with FlowConfigFromYAML and no base directory, which rejects
!include, or with FlowConfigFromJSON.

Prompt text may refer to the manager's state with {{ key }}
placeholders: a node's role_message, the content of its task_messages,
and the text of a tts_say action. The FlowManager fills them from its
state each time it enters the node, so a value stored by a handler
earlier in the conversation can appear in a later prompt.
{{ order.size }} walks into a stored map. A key that is not in state is
an error when the node is entered. To show the LLM a literal {{ key }},
escape it as \{{ key }}.

Metadata: a node and a function each take an optional metadata mapping
of JSON values, for whatever the application wants to keep with them,
such as the id of the element a node stands for in an editor. The flow
carries it and never acts on it, and it is never sent to the LLM. A
Flow copies it onto the nodes and functions it builds, and the
FlowManager passes it to node-entered handlers and to an RTVI client as
the flow moves. Metadata is sent to the client, so keep anything the
end user should not see out of it.

Subflows: a set of nodes used by several flows, or several times in
one, is written once as a subflow under flows. A node runs it by naming
it as its flow, in place of prompts and functions of its own, and says
where the subflow's return leads:

    initial_node: verify_caller
    flows:
      verification: !include verification.yaml
    nodes:
      verify_caller:
        flow: verification
        return_to: book
      book:
        ...

Entering such a node enters the subflow at its first node. Inside a
subflow a transition target names one of its own nodes, or is return,
which leads to the return_to of the node running it; to return to two
places, run the subflow from two nodes. return_to may be omitted for a
subflow that never returns. A Flow builds a subflow's nodes once for
each node that runs it, named <node>.<subflow node>, so everything
before the dot is the node that runs the subflow; that is the name the
FlowManager reports as its current node, and the node-entered event
gives the running node separately as its parent. A config that has
subflows therefore cannot have a dot in a node name. A subflow's nodes
cannot run subflows, and global_functions are offered at them too.

Parameters:
    initial_node: Name of the node the flow starts in.
    nodes: The flow's nodes, keyed by name.
    global_functions: Tools offered at every node.
    flows: Subflows the flow's nodes can run, keyed by flow id.`
	schemaDescriptionAction = `A pre- or post-action on a node.

The built-in tts_say and end_conversation types take no handler. The
built-in function type requires one: the handler runs inline in the
pipeline, queued behind the bot's turn. A custom type may name a handler
too, which then runs immediately when the node's actions execute; a
custom type without one must be registered in code with
FlowManager.RegisterAction. Any additional keys pass through to the
handler. The text of a tts_say action may contain {{ key }}
placeholders; see FlowConfig.

Parameters:
    type: Action type identifier.
    handler: Name of the handler in the handlers a Flow is built with.
        Required for function, optional for custom types, not allowed
        on tts_say or end_conversation.`
	schemaDescriptionBranch = `A transition chosen by a field of the tool's result.

Parameters:
    field: Key of the tool's result whose value selects the case.
    cases: Result value to node name. Keys may be written as strings,
        booleans, or numbers; they match the result value by its
        canonical string, so true: matches a result of true.
    default: Node to transition to when the value matches no case.
        When omitted, an unmatched value stays on the current node.`
	schemaDescriptionFunction = `A tool offered at a node.

Ordinarily the entry names a FunctionSchema in the handlers a Flow is
built with, and the tool's description and parameters come from that
function. A transition_only entry is defined entirely here instead: it
takes no parameters, runs no code, and moves the conversation to
transition_to when the LLM calls it.

Parameters:
    name: The tool's name, as the LLM sees it. For an ordinary entry,
        also the name of the FunctionSchema in the handlers.
    transition_only: Whether the tool is defined here rather than in
        code. Requires description and a transition_to that names a
        node.
    description: What the tool is for, for the LLM. Only a
        transition_only entry has one; a FunctionSchema carries its own.
    transition_to: Node to transition to after the tool completes, or
        a Branch. Omitted for tools that stay on the current node.
        Inside a subflow a target may also be return; see "Subflows"
        in FlowConfig.
    metadata: JSON data the application attaches to the tool. See
        "Metadata" in FlowConfig.`
	schemaDescriptionMessage = `One message in a node's task_messages.

Parameters:
    role: Message role, e.g. developer or system.
    content: Message text. May contain {{ key }} placeholders; see
        FlowConfig.`
	schemaDescriptionNode = `One node of the flow.

A node either prompts the LLM, with task_messages and the fields that
go with them, or runs a subflow, with flow and return_to in their
place. See "Subflows" in FlowConfig.

Parameters:
    task_messages: What the LLM should do at this node. Required
        unless the node runs a subflow.
    role_message: The bot's role or personality, sent as the LLM's
        system instruction on entering this node. It persists across
        transitions until another node sets its own. May contain
        {{ key }} placeholders; see FlowConfig.
    functions: Tools offered at this node, in addition to the
        config's global_functions.
    pre_actions: Actions run before the LLM responds at this node.
    post_actions: Actions run after the LLM responds at this node.
    context_strategy: How the LLM context is updated on entering this
        node. Defaults to the FlowManager's strategy.
    respond_immediately: Whether the LLM responds as soon as the node
        is entered. Defaults to true.
    metadata: JSON data the application attaches to the node. See
        "Metadata" in FlowConfig.
    flow: Id of the subflow this node runs, a key of the config's
        flows. A node that runs a subflow takes only return_to and
        metadata besides.
    return_to: The node that return in the subflow leads to. May be
        omitted when the subflow never returns.`
	schemaDescriptionSubflow = `A set of nodes that a flow's nodes can run.

Inside a subflow a function transitions to one of the subflow's own
nodes, or to return. See "Subflows" in FlowConfig.

Parameters:
    initial_node: Name of the node the subflow starts in.
    nodes: The subflow's nodes, keyed by name.`
)

// The JSON Schema keywords and types the schema is written with.
const (
	kwProperties = "properties"
	kwRequired   = "required"
	kwMaxItems   = "maxItems"
	kwAdditional = "additionalProperties"
	kwDefault    = "default"
	typeString   = "string"
	typeNull     = "null"
	typeObject   = "object"
)

// The names of the models, as the schema's $defs has them.
const (
	defAction   = "Action"
	defBranch   = "Branch"
	defFunction = "Function"
	defMessage  = "Message"
	defNode     = "Node"
	defSubflow  = "Subflow"
)

// FlowConfigJSONSchema returns the JSON Schema of a flow config document, as
// the repository ships it in flow_config.schema.json for editors and other
// tools to vendor. Regenerate the file with go generate when a model changes.
func FlowConfigJSONSchema() ([]byte, error) {
	model := schemaModel("FlowConfig", schemaDescriptionFlowConfig, false, []schemaField{
		{locInitialNode, schemaType(typeString), true},
		{locNodes, schemaMapOf(defNode, true), true},
		{locGlobals, schemaListOf(defFunction), false},
		{locFlows, schemaMapOf(defSubflow, false), false},
	})
	// $schema leads, then $defs, then the model's keys, as they sort.
	schema := ordered.Object{
		{Key: "$schema", Value: jsonSchemaDialect},
		{Key: "$defs", Value: schemaDefs()},
	}
	raw, err := append(schema, model...).MarshalJSON()
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := json.Indent(&out, raw, "", "  "); err != nil {
		return nil, err
	}
	out.WriteByte('\n')
	return out.Bytes(), nil
}

// schemaDefs is the models a flow config refers to, by name.
func schemaDefs() ordered.Object {
	return ordered.Object{
		{Key: defAction, Value: schemaModel(defAction, schemaDescriptionAction, true, []schemaField{
			{locType, schemaType(typeString), true},
			{locHandler, schemaOptional(schemaType(typeString)), false},
		})},
		{Key: defBranch, Value: schemaModel(defBranch, schemaDescriptionBranch, false, []schemaField{
			{locField, schemaType(typeString), true},
			{"cases", ordered.Object{
				{Key: kwAdditional, Value: schemaType(typeString)},
				{Key: "minProperties", Value: 1},
				{Key: locType, Value: typeObject},
			}, true},
			{locDefault, schemaOptional(schemaType(typeString)), false},
		})},
		{Key: defFunction, Value: schemaFunction()},
		{Key: "JsonValue", Value: ordered.Object{}},
		{Key: defMessage, Value: schemaModel(defMessage, schemaDescriptionMessage, false, []schemaField{
			{locRole, schemaType(typeString), true},
			{locContent, schemaType(typeString), true},
		})},
		{Key: defNode, Value: schemaNode()},
		{Key: defSubflow, Value: schemaModel(defSubflow, schemaDescriptionSubflow, false, []schemaField{
			{locInitialNode, schemaType(typeString), true},
			{locNodes, schemaMapOf(defNode, true), true},
		})},
	}
}

// schemaFunction is the Function model: a transition_only entry needs a
// description and a node name to transition to, and only it takes a
// description.
func schemaFunction() ordered.Object {
	model := schemaModel(defFunction, schemaDescriptionFunction, false, []schemaField{
		{locName, schemaType(typeString), true},
		{locTransitionOnly, schemaBool(false), false},
		{locDescription, schemaOptional(schemaType(typeString)), false},
		{locTransitionTo, schemaOptional(schemaType(typeString), schemaRef(defBranch)), false},
		{locMetadata, schemaMetadata(), false},
	})
	return schemaSorted(append(model,
		ordered.Field{Key: "else", Value: ordered.Object{
			{Key: "not", Value: ordered.Object{{Key: kwRequired, Value: []string{locDescription}}}},
		}},
		ordered.Field{Key: "if", Value: ordered.Object{
			{Key: kwProperties, Value: ordered.Object{{Key: locTransitionOnly, Value: schemaConst(true)}}},
			{Key: kwRequired, Value: []string{locTransitionOnly}},
		}},
		ordered.Field{Key: "then", Value: ordered.Object{
			{Key: kwProperties, Value: ordered.Object{{Key: locTransitionTo, Value: schemaType(typeString)}}},
			{Key: kwRequired, Value: []string{locDescription, locTransitionTo}},
		}},
	))
}

// schemaNode is the Node model: a node that runs a flow takes nothing that
// prompts the LLM, and one that does not needs task messages and no return_to.
func schemaNode() ordered.Object {
	model := schemaModel(defNode, schemaDescriptionNode, false, []schemaField{
		{locTaskMessages, schemaListOf(defMessage), false},
		{locRoleMessage, schemaOptional(schemaType(typeString)), false},
		{locFunctions, schemaListOf(defFunction), false},
		{locPreActions, schemaListOf(defAction), false},
		{locPostActions, schemaListOf(defAction), false},
		{locStrategy, schemaOptional(ordered.Object{
			{Key: "enum", Value: []string{string(ContextStrategyAppend), string(ContextStrategyReset)}},
			{Key: locType, Value: typeString},
		}), false},
		{locRespond, schemaBool(true), false},
		{locMetadata, schemaMetadata(), false},
		{locFlow, schemaOptional(schemaType(typeString)), false},
		{locReturnTo, schemaOptional(schemaType(typeString)), false},
	})
	empty := ordered.Object{{Key: kwMaxItems, Value: 0}}
	return schemaSorted(append(model,
		ordered.Field{Key: "else", Value: ordered.Object{
			{Key: kwProperties, Value: ordered.Object{{Key: locReturnTo, Value: schemaType(typeNull)}}},
			{Key: kwRequired, Value: []string{locTaskMessages}},
		}},
		ordered.Field{Key: "if", Value: ordered.Object{
			{Key: kwProperties, Value: ordered.Object{{Key: locFlow, Value: schemaType(typeString)}}},
			{Key: kwRequired, Value: []string{locFlow}},
		}},
		ordered.Field{Key: "then", Value: ordered.Object{
			{Key: kwProperties, Value: ordered.Object{
				{Key: locTaskMessages, Value: empty},
				{Key: locRoleMessage, Value: schemaType(typeNull)},
				{Key: locFunctions, Value: empty},
				{Key: locPreActions, Value: empty},
				{Key: locPostActions, Value: empty},
				{Key: locStrategy, Value: schemaType(typeNull)},
				{Key: locRespond, Value: schemaConst(true)},
			}},
		}},
	))
}

// schemaField is one property of a model.
type schemaField struct {
	name     string
	schema   ordered.Object
	required bool
}

// schemaModel is the schema of one model: its keys sorted, its properties in
// field order, each titled after its name.
func schemaModel(title, description string, extraKeys bool, fields []schemaField) ordered.Object {
	properties := make(ordered.Object, 0, len(fields))
	var required []string
	for _, f := range fields {
		titled := append(ordered.Object{}, f.schema...)
		titled = append(titled, ordered.Field{Key: "title", Value: schemaTitle(f.name)})
		properties = append(properties, ordered.Field{Key: f.name, Value: schemaSorted(titled)})
		if f.required {
			required = append(required, f.name)
		}
	}
	model := ordered.Object{
		{Key: kwAdditional, Value: extraKeys},
		{Key: locDescription, Value: description},
		{Key: kwProperties, Value: properties},
		{Key: "title", Value: title},
		{Key: locType, Value: typeObject},
	}
	if required != nil {
		model = append(model, ordered.Field{Key: kwRequired, Value: required})
	}
	return schemaSorted(model)
}

// schemaSorted is o with its keys in order.
func schemaSorted(o ordered.Object) ordered.Object {
	out := append(ordered.Object{}, o...)
	slices.SortStableFunc(out, func(a, b ordered.Field) int { return strings.Compare(a.Key, b.Key) })
	return out
}

// schemaTitle is a property's title: its name with each word capitalized.
func schemaTitle(name string) string {
	words := strings.Split(name, "_")
	for i, w := range words {
		if w != "" {
			words[i] = strings.ToUpper(w[:1]) + w[1:]
		}
	}
	return strings.Join(words, " ")
}

func schemaType(t string) ordered.Object { return ordered.Object{{Key: locType, Value: t}} }

func schemaConst(v any) ordered.Object { return ordered.Object{{Key: "const", Value: v}} }

func schemaBool(def bool) ordered.Object {
	return ordered.Object{{Key: kwDefault, Value: def}, {Key: locType, Value: "boolean"}}
}

func schemaRef(model string) ordered.Object {
	return ordered.Object{{Key: "$ref", Value: "#/$defs/" + model}}
}

func schemaListOf(model string) ordered.Object {
	return ordered.Object{{Key: "items", Value: schemaRef(model)}, {Key: locType, Value: "array"}}
}

func schemaMapOf(model string, nonEmpty bool) ordered.Object {
	out := ordered.Object{{Key: kwAdditional, Value: schemaRef(model)}}
	if nonEmpty {
		out = append(out, ordered.Field{Key: "minProperties", Value: 1})
	}
	return append(out, ordered.Field{Key: locType, Value: typeObject})
}

// schemaOptional is a property that may be any of options or null, null by
// default.
func schemaOptional(options ...ordered.Object) ordered.Object {
	anyOf := make([]any, 0, len(options)+1)
	for _, o := range options {
		anyOf = append(anyOf, o)
	}
	anyOf = append(anyOf, schemaType(typeNull))
	return ordered.Object{{Key: "anyOf", Value: anyOf}, {Key: kwDefault, Value: nil}}
}

func schemaMetadata() ordered.Object {
	return schemaOptional(ordered.Object{
		{Key: kwAdditional, Value: schemaRef("JsonValue")},
		{Key: locType, Value: typeObject},
	})
}
