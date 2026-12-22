package frames

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/internal/imageenc"
	"github.com/gojargo/jargo/internal/wavenc"
	"github.com/gojargo/jargo/tasks"
)

// Role identifies who authored a conversation message.
type Role string

const (
	// RoleSystem is the system prompt that frames the assistant's behavior.
	RoleSystem Role = "system"
	// RoleUser is a message from the user.
	RoleUser Role = "user"
	// RoleAssistant is a message from the assistant.
	RoleAssistant Role = "assistant"
	// RoleDeveloper is an out-of-band instruction to the model. It carries the
	// results an asynchronous tool reports after its turn has moved on (see
	// AsyncToolMessage). Providers without a developer role take it as a user
	// message.
	RoleDeveloper Role = "developer"
)

// Tool is a function the model may call. Parameters is a JSON-Schema object
// (`{"type":"object","properties":{…},"required":[…]}`) describing the
// arguments the tool accepts.
type Tool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
	// Handler runs the tool. Setting it means the tool carries its own
	// implementation: the LLM service registers it when the toolset is
	// advertised and drops it again when the toolset stops advertising it, so
	// what the model can call and what actually answers stay the same thing.
	//
	// A tool with no Handler is advertise-only, and something must have called
	// RegisterFunction for it. Registering explicitly always wins: a handler
	// registered by hand is never replaced by a tool's own, and never dropped.
	//
	// It is typed as any because the handler signature belongs to the LLM
	// service, which is built on this package. Set it to an llm.FunctionCallHandler;
	// anything else is reported and ignored.
	Handler any
	// Cleanup names a resource this tool works through that outlives the calls it
	// serves, a connection to a tool server being the case that matters. The LLM
	// service releases it when the pipeline tears down, so registering the tool is
	// all it takes to have the connection closed as well. Tools sharing one
	// resource name the same value and it is released once.
	//
	// It is typed as any for the same reason Handler is: what a resource has to
	// implement belongs to the LLM service, which is built on this package. Set
	// it to an llm.ToolCleanup; anything else is reported and ignored.
	Cleanup any
	// CancelOnInterruption sets whether a call to this tool is canceled when the
	// user interrupts. Nil leaves the service's default, which cancels. It is
	// only read for a tool that carries its own Handler: a handler registered by
	// hand carries the options its own registration gave it.
	//
	// A tool that is not canceled is asynchronous: the conversation continues
	// without waiting for it, and its result is delivered whenever it arrives.
	CancelOnInterruption *bool
	// TimeoutSecs bounds how long a call to this tool may take, overriding the
	// service-wide bound. Nil leaves the service-wide one. Like
	// CancelOnInterruption it is only read for a tool that carries a Handler.
	TimeoutSecs *float64
	// CancellableByLLM says whether the model may cancel a running call of this
	// tool, which advertises a cancel tool named for it. Nil leaves the service's
	// default, which is not to. It is only meaningful on an asynchronous tool,
	// and like the two above it is only read for a tool that carries a Handler.
	CancellableByLLM *bool
}

// AdapterType names the wire format a custom tool is written in. Several
// providers share one: everything speaking OpenAI's API reads a tool written
// for OpenAI, whether it arrives over chat completions, the Responses API or a
// realtime session.
type AdapterType string

const (
	// AdapterTypeOpenAI is OpenAI's tool format: chat completions, the Responses
	// API and the Realtime API alike.
	AdapterTypeOpenAI AdapterType = "openai"
	// AdapterTypeGemini is Gemini's tool format.
	AdapterTypeGemini AdapterType = "gemini"
)

// ToolsSchema is the toolset a conversation advertises.
//
// Standard holds the tools every provider is offered, described the same way
// for all of them. Custom holds tools written in one provider's own format, for
// the ones no common description fits: a hosted search tool, say, which the
// provider implements itself rather than calling back for. A provider is only
// ever sent the custom tools written for its own format, so a conversation
// carrying them is still usable with every other provider.
//
// A custom tool is the tool type its adapter's package defines, or plain data
// in the provider's own JSON shape (a map[string]any, as a toolset decoded from
// JSON holds it), which is sent as it is given. Not every provider takes them:
// Anthropic has no custom tools, and anything under
// a key it does not read is left out.
type ToolsSchema struct {
	Standard []Tool
	Custom   map[AdapterType][]any
}

// clone returns a schema sharing nothing with this one, so a later change to
// either is invisible to the other.
func (s ToolsSchema) clone() ToolsSchema {
	out := ToolsSchema{Standard: append([]Tool(nil), s.Standard...)}
	if len(s.Custom) > 0 {
		out.Custom = make(map[AdapterType][]any, len(s.Custom))
		for k, v := range s.Custom {
			out.Custom[k] = append([]any(nil), v...)
		}
	}
	return out
}

// Empty reports whether the schema advertises no tools at all: no standard
// tools and no custom tools for any format. An empty schema is the same as no
// toolset, which is what a conversation advertising nothing carries.
func (s ToolsSchema) Empty() bool { return len(s.Standard) == 0 && len(s.Custom) == 0 }

// CustomFor returns the custom tools written for the named format, or nil if
// there are none.
func (s ToolsSchema) CustomFor(t AdapterType) []any { return s.Custom[t] }

// ToolCall is a request from the model to invoke a tool. Args is the raw JSON
// arguments the model produced.
type ToolCall struct {
	ID   string
	Name string
	Args json.RawMessage
}

// ToolResult is the outcome of a tool invocation, paired to a ToolCall by ID.
type ToolResult struct {
	ID      string
	Name    string
	Content string
}

// ContentPartType says what a ContentPart holds.
type ContentPartType string

const (
	// ContentPartText is a part holding text.
	ContentPartText ContentPartType = "text"
	// ContentPartImageURL is a part holding an image, by URL: a data URL for an
	// image the message carries, or a URL the provider fetches.
	ContentPartImageURL ContentPartType = "image_url"
	// ContentPartFileBase64 is a part holding a file inline, as a base64 data
	// URL.
	ContentPartFileBase64 ContentPartType = "file_base64"
	// ContentPartFileURL is a part holding a file by URL, which is resolved when
	// the conversation is sent: the provider fetches it itself when it can.
	ContentPartFileURL ContentPartType = "file_url"
	// ContentPartInputAudio is a part holding audio inline, for a model that
	// listens to it.
	ContentPartInputAudio ContentPartType = "input_audio"
)

// ContentInputAudio is the audio a ContentPartInputAudio part holds.
type ContentInputAudio struct {
	// Data is the audio file, base64-encoded.
	Data string
	// Format is the audio file's format, such as "wav".
	Format string
}

// ContentFile is the file a ContentPartFileBase64 or ContentPartFileURL part
// holds.
type ContentFile struct {
	// FileData is the file as a base64 data URL, for a ContentPartFileBase64.
	FileData string
	// URL is where the file is, for a ContentPartFileURL.
	URL string
	// Filename is the file's name, or "".
	Filename string
	// MIMEType is the file's MIME type, such as "application/pdf".
	MIMEType string
}

// ContentPart is one part of a message whose content is a list of parts rather
// than plain text, such as an image with the text that goes with it.
type ContentPart struct {
	// Type says which of the fields below the part holds.
	Type ContentPartType
	// Text is the part's text, for a ContentPartText.
	Text string
	// ImageURL is the image's URL, for a ContentPartImageURL.
	ImageURL string
	// Detail is how closely the model looks at the image, for a
	// ContentPartImageURL, such as "low" or "high", or "" for the provider's
	// default.
	Detail string
	// File is the file, for a ContentPartFileBase64 or a ContentPartFileURL.
	File ContentFile
	// InputAudio is the audio, for a ContentPartInputAudio.
	InputAudio ContentInputAudio
}

// Message is a single conversation turn. A plain turn carries Text; an assistant
// turn that invoked tools also carries ToolCalls; a turn returning tool outputs
// carries ToolResults. A turn whose content is more than text, such as an
// image, carries it as Content.
//
// A message may instead be written in one provider's own format, which is what
// LLM and Native carry. See [NewLLMSpecificMessage].
type Message struct {
	Role Role
	Text string
	// Content is the message's content as a list of parts, and replaces Text
	// when it is set.
	Content []ContentPart
	// ToolCalls is set on an assistant message that requested tool calls.
	ToolCalls []ToolCall
	// ToolResults is set on a message returning the outputs of tool calls.
	ToolResults []ToolResult
	// LLM names the provider this message is written for. When it is set the
	// message is that provider's own and no other's: only its adapter sends it,
	// and every other adapter leaves it out (see LLMContext.MessagesFor).
	LLM string
	// Native is the message as that provider's API takes it, in the type that
	// provider's adapter defines. It is only read when LLM is set, and the
	// adapter it names is the only thing that knows how to read it.
	Native any
}

// NewLLMSpecificMessage builds a message written in one provider's own format,
// for something the universal conversation has no representation for: a
// reasoning block a model wants handed back to it, a content type only one
// provider takes.
//
// llm is the identifier that provider's adapter answers to
// (adapter.LLMAdapter.IDForLLMSpecificMessages), and native is the message in
// the type that adapter defines. A conversation carrying one can still be sent
// to any provider: the ones it was not written for leave it out.
func NewLLMSpecificMessage(llm string, native any) Message {
	return Message{LLM: llm, Native: native}
}

// IsLLMSpecific reports whether the message is written in one provider's own
// format rather than in the universal one.
func (m Message) IsLLMSpecific() bool { return m.LLM != "" }

// StandardText returns the text of a message in the universal format, joining
// the text parts of one whose content is a list of parts, or "" for a message
// in a provider's own format or one that carries no text.
func (m Message) StandardText() string {
	if m.IsLLMSpecific() {
		return ""
	}
	if len(m.Content) == 0 {
		return m.Text
	}
	texts := make([]string, 0, len(m.Content))
	for _, p := range m.Content {
		if p.Type == ContentPartText && p.Text != "" {
			texts = append(texts, p.Text)
		}
	}
	return strings.Join(texts, " ")
}

// CreateImageURLMessage builds a message holding an image by URL, after the
// text that goes with it when there is any. An empty role is the user.
func CreateImageURLMessage(role Role, url, text string) Message {
	if role == "" {
		role = RoleUser
	}
	content := make([]ContentPart, 0, 2)
	if text != "" {
		content = append(content, ContentPart{Type: ContentPartText, Text: text})
	}
	content = append(content, ContentPart{Type: ContentPartImageURL, ImageURL: url})
	return Message{Role: role, Content: content}
}

// CreateFileMessage builds a message holding a file, after the text that goes
// with it when there is any. An empty role is the user.
//
// file is a base64 data URL for a FileSourceBytes file, or a URL for a
// FileSourceURL one, which is kept unresolved: when the conversation is sent,
// the provider either fetches it itself or is given its content.
func CreateFileMessage(role Role, typ FileSourceType, format, file, name, text string) Message {
	if typ == FileSourceURL {
		return CreateFileURLMessage(role, format, file, name, text)
	}
	if role == "" {
		role = RoleUser
	}
	content := make([]ContentPart, 0, 2)
	if text != "" {
		content = append(content, ContentPart{Type: ContentPartText, Text: text})
	}
	content = append(content, ContentPart{
		Type: ContentPartFileBase64,
		File: ContentFile{FileData: file, Filename: name, MIMEType: format},
	})
	return Message{Role: role, Content: content}
}

// CreateFileURLMessage builds a message holding an image or a file by URL,
// after the text that goes with it when there is any. An empty role is the
// user.
func CreateFileURLMessage(role Role, format, url, filename, text string) Message {
	if role == "" {
		role = RoleUser
	}
	content := make([]ContentPart, 0, 2)
	if text != "" {
		content = append(content, ContentPart{Type: ContentPartText, Text: text})
	}
	content = append(content, ContentPart{
		Type: ContentPartFileURL,
		File: ContentFile{URL: url, Filename: filename, MIMEType: format},
	})
	return Message{Role: role, Content: content}
}

// CreateImageMessage builds a message holding an image, after the text that
// goes with it when there is any. An empty role is the user.
//
// format is the pixel format of raw pixels, such as "RGB" or "RGBA", which are
// encoded as a JPEG, or the MIME type of an image already encoded, such as
// "image/jpeg", which keeps its bytes. The image travels as a data URL.
func CreateImageMessage(role Role, format string, width, height int, image []byte, text string) (Message, error) {
	data, contentType, err := imageenc.Encode(image, width, height, format)
	if err != nil {
		return Message{}, err
	}
	url := "data:" + contentType + ";base64," + base64.StdEncoding.EncodeToString(data)
	return CreateImageURLMessage(role, url, text), nil
}

// defaultAudioMessageText is the text an audio message opens with when none is
// given.
const defaultAudioMessageText = "Audio follows"

// errNoAudioFrames is returned for an audio message built from no audio.
var errNoAudioFrames = errors.New("frames: an audio message needs at least one audio frame")

// CreateAudioMessage builds a message holding audio, as a text part followed by
// the frames' audio joined into one WAV file. An empty role is the user, and an
// empty text is "Audio follows".
//
// The frames are taken to share the first one's sample rate and channel count.
// Encoding runs off the session's loop, so a long recording does not hold the
// session up.
func CreateAudioMessage(role Role, audioFrames []AudioFrame, text string) (Message, error) {
	if len(audioFrames) == 0 {
		return Message{}, errNoAudioFrames
	}
	if role == "" {
		role = RoleUser
	}
	if text == "" {
		text = defaultAudioMessageText
	}
	var encoded string
	tasks.Await(func() {
		first := audioFrames[0].AudioData()
		var pcm []byte
		for _, f := range audioFrames {
			pcm = append(pcm, f.AudioData().Audio...)
		}
		wav := wavenc.Encode(pcm, first.SampleRate, first.NumChannels)
		encoded = base64.StdEncoding.EncodeToString(wav)
	})
	return Message{Role: role, Content: []ContentPart{
		{Type: ContentPartText, Text: text},
		{Type: ContentPartInputAudio, InputAudio: ContentInputAudio{Data: encoded, Format: "wav"}},
	}}, nil
}

// clone returns a message that shares nothing with this one. Copying the struct
// alone would copy the slice headers, leaving both messages pointing at one
// array: a tool result updated in place would then be rewritten under whoever
// holds the other copy, mid-read.
//
// Native is copied as it stands. What it points at belongs to the provider's
// adapter, which is the only thing that can read it, so there is nothing here
// that could copy it; treat a native message as written once and not edited
// afterwards.
func (m Message) clone() Message {
	if len(m.Content) > 0 {
		m.Content = append([]ContentPart(nil), m.Content...)
	}
	if len(m.ToolCalls) > 0 {
		m.ToolCalls = append([]ToolCall(nil), m.ToolCalls...)
	}
	if len(m.ToolResults) > 0 {
		m.ToolResults = append([]ToolResult(nil), m.ToolResults...)
	}
	return m
}

// clonePointers returns a deep copy of the messages behind pointers, one that no
// later in-place update can reach.
func clonePointers(msgs []*Message) []Message {
	out := make([]Message, len(msgs))
	for i, m := range msgs {
		out[i] = m.clone()
	}
	return out
}

// CopyMessages copies messages, each behind a pointer of its own, for an
// [LLMContextRealtimePatch] to refer to. The copies are deep ones.
func CopyMessages(msgs []Message) []*Message {
	out := make([]*Message, len(msgs))
	for i, m := range msgs {
		out[i] = new(m.clone())
	}
	return out
}

// LLMContext holds the conversation so far: a system prompt plus the running
// list of user and assistant messages. The user and assistant aggregators
// append to a shared context as the conversation proceeds, and the LLM service
// reads it to generate each response. It is safe for concurrent use.
type LLMContext struct {
	mu     sync.Mutex
	system string
	recall string // transient retrieved context (e.g. long-term memories) for the next generation
	// messages holds each message behind a pointer that stays the same for as
	// long as the message is in the conversation. The pointer tells a message
	// from an equal one, which a realtime patch and a realtime service rely on.
	messages   []*Message
	tools      ToolsSchema
	toolChoice ToolChoice
	// appliedRealtimePatches is the ids of the patches ApplyRealtimePatch has
	// applied.
	appliedRealtimePatches map[uint64]struct{}
}

// NewLLMContext builds a context with the given system prompt.
func NewLLMContext(system string) *LLMContext {
	return &LLMContext{system: system}
}

// System returns the system prompt the LLM should run with.
func (c *LLMContext) System() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.systemLocked()
}

// systemLocked composes the base system prompt with any transient recalled
// context. The caller must hold c.mu.
func (c *LLMContext) systemLocked() string {
	parts := make([]string, 0, 2)
	if c.system != "" {
		parts = append(parts, c.system)
	}
	if c.recall != "" {
		parts = append(parts, c.recall)
	}
	return strings.Join(parts, "\n\n")
}

// SystemParts returns the system prompt split at its first volatile point:
// stable is the part that survives from one turn to the next, volatile the
// transient recalled context that a memory service replaces every turn.
// Concatenated with a blank line between them they are exactly System().
//
// The split exists for prompt caching. A provider that caches a prefix of the
// prompt can only reuse it while that prefix is byte-identical, so a breakpoint
// placed after the recalled context would be rewritten every turn and never
// read back. Caching stable and leaving volatile outside the breakpoint keeps
// the bulk of the prompt reusable.
func (c *LLMContext) SystemParts() (stable, volatile string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.system, c.recall
}

// SetRecall sets transient retrieved context (typically long-term memories
// surfaced by a memory service) that is folded into the system prompt for
// subsequent generations, replacing any previous value. The text is used
// verbatim, so include any framing (e.g. a "recalled memories" header) in it. A
// memory processor refreshes it each turn; pass "" to clear it.
func (c *LLMContext) SetRecall(recall string) {
	c.mu.Lock()
	c.recall = recall
	c.mu.Unlock()
}

// Recall returns the transient retrieved context folded into the system prompt,
// or "" if none is set.
func (c *LLMContext) Recall() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.recall
}

// SetSystem replaces the system prompt. Used to switch the assistant's behavior
// mid-session (the next generation picks up the new prompt).
func (c *LLMContext) SetSystem(system string) {
	c.mu.Lock()
	c.system = system
	c.mu.Unlock()
}

// Tools returns a copy of the standard tools the model may call: the ones
// described the same way for every provider. For the whole toolset, custom
// tools included, see ToolsSchema.
//
// It is what the conversation advertises. A tool the LLM service implements
// itself is not here: that belongs to the service, and lives on the adapter it
// converts through, so a conversation shared by two services does not offer
// each of them the other's.
func (c *LLMContext) Tools() []Tool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Tool(nil), c.tools.Standard...)
}

// ToolsSchema returns a copy of the whole toolset the conversation advertises,
// the tools written in one provider's own format included. It is what an
// adapter reads.
func (c *LLMContext) ToolsSchema() ToolsSchema {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tools.clone()
}

// SetTools replaces the set of tools the model may call.
//
// This mutates the context and notifies nobody. A text LLM reads the context on
// its next run and so picks the change up, but a realtime (speech-to-speech)
// service is generating continuously and will keep offering the old toolset. To
// change tools on a running pipeline, push an [LLMSetToolsFrame] instead: the
// aggregator applies it here and forwards it downstream so realtime services are
// told. Use this directly only to seed the toolset before the pipeline starts.
func (c *LLMContext) SetTools(tools []Tool) {
	c.mu.Lock()
	c.tools = ToolsSchema{Standard: tools}
	c.mu.Unlock()
}

// SetToolsSchema replaces the whole toolset, the tools written in one
// provider's own format included. The same caveat as SetTools applies: on a
// running pipeline push an [LLMSetToolsFrame] so realtime services learn of the
// change.
func (c *LLMContext) SetToolsSchema(schema ToolsSchema) {
	c.mu.Lock()
	c.tools = schema.clone()
	c.mu.Unlock()
}

// ToolChoice returns whether the model may or must call a tool, or which one.
// It is the zero ToolChoice unless set, which leaves the provider's default in
// place.
func (c *LLMContext) ToolChoice() ToolChoice {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.toolChoice
}

// SetToolChoice sets whether the model may or must call a tool, or which one;
// the zero ToolChoice clears it. The same caveat as SetTools applies: on a
// running pipeline push an [LLMSetToolChoiceFrame] so realtime services learn of
// the change.
func (c *LLMContext) SetToolChoice(choice ToolChoice) {
	c.mu.Lock()
	c.toolChoice = choice
	c.mu.Unlock()
}

// SetMessages replaces the conversation messages, in contrast to the Add methods
// which append. The system prompt, tools and rolling summary are left alone. On
// a running pipeline push an [LLMMessagesUpdateFrame] so the replacement is
// ordered against the conversation rather than racing an in-flight generation.
//
// A message equal to one the conversation held, in the same order, is that same
// message: it keeps its pointer (see MessagePointers). SetMessagePointers says
// which message is which where equal ones could be confused.
func (c *LLMContext) SetMessages(messages []Message) {
	c.mu.Lock()
	defer c.mu.Unlock()
	replaced := CopyMessages(messages)
	for _, kept := range pairKeptMessages(c.messages, replaced) {
		replaced[kept.newIndex] = c.messages[kept.index]
	}
	c.messages = replaced
}

// SetMessagePointers replaces the conversation messages with the ones behind the
// pointers given, which the conversation then holds. It is SetMessages for code
// that builds the new list from MessagePointers.
func (c *LLMContext) SetMessagePointers(messages []*Message) {
	c.mu.Lock()
	c.messages = slices.Clone(messages)
	c.mu.Unlock()
}

// ApplyRealtimePatch makes a realtime patch's change to the messages, and
// records that the context applied it. A realtime patch is a change a realtime
// LLM service has already handled. See [LLMContextRealtimePatch].
func (c *LLMContext) ApplyRealtimePatch(patch *LLMContextRealtimePatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.messages = patch.Apply(c.messages)
	if c.appliedRealtimePatches == nil {
		c.appliedRealtimePatches = make(map[uint64]struct{})
	}
	c.appliedRealtimePatches[patch.identifier()] = struct{}{}
}

// HasAppliedRealtimePatch reports whether ApplyRealtimePatch has applied the
// patch to this context. A realtime service reads it to tell how far the context
// has caught up with the changes the service has already handled.
func (c *LLMContext) HasAppliedRealtimePatch(patch *LLMContextRealtimePatch) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.appliedRealtimePatches[patch.identifier()]
	return ok
}

// TransformMessages replaces the conversation with what transform makes of it.
// The function is given a copy, so a transform that keeps a reference to what it
// was handed cannot edit the conversation behind its back; what it returns is
// what the conversation becomes.
func (c *LLMContext) TransformMessages(transform func([]Message) []Message) {
	if transform == nil {
		return
	}
	c.SetMessages(transform(c.Messages()))
}

// AddUserMessage appends a user message.
func (c *LLMContext) AddUserMessage(text string) {
	c.mu.Lock()
	c.messages = append(c.messages, &Message{Role: RoleUser, Text: text})
	c.mu.Unlock()
}

// AddAssistantMessage appends an assistant message.
func (c *LLMContext) AddAssistantMessage(text string) {
	c.mu.Lock()
	c.messages = append(c.messages, &Message{Role: RoleAssistant, Text: text})
	c.mu.Unlock()
}

// AddImageFrameMessage appends a message holding an image, built as
// CreateImageMessage builds it. An empty role is the user.
func (c *LLMContext) AddImageFrameMessage(
	format string, width, height int, image []byte, text string, role Role,
) error {
	m, err := CreateImageMessage(role, format, width, height, image, text)
	if err != nil {
		return err
	}
	c.AddMessage(m)
	return nil
}

// AddAudioFramesMessage appends a user message holding audio, built as
// CreateAudioMessage builds it.
func (c *LLMContext) AddAudioFramesMessage(audioFrames []AudioFrame, text string) error {
	m, err := CreateAudioMessage(RoleUser, audioFrames, text)
	if err != nil {
		return err
	}
	c.AddMessage(m)
	return nil
}

// isFileOrImage reports whether a part is an attachment a provider may reject.
func isFileOrImage(p ContentPart) bool {
	return p.Type == ContentPartFileBase64 || p.Type == ContentPartFileURL || p.Type == ContentPartImageURL
}

// AddFileFrameMessage appends a message holding a file, after the text that
// goes with it when there is any. An empty role is the user. See
// CreateFileMessage for what file holds.
func (c *LLMContext) AddFileFrameMessage(typ FileSourceType, format, file, text, name string, role Role) {
	c.AddMessage(CreateFileMessage(role, typ, format, file, name, text))
}

// RemoveInvalidFileMessage removes the oldest message holding a file or an
// image added since the model's last reply, and reports whether it found one.
//
// An LLM service calls it once a provider has rejected a request over the file
// content it carried, so the conversation does not keep failing on the same
// file. Providers do not say which file they rejected, so this is a heuristic:
// only messages after the last assistant message are candidates, since that
// reply proves everything before it was accepted, and if the oldest candidate
// was not the culprit the next failure removes the next one. Audio does not
// count: it is ordinary conversation, not an attachment.
func (c *LLMContext) RemoveInvalidFileMessage() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	since := 0
	for i, m := range slices.Backward(c.messages) {
		if m.LLM == "" && m.Role == RoleAssistant {
			since = i + 1
			break
		}
	}
	for i := since; i < len(c.messages); i++ {
		m := c.messages[i]
		if m.LLM != "" {
			continue
		}
		if slices.ContainsFunc(m.Content, isFileOrImage) {
			slog.Warn("removing a message holding a file or an image from the context, after an invalid response")
			c.messages = slices.Delete(c.messages, i, i+1)
			return true
		}
	}
	return false
}

// ReplaceLastAssistantText replaces the text of the most recent message when it
// is a plain assistant message (one carrying no tool calls or results),
// reporting whether it did. The assistant aggregator uses it to keep an
// in-progress assistant turn updated with the words spoken so far, so that an
// interruption leaves exactly the spoken text in the context.
func (c *LLMContext) ReplaceLastAssistantText(text string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := len(c.messages); n > 0 {
		m := c.messages[n-1]
		if m.Role == RoleAssistant && len(m.ToolCalls) == 0 && len(m.ToolResults) == 0 {
			m.Text = text
			return true
		}
	}
	return false
}

// AddMessage appends a message as it stands. The assistant aggregator uses it
// for the developer messages an asynchronous tool call reports its progress
// through (see AsyncToolMessage). It returns the message as the conversation
// holds it, which MessagePointers lists too.
func (c *LLMContext) AddMessage(m Message) *Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.messages = append(c.messages, &m)
	return &m
}

// AddMessages appends messages as they stand, in order.
func (c *LLMContext) AddMessages(messages []Message) {
	c.mu.Lock()
	for _, m := range messages {
		c.messages = append(c.messages, &m)
	}
	c.mu.Unlock()
}

// AddAssistantToolCall appends an assistant message requesting a single tool
// call. One message per call, each followed straight away by that call's result
// message, is what keeps every tool-use block adjacent to the tool-result block
// answering it, so the conversation is a valid one at every moment rather than
// only once a turn has finished.
func (c *LLMContext) AddAssistantToolCall(call ToolCall) {
	c.mu.Lock()
	c.messages = append(c.messages, &Message{Role: RoleAssistant, ToolCalls: []ToolCall{call}})
	c.mu.Unlock()
}

// AddToolResult appends a message returning the output of a single tool call.
// It is written as soon as the call starts, carrying a placeholder, and updated
// in place by UpdateToolResult once the call reports.
func (c *LLMContext) AddToolResult(r ToolResult) {
	c.mu.Lock()
	c.messages = append(c.messages, &Message{Role: RoleUser, ToolResults: []ToolResult{r}})
	c.mu.Unlock()
}

// UpdateToolResult rewrites the content of every result message belonging to
// toolCallID, reporting whether it found one. Updating in place, rather than
// appending, is what stops a late result from landing after messages that were
// added while the call was running, which would separate it from the tool call
// it answers.
func (c *LLMContext) UpdateToolResult(toolCallID, content string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	found := false
	for _, m := range c.messages {
		if m.IsLLMSpecific() {
			continue
		}
		for i := range m.ToolResults {
			if m.ToolResults[i].ID == toolCallID {
				m.ToolResults[i].Content = content
				found = true
			}
		}
	}
	return found
}

// Messages returns a copy of the conversation messages, deep enough that a
// later update cannot reach it. A tool result is rewritten in place once its
// call reports, so a caller reading a shallow copy would be reading an array
// being written under it. See [MessagesOptions] for what opts change.
func (c *LLMContext) Messages(opts ...MessagesOptions) []Message {
	c.mu.Lock()
	msgs := clonePointers(c.messages)
	c.mu.Unlock()
	return applyMessagesOptions(msgs, opts)
}

// MessagePointers returns the conversation messages themselves, in order, for
// code that has to tell one from an equal one: a realtime LLM service matching
// its provider's items to messages, or an [LLMContextRealtimePatch]. A message
// keeps its pointer for as long as it is in the conversation. Treat what the
// pointers lead to as read-only, and read it from the session's own tasks: a
// tool result is still filled in in place. Use Messages for anything else.
func (c *LLMContext) MessagePointers() []*Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.messages)
}

// WithMessagePointers returns a new context with this one's system prompt, tools
// and tool choice, holding messages behind the pointers given rather than copies.
// A realtime LLM service uses it to read the conversation ahead of the changes
// this context has yet to record.
func (c *LLMContext) WithMessagePointers(messages []*Message) *LLMContext {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &LLMContext{
		system: c.system, recall: c.recall, tools: c.tools.clone(), toolChoice: c.toolChoice,
		messages: slices.Clone(messages),
	}
}

// MessagesOptions changes how Messages and MessagesFor return the messages.
type MessagesOptions struct {
	// TruncateLargeValues returns the messages with large values shortened, for
	// a log or a trace. In a message in the universal format, binary data is
	// replaced with a short placeholder: an image's data URL becomes
	// "data:image/...", and the data of an audio part or an inline file
	// becomes "...". In a message written in a provider's own format, whose
	// structure only that provider knows, every string longer than 100
	// characters is cut to its first 100, followed by "...(N chars)".
	TruncateLargeValues bool
}

// applyMessagesOptions applies opts to msgs, which the caller owns.
func applyMessagesOptions(msgs []Message, opts []MessagesOptions) []Message {
	for _, o := range opts {
		if o.TruncateLargeValues {
			return truncateLargeValuesFromMessages(msgs)
		}
	}
	return msgs
}

// maxLoggedStringLength is how long a string in a provider's own message can be
// before TruncateLargeValues cuts it.
const maxLoggedStringLength = 100

// truncateLargeValuesFromMessages shortens the large values of msgs in place, a
// copy the caller owns. A provider's own message is replaced rather than edited,
// since what its Native points at is shared with the conversation.
func truncateLargeValuesFromMessages(msgs []Message) []Message {
	for i := range msgs {
		m := &msgs[i]
		if m.IsLLMSpecific() {
			m.Native = truncateLongStrings(m.Native, maxLoggedStringLength)
			continue
		}
		for j := range m.Content {
			p := &m.Content[j]
			switch p.Type {
			case ContentPartImageURL:
				if strings.HasPrefix(p.ImageURL, "data:image/") {
					p.ImageURL = "data:image/..."
				}
			case ContentPartInputAudio:
				p.InputAudio.Data = "..."
			case ContentPartFileBase64:
				p.File.FileData = "..."
			case ContentPartText, ContentPartFileURL:
				// Neither carries binary data.
			}
		}
	}
	return msgs
}

// truncateLongStrings returns a copy of v in which every string longer than
// maxLength characters is cut to its first maxLength, followed by
// "...(N chars)". The copy keeps v's type, so the adapter that owns a native
// message can still read it.
func truncateLongStrings(v any, maxLength int) any {
	if v == nil {
		return nil
	}
	return truncateValue(reflect.ValueOf(v), maxLength).Interface()
}

func truncateValue(v reflect.Value, maxLength int) reflect.Value {
	switch v.Kind() {
	case reflect.String:
		s := v.String()
		n := utf8.RuneCountInString(s)
		if n <= maxLength {
			return v
		}
		out := reflect.New(v.Type()).Elem()
		out.SetString(fmt.Sprintf("%s...(%d chars)", string([]rune(s)[:maxLength]), n))
		return out
	case reflect.Map, reflect.Slice, reflect.Array:
		return truncateCollection(v, maxLength)
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return v
		}
		if v.Kind() == reflect.Pointer {
			out := reflect.New(v.Type().Elem())
			out.Elem().Set(truncateValue(v.Elem(), maxLength))
			return out
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(truncateValue(v.Elem(), maxLength))
		return out
	case reflect.Struct:
		// Unexported fields cannot be rewritten, so they are copied as they are.
		out := reflect.New(v.Type()).Elem()
		out.Set(v)
		for i := range v.NumField() {
			if f := out.Field(i); f.CanSet() {
				f.Set(truncateValue(v.Field(i), maxLength))
			}
		}
		return out
	default:
		return v
	}
}

// truncateCollection is truncateValue for a map, a slice or an array.
func truncateCollection(v reflect.Value, maxLength int) reflect.Value {
	switch v.Kind() {
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		for it := v.MapRange(); it.Next(); {
			out.SetMapIndex(it.Key(), truncateValue(it.Value(), maxLength))
		}
		return out
	case reflect.Slice:
		// Bytes are binary data rather than text, and are left as they are.
		if v.IsNil() || v.Type().Elem().Kind() == reflect.Uint8 {
			return v
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			out.Index(i).Set(truncateValue(v.Index(i), maxLength))
		}
		return out
	default:
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(truncateValue(v.Index(i), maxLength))
		}
		return out
	}
}

// MessagesFor returns the messages to send to the named provider: every
// universal one, plus the provider's own, and none written for a different
// provider. It is what an adapter reads rather than Messages, so a conversation
// carrying one provider's native messages can still be sent to another.
//
// Leaving a message out is reported: a message written for a provider that
// never sees it is almost always a mistake, and it would otherwise go missing
// in silence. See [MessagesOptions] for what opts change.
func (c *LLMContext) MessagesFor(llm string, opts ...MessagesOptions) []Message {
	c.mu.Lock()
	msgs := clonePointers(c.messages)
	c.mu.Unlock()

	out := make([]Message, 0, len(msgs))
	dropped := 0
	for _, m := range msgs {
		if m.IsLLMSpecific() && m.LLM != llm {
			dropped++
			continue
		}
		out = append(out, m)
	}
	if dropped > 0 {
		slog.Error("leaving out conversation messages written for another provider",
			"llm", llm, "messages", dropped)
	}
	return applyMessagesOptions(out, opts)
}

// LLMContextFrame carries the conversation context to the LLM service to
// trigger a response. It belongs to no category: it is neither a system, a
// data nor a control frame, and is queued and dropped by an interruption like
// a data frame.
type LLMContextFrame struct {
	BaseFrame
	// Context is the conversation to generate a response from.
	Context *LLMContext
	// Speculation reports that this inference is speculative, run from a
	// provisional conversation that is not part of the real one. Its reply must
	// not reach the user or the conversation until the turn is confirmed, and
	// the service must not run tool calls for it.
	Speculation bool
}

// NewLLMContextFrame builds an LLMContextFrame.
func NewLLMContextFrame(ctx *LLMContext) *LLMContextFrame {
	return &LLMContextFrame{
		BaseFrame: NewBaseFrame("LLMContextFrame"),
		Context:   ctx,
	}
}

// LLMContextRealtimeAttachFrame attaches the context to a realtime LLM service,
// leaving its session as it is.
//
// A realtime LLM service starts its session when its first [LLMContextFrame]
// arrives: it sets up its provider's conversation from the context and asks for
// a response. A context edit, such as an [LLMMessagesUpdateFrame], can reach the
// service before then, and the service needs the context to work out what the
// edit changes. This frame gives the service the context ahead of time and
// starts nothing.
//
// The user aggregator pushes this frame each time a realtime LLM service
// announces itself with an [LLMServiceMetadataFrame]. It is a system frame.
type LLMContextRealtimeAttachFrame struct {
	BaseSystemFrame
	// Context is the conversation.
	Context *LLMContext
}

// NewLLMContextRealtimeAttachFrame builds an LLMContextRealtimeAttachFrame.
func NewLLMContextRealtimeAttachFrame(ctx *LLMContext) *LLMContextRealtimeAttachFrame {
	return &LLMContextRealtimeAttachFrame{
		BaseSystemFrame: NewBaseSystemFrame("LLMContextRealtimeAttachFrame"),
		Context:         ctx,
	}
}

// LLMContextRealtimeMessageWrittenFrame reports a message written to the
// context from what a realtime LLM service heard or said.
//
// A realtime LLM service's provider keeps the conversation as a list of items,
// each with an id. The aggregators write what the user and the bot said to the
// context later, from the transcripts and the text the service pushes. This
// frame tells the service which of its provider's items a message was written
// from, so the service can find them when an [LLMMessagesUpdateFrame] or an
// [LLMMessagesTransformFrame] removes the message or inserts after it.
//
// An aggregator pushes this frame towards the service each time it writes a
// message from text that carries a TextFrame.LLMProviderItemID. It is a system
// frame.
type LLMContextRealtimeMessageWrittenFrame struct {
	BaseSystemFrame
	// Message is the message, behind the same pointer as in the context.
	Message *Message
	// ProviderItemIDs is the ids of the provider's items the message was written
	// from, in the order their text arrived.
	ProviderItemIDs []string
}

// NewLLMContextRealtimeMessageWrittenFrame builds an
// LLMContextRealtimeMessageWrittenFrame.
func NewLLMContextRealtimeMessageWrittenFrame(
	message *Message, providerItemIDs []string,
) *LLMContextRealtimeMessageWrittenFrame {
	return &LLMContextRealtimeMessageWrittenFrame{
		BaseSystemFrame: NewBaseSystemFrame("LLMContextRealtimeMessageWrittenFrame"),
		Message:         message,
		ProviderItemIDs: providerItemIDs,
	}
}

// LLMRunFrame instructs the LLM service to process the current context and
// generate a response. Queue it to make the bot speak first at the start of a
// session, or to re-run after editing the context. It carries no data. The
// user aggregator runs its current shared context. It is a data frame.
type LLMRunFrame struct {
	BaseDataFrame
}

// NewLLMRunFrame builds an LLMRunFrame.
func NewLLMRunFrame() *LLMRunFrame {
	return &LLMRunFrame{BaseDataFrame: NewBaseDataFrame("LLMRunFrame")}
}

// LLMSetToolsFrame changes the set of tools advertised to the model
// mid-conversation. The context aggregator applies it to the shared context and
// forwards it downstream: a text LLM picks the change up on its next run, but a
// realtime (speech-to-speech) service is generating continuously and would never
// see it, so it must be told. Always change tools through this frame rather than
// calling LLMContext.SetTools directly, or realtime services will keep using the
// old toolset. It is a data frame, so the change is ordered against the
// surrounding conversation instead of racing an in-flight generation.
type LLMSetToolsFrame struct {
	BaseDataFrame
	// Tools is the new toolset. Tools written in one provider's own format
	// travel in its Custom tools, keyed by format. An empty schema clears the
	// tools.
	Tools ToolsSchema
}

// NewLLMSetToolsFrame builds an LLMSetToolsFrame advertising tools.
func NewLLMSetToolsFrame(tools ToolsSchema) *LLMSetToolsFrame {
	return &LLMSetToolsFrame{
		BaseDataFrame: NewBaseDataFrame("LLMSetToolsFrame"),
		Tools:         tools,
	}
}

// LLMSetToolChoiceFrame changes whether the model may or must call a tool, or
// names the tool it must call. Like LLMSetToolsFrame it is applied to the shared
// context and forwarded downstream so realtime services learn of the change. It
// is a data frame.
type LLMSetToolChoiceFrame struct {
	BaseDataFrame
	// ToolChoice is the new setting: a mode such as ToolChoiceRequired, or a
	// named tool such as ToolChoiceFunction("get_weather").
	ToolChoice ToolChoice
}

// NewLLMSetToolChoiceFrame builds an LLMSetToolChoiceFrame.
func NewLLMSetToolChoiceFrame(choice ToolChoice) *LLMSetToolChoiceFrame {
	return &LLMSetToolChoiceFrame{
		BaseDataFrame: NewBaseDataFrame("LLMSetToolChoiceFrame"),
		ToolChoice:    choice,
	}
}

// LLMMessagesUpdateFrame replaces the conversation messages in the shared
// context, in contrast to LLMMessagesAppendFrame which adds to them. Use it to
// swap the conversation wholesale, for example when restoring a saved session
// or resetting the conversation without rebuilding the pipeline. It is a data
// frame, so the replacement is ordered against the surrounding conversation.
//
// A function call still in progress whose tool message the new messages do not
// include is canceled. To keep a call running, keep its tool call message and
// its tool message.
type LLMMessagesUpdateFrame struct {
	BaseDataFrame
	// Messages replaces the context's current messages.
	Messages []Message
	// RunLLM reports whether the LLM should run on the updated context.
	RunLLM bool
	// RealtimePatch is the frame's change as a realtime LLM service handled it,
	// which the assistant aggregator applies to the context. The service sets it
	// as the frame passes through. Nil for a frame no realtime service handled.
	RealtimePatch *LLMContextRealtimePatch

	// pointers is the messages of a frame that names the conversation's own. Nil
	// for one that gives them by value alone.
	pointers []*Message
}

// NewLLMMessagesUpdateFrame builds an LLMMessagesUpdateFrame. A message equal to
// one the conversation holds stands for it. Where the conversation holds equal
// messages and it matters which of them stays, use
// [NewLLMMessagesUpdateFrameFromPointers].
func NewLLMMessagesUpdateFrame(messages []Message) *LLMMessagesUpdateFrame {
	return &LLMMessagesUpdateFrame{
		BaseDataFrame: NewBaseDataFrame("LLMMessagesUpdateFrame"),
		Messages:      messages,
	}
}

// NewLLMMessagesUpdateFrameFromPointers builds an LLMMessagesUpdateFrame from
// messages behind pointers: the ones [LLMContext.MessagePointers] returned, to
// keep those very messages, and any new ones. Messages is filled in with copies,
// for a processor that reads the frame; changing it changes nothing.
func NewLLMMessagesUpdateFrameFromPointers(messages []*Message) *LLMMessagesUpdateFrame {
	f := NewLLMMessagesUpdateFrame(clonePointers(messages))
	f.pointers = append([]*Message{}, messages...)
	return f
}

// MessagePointers returns the messages that replace the conversation's, each
// behind a pointer: the conversation's own where the frame was built from them,
// and copies otherwise.
func (f *LLMMessagesUpdateFrame) MessagePointers() []*Message {
	if f.pointers != nil {
		return slices.Clone(f.pointers)
	}
	return CopyMessages(f.Messages)
}

// ApplyTo replaces the messages of a context with the frame's.
func (f *LLMMessagesUpdateFrame) ApplyTo(c *LLMContext) {
	if f.pointers != nil {
		c.SetMessagePointers(f.pointers)
		return
	}
	c.SetMessages(f.Messages)
}

// LLMMessagesTransformFrame rewrites the conversation messages in the shared
// context with a function of them, in contrast to LLMMessagesUpdateFrame which
// replaces them with a list settled in advance. Use it when what the
// conversation should become depends on what it currently is: redacting what a
// tool returned, dropping the turns about a topic the user asked to forget. It
// is a data frame, so the rewrite is ordered against the surrounding
// conversation.
//
// A function call still in progress whose tool message the transform removes is
// canceled, as with LLMMessagesUpdateFrame.
type LLMMessagesTransformFrame struct {
	BaseDataFrame
	// Transform takes the context's current messages and returns what they
	// should become.
	Transform func([]Message) []Message
	// RunLLM reports whether the LLM should run on the rewritten context.
	RunLLM bool
	// RealtimePatch is the frame's change as a realtime LLM service handled it,
	// which the assistant aggregator applies to the context. The service sets it
	// as the frame passes through. Nil for a frame no realtime service handled.
	RealtimePatch *LLMContextRealtimePatch
}

// NewLLMMessagesTransformFrame builds an LLMMessagesTransformFrame.
func NewLLMMessagesTransformFrame(transform func([]Message) []Message) *LLMMessagesTransformFrame {
	return &LLMMessagesTransformFrame{
		BaseDataFrame: NewBaseDataFrame("LLMMessagesTransformFrame"),
		Transform:     transform,
	}
}

// Compile-time interface checks.
var (
	_ Frame     = (*LLMContextFrame)(nil)
	_ DataFrame = (*LLMRunFrame)(nil)
	_ DataFrame = (*LLMSetToolsFrame)(nil)
	_ DataFrame = (*LLMSetToolChoiceFrame)(nil)
	_ DataFrame = (*LLMMessagesUpdateFrame)(nil)
)

// LLMEnablePromptCachingFrame turns a provider's prompt caching on or off, so
// the conversation's stable prefix is cached and read back on the next turn
// rather than being charged for again. It is a data frame, so it is ordered
// against the conversation it applies to.
type LLMEnablePromptCachingFrame struct {
	BaseDataFrame
	// Enable reports whether prompt caching should be on.
	Enable bool
}

// NewLLMEnablePromptCachingFrame builds an LLMEnablePromptCachingFrame.
func NewLLMEnablePromptCachingFrame(enable bool) *LLMEnablePromptCachingFrame {
	return &LLMEnablePromptCachingFrame{
		BaseDataFrame: NewBaseDataFrame("LLMEnablePromptCachingFrame"),
		Enable:        enable,
	}
}

// LLMContextAssistantTurnFrame carries the aggregated text of a completed
// assistant turn.
//
// The assistant aggregator broadcasts it as a turn ends, carrying the text it
// wrote to the conversation, so processors on either side can act on each
// completed reply without an observer of their own. With expressive
// conversation on, it is the words alone, while the conversation keeps the
// expression tags the LLM wrote. It is a data frame.
type LLMContextAssistantTurnFrame struct {
	BaseDataFrame
	// Text is what the assistant said this turn.
	Text string
	// Timestamp is when the assistant's turn began, in ISO 8601.
	Timestamp string
}

// NewLLMContextAssistantTurnFrame builds an LLMContextAssistantTurnFrame.
func NewLLMContextAssistantTurnFrame(text, timestamp string) *LLMContextAssistantTurnFrame {
	return &LLMContextAssistantTurnFrame{
		BaseDataFrame: NewBaseDataFrame("LLMContextAssistantTurnFrame"),
		Text:          text,
		Timestamp:     timestamp,
	}
}

// LLMContextUserTurnFrame carries the aggregated text of a user turn, as written
// to the LLM context.
//
// The user aggregator broadcasts it each time it writes what the user said to
// the conversation, so it holds what the bot heard: a transcription the
// aggregator leaves out, such as one while the user is muted, is not in it. It
// is the user's side of LLMContextAssistantTurnFrame. It is a data frame.
//
// A turn answered from an eager end of turn is also broadcast as a speculation,
// ahead of the inference that answers it, so processors after the LLM learn the
// turn before its held response is released. A UserTurnResponseCancelFrame
// withdraws it, and the turn written to the context once it ends can differ
// from it.
type LLMContextUserTurnFrame struct {
	BaseDataFrame
	// Text is the user's aggregated transcript for this turn.
	Text string
	// Timestamp is when the user's turn began, in ISO 8601.
	Timestamp string
	// Speculation reports whether this is the turn a speculative inference
	// answers, written only to a provisional context and not yet part of the
	// conversation.
	Speculation bool
	// Perception is the reading of how the user spoke that is written at the
	// head of the user message, with expressive conversation on and a
	// perception producer in the pipeline, or nil. Part of expressive
	// conversation (alpha).
	Perception []expressive.PerceptionSignal
}

// NewLLMContextUserTurnFrame builds an LLMContextUserTurnFrame.
func NewLLMContextUserTurnFrame(text, timestamp string) *LLMContextUserTurnFrame {
	return &LLMContextUserTurnFrame{
		BaseDataFrame: NewBaseDataFrame("LLMContextUserTurnFrame"),
		Text:          text,
		Timestamp:     timestamp,
	}
}

// LLMContextAssistantTimestampFrame carries when an assistant message was
// written, for a consumer keeping its own record of the conversation alongside
// the context. It is a data frame.
type LLMContextAssistantTimestampFrame struct {
	BaseDataFrame
	// Timestamp is when the assistant message was created, in ISO 8601.
	Timestamp string
}

// NewLLMContextAssistantTimestampFrame builds an LLMContextAssistantTimestampFrame.
func NewLLMContextAssistantTimestampFrame(timestamp string) *LLMContextAssistantTimestampFrame {
	return &LLMContextAssistantTimestampFrame{
		BaseDataFrame: NewBaseDataFrame("LLMContextAssistantTimestampFrame"),
		Timestamp:     timestamp,
	}
}
