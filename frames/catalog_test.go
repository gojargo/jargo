package frames_test

// A catalog sweep over every constructible frame type.
//
// Frames are mostly declaration: a constructor that fills a few fields and a
// String that renders them. Testing each one by hand would be dozens of
// near-identical functions, so instead every frame is listed once here and the
// invariants that hold for all of them are checked in one place: the name label,
// the String prefix, and exactly one of the system/data/control categories.
// Anything a specific frame does beyond that has its own test below or in
// concrete_test.go.

import (
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gojargo/jargo/audio/turn"
	"github.com/gojargo/jargo/audio/vad"
	"github.com/gojargo/jargo/expressive"
	"github.com/gojargo/jargo/frames"
)

// category is the frame class a type belongs to. A frame belongs to at most
// one, which is what decides whether an interruption may drop it.
type category int

const (
	system category = iota
	data
	control
	uncategorized
	// systemData is a system frame that is also a data frame, through a data
	// frame it is a kind of: InputTextRawFrame is a TextFrame.
	systemData
)

func (c category) String() string {
	switch c {
	case system:
		return "system"
	case data:
		return "data"
	case control:
		return "control"
	case uncategorized:
		return "uncategorized"
	case systemData:
		return "system and data"
	}
	return "unknown"
}

// catalogEntry is one frame type: how to build it, the label it should report,
// and the class it belongs to.
type catalogEntry struct {
	label string
	cat   category
	build func() frames.Frame
	// wantString is what the frame's String renders after its name: empty for
	// a frame that renders its name alone, the fields in parentheses for one
	// that renders its payload.
	wantString string
	// uninterruptible marks frames that must survive a barge-in.
	uninterruptible bool
}

// namedProcessor is a stand-in for the processor a pause or resume frame is
// addressed to; the frames only ever read its name.
type namedProcessor string

func (n namedProcessor) Name() string { return string(n) }

// catalog lists every frame a caller can construct. Adding a frame type means
// adding a line here.
//
//nolint:funlen,maintidx // a flat catalog of every frame type; length is the point
func catalog() []catalogEntry {
	return []catalogEntry{
		// System frames: priority delivery, unaffected by interruptions.
		{
			label: "StartFrame", cat: system,
			build: func() frames.Frame { return frames.NewStartFrame() },
		},
		{
			label: "CancelFrame", cat: system, wantString: "(reason: None)",
			build: func() frames.Frame { return frames.NewCancelFrame() },
		},
		{
			label: "ErrorFrame", cat: system, wantString: "(error: boom, fatal: False)",
			build: func() frames.Frame { return frames.NewErrorFrame("boom") },
		},
		{
			label: "FatalErrorFrame", cat: system, wantString: "(error: boom, fatal: True)",
			build: func() frames.Frame { return frames.NewFatalErrorFrame("boom") },
		},
		{
			label: "CancelWorkerFrame", cat: system, wantString: "(reason: None)",
			build: func() frames.Frame { return frames.NewCancelWorkerFrame() },
		},
		{
			label: "InterruptionWorkerFrame", cat: system,
			build: func() frames.Frame { return frames.NewInterruptionWorkerFrame() },
		},
		{
			label: "InterruptionFrame", cat: system,
			build: func() frames.Frame { return frames.NewInterruptionFrame() },
		},
		{
			label: "FrameProcessorPauseUrgentFrame", cat: system,
			build: func() frames.Frame { return frames.NewFrameProcessorPauseUrgentFrame(namedProcessor("p")) },
		},
		{
			label: "FrameProcessorResumeUrgentFrame", cat: system,
			build: func() frames.Frame { return frames.NewFrameProcessorResumeUrgentFrame(namedProcessor("p")) },
		},
		{
			label: "UserStartedSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserStartedSpeakingFrame() },
		},
		{
			label: "UserStoppedSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserStoppedSpeakingFrame() },
		},
		{
			label: "ProposedUserStartedSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewProposedUserStartedSpeakingFrame() },
		},
		{
			label: "ProposedUserStoppedSpeakingFrame", cat: control,
			build: func() frames.Frame { return frames.NewProposedUserStoppedSpeakingFrame() },
		},
		{
			label: "STTMuteFrame", cat: system,
			build: func() frames.Frame { return frames.NewSTTMuteFrame(true) },
		},
		{
			label: "ClientConnectedFrame", cat: system,
			build: func() frames.Frame { return frames.NewClientConnectedFrame() },
		},
		{
			label: "ClientDisconnectedFrame", cat: system,
			build: func() frames.Frame { return frames.NewClientDisconnectedFrame("") },
		},
		{
			label: "BotConnectedFrame", cat: system,
			build: func() frames.Frame { return frames.NewBotConnectedFrame() },
		},
		{
			label: "InputTextRawFrame", cat: systemData, wantString: "(pts: None, source: None, text: [typed])",
			build: func() frames.Frame { return frames.NewInputTextRawFrame("typed") },
		},
		{
			label: "UserAudioRawFrame", cat: system,
			wantString: "(pts: None, user: user-1, source: None, size: 4, frames: 2, sample_rate: 16000, channels: 1)",
			build: func() frames.Frame {
				return frames.NewUserAudioRawFrame("user-1", []byte{0, 0, 0, 0}, 16000, 1)
			},
		},
		{
			label: "InputImageRawFrame", cat: system,
			wantString: "(pts: None, source: None, size: (2, 1), format: RGB)",
			build: func() frames.Frame {
				return frames.NewInputImageRawFrame(make([]byte, 6), 2, 1, "RGB")
			},
		},
		{
			label: "UserImageRawFrame", cat: system,
			wantString: "(pts: None, user: user-1, source: None, size: (2, 1), " +
				"format: RGB, text: None, append_to_context: False)",
			build: func() frames.Frame {
				return frames.NewUserImageRawFrame("user-1", make([]byte, 6), 2, 1, "RGB")
			},
		},
		{
			label: "InputFileRawFrame", cat: system, wantString: "(pts: None, type: bytes)",
			build: func() frames.Frame {
				return frames.NewInputFileRawFrame(
					"data:application/pdf;base64,abc", frames.FileSourceBytes, "", "application/pdf")
			},
		},
		{
			label: "UserFileRawFrame", cat: system,
			wantString: "(pts: None, user: user-1, format: application/pdf, type: url, text: , append_to_context: False)",
			build: func() frames.Frame {
				return frames.NewUserFileRawFrame(
					"user-1", "https://example.com/a.pdf", frames.FileSourceURL, "", "application/pdf")
			},
		},
		{
			label: "UserImageRequestFrame", cat: system,
			wantString: "(user: user-1, text: None, append_to_context: False, None)",
			build:      func() frames.Frame { return frames.NewUserImageRequestFrame("user-1") },
		},
		{
			label: "OutputImageRawFrame", cat: data,
			wantString: "(pts: None, destination: None, size: (2, 1), format: RGB)",
			build: func() frames.Frame {
				return frames.NewOutputImageRawFrame(make([]byte, 6), 2, 1, "RGB")
			},
		},
		{
			label: "URLImageRawFrame", cat: data,
			wantString: "(pts: None, url: https://example.com/a.png, size: (2, 1), format: RGB)",
			build: func() frames.Frame {
				return frames.NewURLImageRawFrame("https://example.com/a.png", nil, 2, 1, "RGB")
			},
		},
		{
			label: "AssistantImageRawFrame", cat: data,
			wantString: "(pts: None, destination: None, size: (2, 1), format: RGB)",
			build: func() frames.Frame {
				return frames.NewAssistantImageRawFrame(make([]byte, 6), 2, 1, "RGB")
			},
		},
		{
			label: "SpriteFrame", cat: data, wantString: "(pts: None, size: 2)",
			build: func() frames.Frame {
				return frames.NewSpriteFrame([]*frames.OutputImageRawFrame{
					frames.NewOutputImageRawFrame(nil, 1, 1, "RGB"),
					frames.NewOutputImageRawFrame(nil, 1, 1, "RGB"),
				})
			},
		},
		{
			label: "BotStartedSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewBotStartedSpeakingFrame() },
		},
		{
			label: "BotStoppedSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewBotStoppedSpeakingFrame() },
		},
		{
			label: "UserSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserSpeakingFrame() },
		},
		{
			label: "BotSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewBotSpeakingFrame() },
		},
		{
			label: "UserMuteStartedFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserMuteStartedFrame() },
		},
		{
			label: "UserMuteStoppedFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserMuteStoppedFrame() },
		},
		{
			label: "VADUserStartedSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewVADUserStartedSpeakingFrame(1.5, time.Now()) },
		},
		{
			label: "VADUserStoppedSpeakingFrame", cat: system,
			build: func() frames.Frame { return frames.NewVADUserStoppedSpeakingFrame(2.25, time.Now()) },
		},
		{
			label: "STTMetadataFrame", cat: system,
			build: func() frames.Frame { return frames.NewSTTMetadataFrame("stt", 300*time.Millisecond) },
		},
		{
			label: "UserIdleTimeoutUpdateFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserIdleTimeoutUpdateFrame(5 * time.Second) },
		},
		{
			label: "UserWaitingTimeoutUpdateFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserWaitingTimeoutUpdateFrame(5 * time.Second) },
		},
		{
			label: "LLMContextRealtimeAttachFrame", cat: system,
			build: func() frames.Frame { return frames.NewLLMContextRealtimeAttachFrame(frames.NewLLMContext("")) },
		},
		{
			label: "LLMContextRealtimeMessageWrittenFrame", cat: system,
			build: func() frames.Frame {
				return frames.NewLLMContextRealtimeMessageWrittenFrame(
					&frames.Message{Role: frames.RoleUser, Text: "hi"}, []string{"item"})
			},
		},
		{
			label: "UserTurnIdleFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserTurnIdleFrame(1.5) },
		},
		{
			label: "UserWaitingFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserWaitingFrame(2.25) },
		},
		{
			label: "BackgroundWorkStartedFrame", cat: system,
			build: func() frames.Frame { return frames.NewBackgroundWorkStartedFrame("call_1") },
		},
		{
			label: "BackgroundWorkFinishedFrame", cat: system,
			build: func() frames.Frame { return frames.NewBackgroundWorkFinishedFrame("call_1") },
		},
		{
			label: "SpeechControlParamsFrame", cat: system,
			build: func() frames.Frame {
				return frames.NewSpeechControlParamsFrame(&vad.Params{StopSecs: 0.8}, &turn.SmartTurnParams{StopSecs: 0.8})
			},
		},
		{
			label: "ServiceMetadataFrame", cat: system,
			build: func() frames.Frame { return frames.NewServiceMetadataFrame("stt-1") },
		},
		{
			label: "LLMServiceMetadataFrame", cat: system,
			build: func() frames.Frame { return frames.NewLLMServiceMetadataFrame("llm-1") },
		},
		{
			label: "TTSMetadataFrame", cat: system,
			build: func() frames.Frame { return frames.NewTTSMetadataFrame("tts-1") },
		},
		{
			label: "ExpressionMetadataFrame", cat: system,
			build: func() frames.Frame { return frames.NewExpressionMetadataFrame("tagger-1") },
		},
		{
			label: "PerceptionMetadataFrame", cat: system,
			build: func() frames.Frame {
				return frames.NewPerceptionMetadataFrame("tone-1", expressive.PerceptionCapabilities{})
			},
		},
		{
			label: "PerceptionFrame", cat: system,
			build: func() frames.Frame {
				rate := 4.1
				return frames.NewPerceptionFrame([]expressive.PerceptionSignal{{Name: "speech_rate", Value: &rate}})
			},
		},
		{
			label: "InputAudioRawFrame", cat: system,
			wantString: "(pts: None, source: None, size: 4, frames: 2, sample_rate: 16000, channels: 1)",
			build:      func() frames.Frame { return frames.NewInputAudioRawFrame(make([]byte, 4), 16000, 1) },
		},
		{
			label: "InputDTMFFrame", cat: system, wantString: "(tone: 7)",
			build: func() frames.Frame { return frames.NewInputDTMFFrame(frames.KeypadSeven) },
		},
		{
			label: "InputTransportMessageFrame", cat: system, wantString: "(message: {'a': 1, 'b': [True, None, 'x']})",
			build: func() frames.Frame {
				return frames.NewInputTransportMessageFrame([]byte(`{"a": 1, "b": [true, null, "x"]}`))
			},
		},
		{
			label: "OutputTransportMessageUrgentFrame", cat: system, wantString: "(message: {'a': 1})",
			build: func() frames.Frame {
				return frames.NewOutputTransportMessageUrgentFrame(map[string]any{"a": 1})
			},
		},
		{
			label: "MetricsFrame", cat: system,
			build: func() frames.Frame {
				return frames.NewMetricsFrame(frames.TTSUsageMetricsData{
					Processor: "tts-1",
					Value:     42,
				})
			},
		},

		// Data frames: carried in order, dropped on interruption.
		{
			label: "TextFrame", cat: data, wantString: "(pts: None, text: [hello])",
			build: func() frames.Frame { return frames.NewTextFrame("hello") },
		},
		{
			label: "LLMTextFrame", cat: data, wantString: "(pts: None, text: [hello])",
			build: func() frames.Frame { return frames.NewLLMTextFrame("hello") },
		},
		{
			label: "VisionTextFrame", cat: data, wantString: "(pts: None, text: [a cat])",
			build: func() frames.Frame { return frames.NewVisionTextFrame("a cat") },
		},
		{
			label: "TTSTextFrame", cat: data, wantString: "(pts: None, text: [hello])",
			build: func() frames.Frame { return frames.NewTTSTextFrame("hello", frames.TextTypeSentence) },
		},
		{
			label: "TTSSpeakFrame", cat: data,
			build: func() frames.Frame { return frames.NewTTSSpeakFrame("hello") },
		},
		{
			label: "TranscriptionFrame", cat: data,
			wantString: "(user: user-1, speaker: None, text: [hello], language: None, timestamp: ts)",
			build:      func() frames.Frame { return frames.NewTranscriptionFrame("hello", "user-1", "ts") },
		},
		{
			label: "TranscriptionFinalizedFrame", cat: data, wantString: "(user: user-1, timestamp: ts)",
			build: func() frames.Frame { return frames.NewTranscriptionFinalizedFrame("user-1", "ts") },
		},
		{
			label: "TranslationFrame", cat: data,
			wantString: "(user: user-1, text: [bonjour], language: None, timestamp: ts)",
			build:      func() frames.Frame { return frames.NewTranslationFrame("bonjour", "user-1", "ts") },
		},
		{
			label: "InterimTranscriptionFrame", cat: data,
			wantString: "(user: user-1, speaker: None, text: [hello], language: None, timestamp: ts)",
			build:      func() frames.Frame { return frames.NewInterimTranscriptionFrame("hello", "user-1", "ts") },
		},
		{
			label: "OutputAudioRawFrame", cat: data,
			wantString: "(pts: None, destination: None, size: 4, frames: 2, sample_rate: 24000, channels: 1)",
			build:      func() frames.Frame { return frames.NewOutputAudioRawFrame(make([]byte, 4), 24000, 1) },
		},
		{
			label: "TTSAudioRawFrame", cat: data,
			wantString: "(pts: None, destination: None, size: 4, frames: 2, sample_rate: 24000, channels: 1)",
			build:      func() frames.Frame { return frames.NewTTSAudioRawFrame(make([]byte, 4), 24000, 1) },
		},
		{
			label: "LLMContextFrame", cat: uncategorized,
			build: func() frames.Frame { return frames.NewLLMContextFrame(frames.NewLLMContext("be brief")) },
		},
		{
			label: "LLMConfigureOutputFrame", cat: data,
			build: func() frames.Frame { return frames.NewLLMConfigureOutputFrame(true) },
		},
		{
			label: "LLMMarkerFrame", cat: data,
			build: func() frames.Frame { return frames.NewLLMMarkerFrame("check") },
		},
		{
			label: "LLMRunFrame", cat: data,
			build: func() frames.Frame { return frames.NewLLMRunFrame() },
		},
		{
			label: "OutputTransportMessageFrame", cat: data, wantString: "(message: {'a': 1})",
			build: func() frames.Frame { return frames.NewOutputTransportMessageFrame(map[string]any{"a": 1}) },
		},
		{
			label: "LLMSetToolsFrame", cat: data,
			build: func() frames.Frame {
				return frames.NewLLMSetToolsFrame(frames.ToolsSchema{Standard: []frames.Tool{{Name: "get_weather"}}})
			},
		},
		{
			label: "LLMSetToolChoiceFrame", cat: data,
			build: func() frames.Frame {
				return frames.NewLLMSetToolChoiceFrame(frames.ToolChoiceRequired)
			},
		},
		{
			label: "LLMMessagesUpdateFrame", cat: data,
			build: func() frames.Frame {
				return frames.NewLLMMessagesUpdateFrame([]frames.Message{{Role: frames.RoleUser, Text: "hi"}})
			},
		},
		{
			label: "LLMMessagesTransformFrame", cat: data,
			build: func() frames.Frame {
				return frames.NewLLMMessagesTransformFrame(func(m []frames.Message) []frames.Message { return m })
			},
		},
		{
			label: "LLMEnablePromptCachingFrame", cat: data,
			build: func() frames.Frame { return frames.NewLLMEnablePromptCachingFrame(true) },
		},
		{
			label: "LLMContextAssistantTurnFrame", cat: data,
			build: func() frames.Frame { return frames.NewLLMContextAssistantTurnFrame("said it", "ts") },
		},
		{
			label: "LLMContextUserTurnFrame", cat: data,
			build: func() frames.Frame { return frames.NewLLMContextUserTurnFrame("heard it", "ts") },
		},
		{
			label: "UserBackchannelFrame", cat: data, wantString: "(user: u, text: [mhm], timestamp: ts)",
			build: func() frames.Frame { return frames.NewUserBackchannelFrame("mhm", "u", "ts") },
		},
		{
			label: "BotBackchannelFrame", cat: data, uninterruptible: true,
			build: func() frames.Frame { return frames.NewBotBackchannelFrame("Mm-hmm.") },
		},
		{
			label: "LLMContextAssistantTimestampFrame", cat: data,
			build: func() frames.Frame { return frames.NewLLMContextAssistantTimestampFrame("ts") },
		},
		{
			label: "LLMThoughtTextFrame", cat: data, wantString: "(pts: None, thought text: thinking)",
			build: func() frames.Frame { return frames.NewLLMThoughtTextFrame("thinking") },
		},
		{
			label: "LLMThoughtStartFrame", cat: control, wantString: "(pts: None, append_to_context: False, llm: None)",
			build: func() frames.Frame { return built(frames.NewLLMThoughtStartFrame(false, "")) },
		},
		{
			label: "LLMThoughtEndFrame", cat: control, wantString: "(pts: None, signature: None)",
			build: func() frames.Frame { return frames.NewLLMThoughtEndFrame() },
		},

		// Control frames: in order like data frames, but carrying instructions.
		{
			label: "EndFrame", cat: control, uninterruptible: true, wantString: "(reason: None)",
			build: func() frames.Frame { return frames.NewEndFrame() },
		},
		{
			label: "FrameProcessorPauseFrame", cat: control,
			build: func() frames.Frame { return frames.NewFrameProcessorPauseFrame(namedProcessor("p")) },
		},
		{
			label: "FrameProcessorResumeFrame", cat: system,
			build: func() frames.Frame { return frames.NewFrameProcessorResumeFrame(namedProcessor("p")) },
		},
		{
			label: "StopFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewStopFrame() },
		},
		{
			label: "HeartbeatFrame", cat: control,
			build: func() frames.Frame { return frames.NewHeartbeatFrame(1500 * time.Millisecond) },
		},
		{
			label: "ManuallySwitchServiceFrame", cat: control,
			build: func() frames.Frame {
				return frames.NewManuallySwitchServiceFrame(namedProcessor("svc"))
			},
		},
		{
			label: "ServiceSwitcherRequestMetadataFrame", cat: control,
			build: func() frames.Frame {
				return frames.NewServiceSwitcherRequestMetadataFrame(namedProcessor("svc"))
			},
		},
		{
			label: "StopWorkerFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewStopWorkerFrame() },
		},
		{
			label: "EndWorkerFrame", cat: control, uninterruptible: true, wantString: "(reason: None)",
			build: func() frames.Frame { return frames.NewEndWorkerFrame() },
		},
		{
			label: "PipelineFlushFrame", cat: control, uninterruptible: true,
			wantString: "(flush_id: {id}, origin: None, returning: False)",
			build:      func() frames.Frame { return frames.NewPipelineFlushFrame() },
		},
		{
			label: "LLMFullResponseStartFrame", cat: control,
			build: func() frames.Frame { return frames.NewLLMFullResponseStartFrame() },
		},
		{
			label: "LLMFullResponseEndFrame", cat: control,
			build: func() frames.Frame { return frames.NewLLMFullResponseEndFrame() },
		},
		{
			label: "VisionFullResponseStartFrame", cat: control,
			build: func() frames.Frame { return frames.NewVisionFullResponseStartFrame() },
		},
		{
			label: "VisionFullResponseEndFrame", cat: control,
			build: func() frames.Frame { return frames.NewVisionFullResponseEndFrame() },
		},
		{
			label: "TTSStartedFrame", cat: control,
			build: func() frames.Frame { return frames.NewTTSStartedFrame() },
		},
		{
			label: "TTSStoppedFrame", cat: control,
			build: func() frames.Frame { return frames.NewTTSStoppedFrame() },
		},
		{
			label: "UserTurnInferenceCompletedFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserTurnInferenceCompletedFrame() },
		},
		{
			label: "UserTurnCompletionFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserTurnCompletionFrame("short", "◐", 7) },
		},
		{
			label: "UserTurnResponseCancelFrame", cat: system,
			build: func() frames.Frame { return frames.NewUserTurnResponseCancelFrame() },
		},
		{
			label: "OutputDTMFFrame", cat: data, wantString: "(buttons: 7)",
			build: func() frames.Frame { return built(frames.NewOutputDTMFFrame(frames.KeypadSeven)) },
		},
		{
			label: "OutputDTMFUrgentFrame", cat: system, wantString: "(buttons: 9)",
			build: func() frames.Frame { return built(frames.NewOutputDTMFUrgentFrame(frames.KeypadNine)) },
		},
		{
			label: "MixerUpdateSettingsFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame {
				return frames.NewMixerUpdateSettingsFrame(map[string]any{"volume": 0.5})
			},
		},
		{
			label: "MixerEnableFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewMixerEnableFrame(true) },
		},
		{
			label: "FilterUpdateSettingsFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame {
				return frames.NewFilterUpdateSettingsFrame(map[string]any{"strength": 0.5})
			},
		},
		{
			label: "FilterEnableFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewFilterEnableFrame(true) },
		},
		{
			label: "VolumeFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewVolumeFrame(0.5) },
		},
		{
			label: "VolumeGainFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewVolumeGainFrame(0.5) },
		},
		{
			label: "LLMUpdateSettingsFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewLLMUpdateSettingsFrame(nil) },
		},
		{
			label: "TTSUpdateSettingsFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewTTSUpdateSettingsFrame(nil) },
		},
		{
			label: "STTUpdateSettingsFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewSTTUpdateSettingsFrame(nil) },
		},
		{
			label: "LLMMessagesAppendFrame", cat: data,
			build: func() frames.Frame {
				return frames.NewLLMMessagesAppendFrame([]frames.Message{{Role: frames.RoleUser, Text: "hi"}})
			},
		},
		// The function-call frames span three classes rather than one: the two
		// that write to the conversation are uninterruptible so they always reach
		// it, and the two that announce a change of state are system frames so
		// they overtake the queued frames of the turn they change.
		{
			label: "FunctionCallsStartedFrame", cat: system,
			build: func() frames.Frame {
				return frames.NewFunctionCallsStartedFrame([]frames.FunctionCallFromLLM{
					{ToolCallID: "a", FunctionName: "get_weather"},
				})
			},
		},
		{
			label: "FunctionCallInProgressFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewFunctionCallInProgressFrame("a", "get_weather", nil, true, "g1") },
		},
		{
			label: "FunctionCallResultFrame", cat: data, uninterruptible: true,
			build: func() frames.Frame { return frames.NewFunctionCallResultFrame("a", "get_weather", nil, "sunny") },
		},
		{
			label: "FunctionCallCancelFrame", cat: system,
			build: func() frames.Frame { return frames.NewFunctionCallCancelFrame("a", "get_weather") },
		},
		{
			label: "LLMCancelFunctionCallsFrame", cat: system,
			build: func() frames.Frame { return frames.NewLLMCancelFunctionCallsFrame([]string{"a"}) },
		},
		{
			label: "ClientFunctionCallResultFrame", cat: system,
			build: func() frames.Frame { return frames.NewClientFunctionCallResultFrame("a", "sunny") },
		},
		{
			label: "AudioBufferStartRecordingFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewAudioBufferStartRecordingFrame() },
		},
		{
			label: "AudioBufferStopRecordingFrame", cat: control, uninterruptible: true,
			build: func() frames.Frame { return frames.NewAudioBufferStopRecordingFrame() },
		},
	}
}

// TestCatalogInvariants checks the properties every frame must have, whatever it
// carries.
func TestCatalogInvariants(t *testing.T) {
	for _, entry := range catalog() {
		t.Run(entry.label, func(t *testing.T) {
			f := entry.build()
			if f == nil {
				t.Fatal("the constructor refused to build the frame")
			}

			if f.ID() == 0 {
				t.Error("ID() = 0; every frame must get a nonzero id")
			}
			if got := f.Name(); !strings.HasPrefix(got, entry.label+"#") {
				t.Errorf("Name() = %q, want the %q label", got, entry.label)
			}
			// Every String renders the name first, so a log line always
			// identifies the frame before its payload.
			if got := f.String(); !strings.HasPrefix(got, f.Name()) {
				t.Errorf("String() = %q, want it to start with Name() %q", got, f.Name())
			}
			want := strings.ReplaceAll(entry.wantString, "{id}", strconv.FormatUint(f.ID(), 10))
			if got := strings.TrimPrefix(f.String(), f.Name()); got != want {
				t.Errorf("String() = %s%s, want %s%s", f.Name(), got, f.Name(), want)
			}
			assertCategory(t, f, entry.cat)

			if _, ok := f.(frames.Uninterruptible); ok != entry.uninterruptible {
				t.Errorf("Uninterruptible = %v, want %v", ok, entry.uninterruptible)
			}
		})
	}
}

// assertCategory checks a frame is in want and in no other category.
func assertCategory(t *testing.T, f frames.Frame, want category) {
	t.Helper()
	_, isSystem := f.(frames.SystemFrame)
	_, isData := f.(frames.DataFrame)
	_, isControl := f.(frames.ControlFrame)

	got := map[category]bool{system: isSystem, data: isData, control: isControl}
	wanted := map[category]bool{want: true}
	if want == systemData {
		wanted = map[category]bool{system: true, data: true}
	}
	for _, c := range []category{system, data, control} {
		if got[c] != wanted[c] {
			t.Errorf("%s category = %v, want %v (frame should be %s)", c, got[c], wanted[c], want)
		}
	}
}

// TestCatalogIDsAreUnique checks the process-wide id source hands out a distinct
// id per frame, which is what lets observers correlate frames across a pipeline.
func TestCatalogIDsAreUnique(t *testing.T) {
	seen := map[uint64]string{}
	for _, entry := range catalog() {
		f := entry.build()
		if prev, dup := seen[f.ID()]; dup {
			t.Errorf("%s reused id %d, already held by %s", entry.label, f.ID(), prev)
		}
		seen[f.ID()] = entry.label
	}
}

func TestConstructorFields(t *testing.T) {
	t.Run("function calls", func(t *testing.T) {
		calls := []frames.FunctionCallFromLLM{{ToolCallID: "a", FunctionName: "one"}, {ToolCallID: "b", FunctionName: "two"}}
		started := frames.NewFunctionCallsStartedFrame(calls)
		if len(started.FunctionCalls) != 2 {
			t.Errorf("started = %+v, want both calls", started)
		}

		args := json.RawMessage(`{"x":1}`)
		prog := frames.NewFunctionCallInProgressFrame("a", "one", args, true, "g1")
		if prog.ToolCallID != "a" || prog.FunctionName != "one" || string(prog.Arguments) != `{"x":1}` {
			t.Errorf("in-progress = %+v", prog)
		}
		if !prog.CancelOnInterruption || prog.GroupID != "g1" {
			t.Errorf("in-progress call options = %+v", prog)
		}

		res := frames.NewFunctionCallResultFrame("a", "one", args, "done")
		if res.ToolCallID != "a" || res.Result != "done" || string(res.Arguments) != `{"x":1}` {
			t.Errorf("result = %+v", res)
		}
		// Whether generation re-runs is left to the aggregator unless something
		// says otherwise, so neither the frame nor absent properties decide it.
		if res.RunLLM != nil || res.Properties != nil {
			t.Errorf("result should carry no decision by default: %+v", res)
		}
		if !res.Properties.Final() {
			t.Error("absent properties describe a final result")
		}
		notFinal := false
		if (&frames.FunctionCallResultProperties{IsFinal: &notFinal}).Final() {
			t.Error("IsFinal false describes an intermediate result")
		}

		cancel := frames.NewFunctionCallCancelFrame("a", "one")
		if cancel.ToolCallID != "a" || cancel.FunctionName != "one" {
			t.Errorf("cancel = %+v", cancel)
		}
	})

	t.Run("speech control params", func(t *testing.T) {
		vadParams := &vad.Params{StopSecs: 0.8}
		turnParams := &turn.SmartTurnParams{StopSecs: 0.8, PreSpeechMs: 200, MaxDurationSecs: 8}
		f := frames.NewSpeechControlParamsFrame(vadParams, turnParams)
		if f.VADParams == nil || f.VADParams.StopSecs != 0.8 {
			t.Errorf("VADParams = %+v", f.VADParams)
		}
		got, ok := f.TurnParams.(*turn.SmartTurnParams)
		if !ok || got.PreSpeechMs != 200 || got.MaxDurationSecs != 8 {
			t.Errorf("TurnParams = %+v", f.TurnParams)
		}
	})

	t.Run("mixer settings", func(t *testing.T) {
		f := frames.NewMixerUpdateSettingsFrame(map[string]any{"volume": 0.5})
		if f.Settings["volume"] != 0.5 {
			t.Errorf("Settings = %v", f.Settings)
		}
		if !frames.NewMixerEnableFrame(true).Enable {
			t.Error("Enable should carry the constructor argument")
		}
	})

	t.Run("transport messages", func(t *testing.T) {
		in := frames.NewInputTransportMessageFrame([]byte("payload"))
		if string(in.Message) != "payload" {
			t.Errorf("Message = %q", in.Message)
		}
		out := frames.NewOutputTransportMessageFrame("payload")
		if out.Message != "payload" {
			t.Errorf("Message = %v", out.Message)
		}
	})

	t.Run("messages append", func(t *testing.T) {
		msgs := []frames.Message{{Role: frames.RoleUser, Text: "hi"}}
		if got := frames.NewLLMMessagesAppendFrame(msgs); len(got.Messages) != 1 {
			t.Errorf("Messages = %v", got.Messages)
		}
	})

	t.Run("LLM marker", func(t *testing.T) {
		if got := frames.NewLLMMarkerFrame("check").Marker; got != "check" {
			t.Errorf("Marker = %q", got)
		}
	})
}

// TestServiceMetadataInterface checks both metadata frames satisfy the interface
// downstream processors assert on, rather than each carrying its own accessors.
func TestServiceMetadataInterface(t *testing.T) {
	// The strategies travel untyped, so the frame stays free of the package
	// that defines them. Any value stands in for them here.
	recommended := "external strategies"

	stt := frames.NewSTTMetadataFrame("deepgram", 250*time.Millisecond)
	stt.UserTurnStrategies = recommended

	llm := frames.NewLLMServiceMetadataFrame("openai-realtime")
	tts := frames.NewTTSMetadataFrame("cartesia")

	tests := []struct {
		name      string
		meta      frames.ServiceMetadata
		wantName  string
		wantTurns any
	}{
		{"STT", stt, "deepgram", recommended},
		{"LLM", llm, "openai-realtime", nil},
		{"TTS", tts, "cartesia", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.meta.Service(); got != tt.wantName {
				t.Errorf("Service() = %q, want %q", got, tt.wantName)
			}
			if got := tt.meta.RecommendedUserTurnStrategies(); got != tt.wantTurns {
				t.Errorf("RecommendedUserTurnStrategies() = %v, want %v", got, tt.wantTurns)
			}
		})
	}

	if got := stt.TTFSP99Latency; got != 250*time.Millisecond {
		t.Errorf("TTFSP99Latency = %v, want 250ms", got)
	}
}

// TestTTSTextFrameOriginal checks which text is recorded in the LLM context: the
// raw text when the TTS rewrote it, otherwise the spoken text.
func TestTTSTextFrameOriginal(t *testing.T) {
	f := frames.NewTTSTextFrame("one hundred", frames.TextTypeSentence)
	if got := f.Original(); got != "one hundred" {
		t.Errorf("Original() = %q, want the spoken text when RawText is unset", got)
	}
	if !f.AppendToContext {
		t.Error("AppendToContext should default to true")
	}

	f.RawText = "100"
	if got := f.Original(); got != "100" {
		t.Errorf("Original() = %q, want the raw text once set", got)
	}
	// It renders as the text frame it is, the raw text left out.
	if got, want := f.String(), f.Name()+"(pts: None, text: [one hundred])"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

func TestTTSSpeakFrameDefaults(t *testing.T) {
	f := frames.NewTTSSpeakFrame("welcome")
	if f.Text != "welcome" {
		t.Errorf("Text = %q", f.Text)
	}
	if !f.AppendToContext {
		t.Error("AppendToContext should default to true")
	}
}

// TestMetricsFrameString checks a metrics frame renders its name alone,
// however many measurements it carries.
func TestMetricsFrameString(t *testing.T) {
	base := frames.BaseMetricsData{Processor: "llm-1"}
	for _, f := range []*frames.MetricsFrame{
		frames.NewMetricsFrame(frames.TTFBMetricsData{BaseMetricsData: base, Value: time.Second}),
		frames.NewMetricsFrame(
			frames.TTFBMetricsData{BaseMetricsData: base, Value: time.Second},
			frames.ProcessingMetricsData{BaseMetricsData: base, Value: time.Second},
		),
	} {
		if got := f.String(); got != f.Name() {
			t.Errorf("String() = %q, want %q", got, f.Name())
		}
	}
}

// TestFramePTSRendering checks the presentation timestamp renders as
// H:MM:SS.ffffff once set, and as None while it is unset or zero.
func TestFramePTSRendering(t *testing.T) {
	f := frames.NewInputAudioRawFrame(nil, 16000, 1)
	if got := f.String(); !strings.Contains(got, "(pts: None,") {
		t.Errorf("String() = %q, want an unset pts to render as None", got)
	}
	f.SetPTS(0)
	if got := f.String(); !strings.Contains(got, "(pts: None,") {
		t.Errorf("String() = %q, want a zero pts to render as None", got)
	}
	f.SetPTS(3_725_000_042_000)
	if got := f.String(); !strings.Contains(got, "(pts: 1:02:05.000042,") {
		t.Errorf("String() = %q, want the pts as 1:02:05.000042", got)
	}
}

// TestDTMFFrameMarksEveryKeypadFrame checks input and output keypad frames
// share the DTMFFrame marker, and other frames do not.
func TestDTMFFrameMarksEveryKeypadFrame(t *testing.T) {
	out, _ := frames.NewOutputDTMFFrame(frames.KeypadOne)
	urgent, _ := frames.NewOutputDTMFUrgentFrame(frames.KeypadOne)
	for _, f := range []frames.Frame{frames.NewInputDTMFFrame(frames.KeypadOne), out, urgent} {
		if _, ok := f.(frames.DTMFFrame); !ok {
			t.Errorf("%s is not a DTMFFrame", f.Name())
		}
	}
	if _, ok := frames.Frame(frames.NewTextFrame("1")).(frames.DTMFFrame); ok {
		t.Error("a TextFrame is a DTMFFrame")
	}
}

// TestDTMFConstructorFields checks the keypad frames carry the keys they were
// built with. The output frames take a run of keys, since a caller entering an
// account number presses several and the order is the number.
func TestDTMFConstructorFields(t *testing.T) {
	if got := frames.NewInputDTMFFrame(frames.KeypadStar).Button; got != frames.KeypadStar {
		t.Errorf("Button = %q, want *", got)
	}
	one, err := frames.NewOutputDTMFFrame(frames.KeypadPound)
	if err != nil || len(one.Buttons) != 1 || one.Buttons[0] != frames.KeypadPound {
		t.Errorf("NewOutputDTMFFrame(#) = %v, %v, want #", one, err)
	}
	seq := []frames.KeypadEntry{frames.KeypadOne, frames.KeypadTwo, frames.KeypadPound}
	run, err := frames.NewOutputDTMFSequenceFrame(seq)
	if err != nil || frames.KeypadString(run.Keys()) != "12#" {
		t.Errorf("NewOutputDTMFSequenceFrame(12#) = %v, %v, want 12#", run, err)
	}
	urgent, err := frames.NewOutputDTMFUrgentFrame(frames.KeypadStar)
	if err != nil || frames.KeypadString(urgent.Keys()) != "*" {
		t.Errorf("NewOutputDTMFUrgentFrame(*) = %v, %v, want *", urgent, err)
	}
	urgentRun, err := frames.NewOutputDTMFUrgentSequenceFrame(seq)
	if err != nil || frames.KeypadString(urgentRun.Keys()) != "12#" {
		t.Errorf("NewOutputDTMFUrgentSequenceFrame(12#) = %v, %v, want 12#", urgentRun, err)
	}
}

// TestOutputDTMFFramesRequireAKey checks an output DTMF frame cannot be built
// without a key, since the transport would have nothing to send.
func TestOutputDTMFFramesRequireAKey(t *testing.T) {
	builds := map[string]func() error{
		"OutputDTMFFrame button": func() error { _, err := frames.NewOutputDTMFFrame(""); return err },
		"OutputDTMFFrame buttons": func() error {
			_, err := frames.NewOutputDTMFSequenceFrame(nil)
			return err
		},
		"OutputDTMFFrame string": func() error { _, err := frames.NewOutputDTMFFrameFromString(""); return err },
		"OutputDTMFUrgentFrame button": func() error {
			_, err := frames.NewOutputDTMFUrgentFrame("")
			return err
		},
		"OutputDTMFUrgentFrame buttons": func() error {
			_, err := frames.NewOutputDTMFUrgentSequenceFrame([]frames.KeypadEntry{})
			return err
		},
		"OutputDTMFUrgentFrame string": func() error {
			_, err := frames.NewOutputDTMFUrgentFrameFromString("")
			return err
		},
	}
	for name, build := range builds {
		err := build()
		if !errors.Is(err, frames.ErrNoDTMFButtons) {
			t.Errorf("%s: err = %v, want ErrNoDTMFButtons", name, err)
			continue
		}
		typeName, _, _ := strings.Cut(name, " ")
		if want := typeName + " requires buttons or button to be set"; err.Error() != want {
			t.Errorf("%s: err = %q, want %q", name, err, want)
		}
	}
}

// TestOutputDTMFFramesFromString checks a dial string builds the keys it names,
// in order, and a character that is not a key is refused.
func TestOutputDTMFFramesFromString(t *testing.T) {
	want := []frames.KeypadEntry{frames.KeypadOne, frames.KeypadTwo, frames.KeypadPound}
	f, err := frames.NewOutputDTMFFrameFromString("12#")
	if err != nil || !slices.Equal(f.Buttons, want) || frames.KeypadString(f.Buttons) != "12#" {
		t.Errorf("NewOutputDTMFFrameFromString(12#) = %v, %v, want 12#", f, err)
	}
	u, err := frames.NewOutputDTMFUrgentFrameFromString("*0")
	if err != nil || frames.KeypadString(u.Buttons) != "*0" {
		t.Errorf("NewOutputDTMFUrgentFrameFromString(*0) = %v, %v, want *0", u, err)
	}

	if _, err := frames.NewOutputDTMFFrameFromString("12A"); !errors.Is(err, frames.ErrInvalidKeypadEntry) {
		t.Errorf("NewOutputDTMFFrameFromString(12A) err = %v, want ErrInvalidKeypadEntry", err)
	}
	if _, err := frames.NewOutputDTMFUrgentFrameFromString("x"); !errors.Is(err, frames.ErrInvalidKeypadEntry) {
		t.Errorf("NewOutputDTMFUrgentFrameFromString(x) err = %v, want ErrInvalidKeypadEntry", err)
	}
}

// TestLLMThoughtStartFrameAppendedNeedsAnLLM checks a thought written to the
// context must name the provider it is written for.
func TestLLMThoughtStartFrameAppendedNeedsAnLLM(t *testing.T) {
	if _, err := frames.NewLLMThoughtStartFrame(true, ""); !errors.Is(err, frames.ErrThoughtLLMUnset) {
		t.Errorf("append without llm: err = %v, want ErrThoughtLLMUnset", err)
	}
	f, err := frames.NewLLMThoughtStartFrame(true, "anthropic")
	if err != nil || !f.AppendToContext || f.LLM != "anthropic" {
		t.Errorf("append with llm = %v, %v, want it built", f, err)
	}
	if _, err := frames.NewLLMThoughtStartFrame(false, ""); err != nil {
		t.Errorf("no append: err = %v, want none", err)
	}
}

// built returns the frame a validating constructor made, or no frame when it
// refused, which the catalog reports.
func built[F frames.Frame](f F, err error) frames.Frame {
	if err != nil {
		return nil
	}
	return f
}
