package llm_test

import (
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	ttstext "github.com/gojargo/jargo/text"
)

// A TTS service that voices several speakers teaches the LLM their tags, after
// the prompt, with or without expressive conversation.
func TestTheLLMIsTaughtTheSpeakerTagsAfterThePrompt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := appLLM("llm")
		md := frames.NewTTSMetadataFrame("tts")
		md.Speakers = []string{"Ana", "Bo"}

		sendUp(t, svc, pipeline.Params{}, md)

		checkInstruction(t, svc, "APP\n\n"+ttstext.SpeakerInstructions([]string{"Ana", "Bo"}))
	})
}
