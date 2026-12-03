package frames_test

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"testing"

	"github.com/gojargo/jargo/frames"
)

func TestCreateAudioMessageJoinsTheFramesIntoOneWAV(t *testing.T) {
	m, err := frames.CreateAudioMessage("", []frames.AudioFrame{
		frames.NewInputAudioRawFrame([]byte{1, 0, 2, 0}, 16000, 1),
		frames.NewUserAudioRawFrame("u", []byte{3, 0}, 16000, 1),
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if m.Role != frames.RoleUser || len(m.Content) != 2 {
		t.Fatalf("message = %+v, want a user message with two parts", m)
	}
	if p := m.Content[0]; p.Type != frames.ContentPartText || p.Text != "Audio follows" {
		t.Errorf("first part = %+v, want the default text", p)
	}
	p := m.Content[1]
	if p.Type != frames.ContentPartInputAudio || p.InputAudio.Format != "wav" {
		t.Fatalf("second part = %+v, want WAV input audio", p)
	}
	wav, err := base64.StdEncoding.DecodeString(p.InputAudio.Data)
	if err != nil {
		t.Fatal(err)
	}
	if string(wav[:4]) != "RIFF" || binary.LittleEndian.Uint32(wav[24:]) != 16000 ||
		!bytes.Equal(wav[44:], []byte{1, 0, 2, 0, 3, 0}) {
		t.Errorf("wav = %v, want a 16 kHz WAV of both frames' samples", wav)
	}
}

func TestAddAudioFramesMessageKeepsTheText(t *testing.T) {
	c := frames.NewLLMContext("")
	audio := []frames.AudioFrame{frames.NewInputAudioRawFrame([]byte{0, 0}, 8000, 1)}
	if err := c.AddAudioFramesMessage(audio, "Transcribe this"); err != nil {
		t.Fatal(err)
	}
	if c.AddAudioFramesMessage(nil, "") == nil {
		t.Error("an audio message of no frames was accepted")
	}
	msgs := c.Messages()
	if len(msgs) != 1 || msgs[0].Role != frames.RoleUser || msgs[0].Content[0].Text != "Transcribe this" {
		t.Errorf("messages = %+v, want one user audio message with its text", msgs)
	}
}
