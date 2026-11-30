package fal

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gojargo/jargo/audio"
	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/internal/awaitio"
	"github.com/gojargo/jargo/service/stt"
)

// STTService is the Fal speech-to-text service NewSTT builds.
type STTService struct {
	*stt.SegmentService
}

// NewSTT builds a Fal Wizper transcription service. It is segmented: a turn
// detector upstream delimits each utterance, transcribed in one request.
func NewSTT(cfg Config) *STTService {
	s := &STTService{}
	s.SegmentService = buildSTT(cfg, stt.WithSelf(s))
	return s
}

// buildSTT builds the service NewSTT returns, registering the
// service opts names as the processor the pipeline runs.
func buildSTT(cfg Config, opts ...stt.Option) *stt.SegmentService {
	if cfg.Endpoint == "" {
		cfg.Endpoint = defaultEndpoint
	}
	return stt.NewSegment("FalSTT", &transcriber{cfg: cfg, http: awaitio.Client(nil)}, cfg.SampleRate, opts...)
}

type transcriber struct {
	cfg  Config
	http *http.Client
}

// AwaitsIO reports that every request the transcriber makes goes through an
// awaiting client, so the service calls it on the session's loop,
// implementing stt.IOAwaiter.
func (t *transcriber) AwaitsIO() bool { return true }

// Metadata reports the transcript latency the turn strategies size their
// wait by.
func (t *transcriber) Metadata() stt.Metadata {
	return stt.Metadata{TTFSP99: stt.TTFSP99Or(t.cfg.TTFSP99, stt.FalTTFSP99)}
}

// Transcribe uploads the segment as a WAV data URI and returns the transcript.
func (t *transcriber) Transcribe(ctx context.Context, pcm []byte, sampleRate int) (string, error) {
	res, err := t.TranscribeResult(ctx, pcm, sampleRate)
	return res.Text, err
}

// TranscribeResult uploads the segment as a WAV data URI and returns the
// transcript with the response it came in, implementing stt.ResultTranscriber.
func (t *transcriber) TranscribeResult(ctx context.Context, pcm []byte, sampleRate int) (stt.SegmentResult, error) {
	wav := audio.PCMToWAV(pcm, sampleRate, 1)
	payload := map[string]any{
		"audio_url": "data:audio/x-wav;base64," + base64.StdEncoding.EncodeToString(wav),
	}
	if lang := t.cfg.Language.BaseCode(); lang != "" {
		payload["language"] = lang
	}
	if t.cfg.Task != "" {
		payload["task"] = t.cfg.Task
	}
	if t.cfg.Version != "" {
		payload["version"] = t.cfg.Version
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return stt.SegmentResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return stt.SegmentResult{}, err
	}
	req.Header.Set("Authorization", "Key "+t.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.http.Do(req)
	if err != nil {
		return stt.SegmentResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return stt.SegmentResult{}, errclass.NewHTTPStatusError(
			resp.StatusCode, fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg))
	}
	var raw map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return stt.SegmentResult{}, err
	}
	text, _ := raw["text"].(string)
	return stt.SegmentResult{Text: strings.TrimSpace(text), Raw: raw}, nil
}
