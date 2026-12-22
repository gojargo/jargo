// Package ttsstream holds the loops the HTTP text-to-speech providers share:
// reading a raw PCM response body in chunks and turning the chunks into audio
// frames.
//
// The loops wait only through the client they are given. A provider called on
// the session's loop hands them a client from awaitio.Client, so the request
// and each read of its body let go of the loop, and each chunk is handled on
// it.
package ttsstream

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"

	"github.com/gojargo/jargo/errclass"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/service/tts"
)

// errStatus is returned when a provider responds with a non-200 status.
//
//nolint:gochecknoglobals // sentinel error
var errStatus = errors.New("ttsstream: unexpected status")

// readChunk is the size of each audio read from an HTTP stream.
const readChunk = 4096

// PCMYielder adapts a frame yield to a callback taking raw 16-bit mono PCM, for
// a provider whose output is audio and nothing else.
func PCMYielder(yield func(f frames.Frame) error, rate int) func(pcm []byte) error {
	return func(pcm []byte) error {
		if len(pcm) == 0 {
			return nil
		}
		return yield(frames.NewTTSAudioRawFrame(pcm, rate, 1))
	}
}

// Response issues req and streams the raw-PCM response body to emit in
// chunks. It is the shared body-reading loop for HTTP TTS providers. Pair it
// with PCMYielder to turn the chunks into frames.
func Response(client *http.Client, req *http.Request, emit func(pcm []byte) error) error {
	return streamResponse(client, req, nil, emit)
}

// Speech is Response for a request synthesizing text: once the
// provider accepts the request, text is reported as usage (see
// tts.StartUsageMetrics), through the context req was built with.
func Speech(client *http.Client, req *http.Request, text string, emit func(pcm []byte) error) error {
	return streamResponse(client, req, &text, emit)
}

func streamResponse(client *http.Client, req *http.Request, text *string, emit func(pcm []byte) error) error {
	for chunk, err := range speechChunks(client, req, text, readChunk) {
		if err != nil {
			return err
		}
		if err := emit(chunk); err != nil {
			return err
		}
	}
	return nil
}

// SpeechChunks is Speech as the response body's chunks of up to size bytes,
// for tts.StreamAudioFrames: the request is issued as they are first read, and
// a refused request is the one error read.
func SpeechChunks(client *http.Client, req *http.Request, text string, size int) iter.Seq2[[]byte, error] {
	return speechChunks(client, req, &text, size)
}

func speechChunks(client *http.Client, req *http.Request, text *string, size int) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		resp, err := client.Do(req) //nolint:gosec // request target is the service's configured endpoint
		if err != nil {
			yield(nil, err)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			yield(nil, errclass.NewHTTPStatusError(resp.StatusCode, fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, msg)))
			return
		}
		if text != nil {
			tts.StartUsageMetrics(req.Context(), *text)
		}
		for chunk, err := range Chunks(resp.Body, size) {
			if !yield(chunk, err) || err != nil {
				return
			}
		}
	}
}

// Chunks reads r in chunks of up to size bytes until it ends, for
// tts.StreamAudioFrames.
func Chunks(r io.Reader, size int) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		buf := make([]byte, size)
		for {
			n, err := r.Read(buf)
			if n > 0 && !yield(bytes.Clone(buf[:n]), nil) {
				return
			}
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				yield(nil, err)
				return
			}
		}
	}
}

// Failed yields what ends the speech of text that could not be sent: msg as the
// error, carrying err, then the stop frame of its context. Both take their place
// in the context, behind the speech already queued on it. Call it before
// dropping the connection, which ends the context.
func Failed(yield func(f frames.Frame) error, contextID, msg string, err error) {
	if yield == nil {
		return
	}
	ef := frames.NewErrorFrame(msg)
	ef.Err = err
	_ = yield(ef)
	stopped := frames.NewTTSStoppedFrame()
	stopped.ContextID = contextID
	_ = yield(stopped)
}
