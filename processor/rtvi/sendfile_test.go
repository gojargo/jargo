package rtvi_test

import (
	"encoding/base64"
	"encoding/json"
	"testing"
	"testing/synctest"

	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/processor/rtvi"
)

// sendFile is a send-file message for the source given, which the bot is not
// to answer right away unless options say otherwise.
func sendFile(t *testing.T, source map[string]any, format, name string, options map[string]any) string {
	t.Helper()
	file := map[string]any{"format": format, "source": source}
	if name != "" {
		file["name"] = name
	}
	if options == nil {
		options = map[string]any{"run_immediately": false, "audio_response": true}
	}
	data, err := json.Marshal(map[string]any{"content": "", "file": file, "options": options})
	if err != nil {
		t.Fatal(err)
	}
	return clientMessage(rtvi.TypeSendFile, string(data))
}

// onlyFile is the one file frame the client's message produced.
func onlyFile[F frames.Frame](t *testing.T, h handled) F {
	t.Helper()
	if h.errorResponses() != 0 {
		t.Fatalf("error responses = %d, want none", h.errorResponses())
	}
	if len(h.files) != 1 {
		t.Fatalf("pushed %v, want one frame", h.files)
	}
	f, ok := h.files[0].(F)
	if !ok {
		t.Fatalf("pushed %T, want %T", h.files[0], f)
	}
	return f
}

func TestSendFileBytesPDFPushesAUserFileFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b64 := base64.StdEncoding.EncodeToString([]byte("%PDF-1.4 fake content"))
		h := clientSends(t, sendFile(t, map[string]any{"bytes": b64}, "application/pdf", "report.pdf", nil))

		f := onlyFile[*frames.UserFileRawFrame](t, h)
		if f.File != "data:application/pdf;base64,"+b64 || f.Format != "application/pdf" || f.Type != frames.FileSourceBytes {
			t.Errorf("file = %+v, want the bytes as a data URL", f.FileRawData)
		}
		if f.Filename != "report.pdf" {
			t.Errorf("filename = %q, want report.pdf", f.Filename)
		}
	})
}

func TestSendFileBytesImagePushesAUserImageFrameWithBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := []byte("\x89PNG\r\n\x1a\n fake png")
		file := map[string]any{"bytes": base64.StdEncoding.EncodeToString(raw)}
		h := clientSends(t, sendFile(t, file, "image/png", "", nil))

		if f := onlyFile[*frames.UserImageRawFrame](t, h); string(f.Image) != string(raw) {
			t.Errorf("image = %q, want the decoded bytes", f.Image)
		}
	})
}

func TestSendFileBytesDataURLIsNotWrappedTwice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dataURL := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString([]byte("%PDF-1.4 fake content"))
		h := clientSends(t, sendFile(t, map[string]any{"bytes": dataURL}, "application/pdf", "", nil))

		if f := onlyFile[*frames.UserFileRawFrame](t, h); f.File != dataURL {
			t.Errorf("file = %q, want the data URL as sent", f.File)
		}
	})
}

func TestSendFileBytesImageDataURLDecodesToRawBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := []byte("\x89PNG\r\n\x1a\n fake png")
		dataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(raw)
		h := clientSends(t, sendFile(t, map[string]any{"bytes": dataURL}, "image/png", "", nil))

		if f := onlyFile[*frames.UserImageRawFrame](t, h); string(f.Image) != string(raw) {
			t.Errorf("image = %q, want the decoded bytes", f.Image)
		}
	})
}

func TestSendFileURLPushesAUserFileFrameWithTheURL(t *testing.T) {
	for _, tc := range []struct{ url, format string }{
		{"https://example.com/doc.pdf", "application/pdf"},
		// An image by URL stays a file: it is resolved when the conversation is sent.
		{"https://example.com/photo.png", "image/png"},
		{"s3://my-bucket/doc.pdf", "application/pdf"},
		{"gs://my-bucket/doc.pdf", "application/pdf"},
	} {
		t.Run(tc.url, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := clientSends(t, sendFile(t, map[string]any{"type": "url", "url": tc.url}, tc.format, "", nil))
				f := onlyFile[*frames.UserFileRawFrame](t, h)
				if f.Type != frames.FileSourceURL || f.File != tc.url {
					t.Errorf("file = %+v, want the URL unresolved", f.FileRawData)
				}
			})
		})
	}
}

func TestSendFileRunImmediatelyInterruptsTheBot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := clientSends(t, sendFile(t, map[string]any{"url": "https://example.com/doc.pdf"}, "application/pdf", "",
			map[string]any{"run_immediately": true}))

		if !h.interrupted {
			t.Error("the bot was not interrupted")
		}
		if f := onlyFile[*frames.UserFileRawFrame](t, h); f.RunLLM == nil || !*f.RunLLM {
			t.Errorf("RunLLM = %v, want true", f.RunLLM)
		}
	})
}

func TestSendFileNotRunImmediatelyLeavesTheBotAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := clientSends(t, sendFile(t, map[string]any{"url": "https://example.com/doc.pdf"}, "application/pdf", "", nil))

		if h.interrupted {
			t.Error("the bot was interrupted")
		}
		if f := onlyFile[*frames.UserFileRawFrame](t, h); f.RunLLM == nil || *f.RunLLM {
			t.Errorf("RunLLM = %v, want false", f.RunLLM)
		}
	})
}

func TestSendFileBytesImageWithLineBreaksDecodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := []byte("\x89PNG\r\n\x1a\n fake png, long enough to wrap")
		b64 := base64.StdEncoding.EncodeToString(raw)
		wrapped := b64[:16] + "\n" + b64[16:32] + " " + b64[32:]
		h := clientSends(t, sendFile(t, map[string]any{"bytes": wrapped}, "image/png", "", nil))

		if f := onlyFile[*frames.UserImageRawFrame](t, h); string(f.Image) != string(raw) {
			t.Errorf("image = %q, want the decoded bytes", f.Image)
		}
	})
}

func TestSendFileImageDataURLWithoutBase64IsAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := clientSends(t, sendFile(t, map[string]any{"bytes": "data:image/png,abcd"}, "image/png", "", nil))

		if len(h.files) != 0 {
			t.Errorf("pushed %v, want nothing", h.files)
		}
		if h.errorResponses() != 1 {
			t.Errorf("error responses = %d, want 1", h.errorResponses())
		}
	})
}

func TestSendFileWithAnUnknownSourceTypeIsInvalid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b64 := base64.StdEncoding.EncodeToString([]byte("%PDF-1.4 fake content"))
		h := clientSends(t, sendFile(t, map[string]any{"type": "blob", "bytes": b64}, "application/pdf", "", nil))

		if len(h.files) != 0 {
			t.Errorf("pushed %v, want nothing", h.files)
		}
		if h.errorResponses() != 1 {
			t.Errorf("error responses = %d, want 1", h.errorResponses())
		}
	})
}
