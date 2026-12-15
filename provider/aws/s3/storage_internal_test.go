package s3

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
)

var errNetworkDown = errors.New("network down")

// fakeClient keeps objects and multipart uploads in memory, checking that a
// completed upload lists its parts in order with the ETags they were given.
type fakeClient struct {
	t         *testing.T
	objects   map[string][]byte
	uploads   map[string]map[int32][]byte
	calls     []string
	failAbort bool
}

func newFakeClient(t *testing.T, failAbort bool) *fakeClient {
	t.Helper()
	return &fakeClient{
		t: t, objects: map[string][]byte{}, uploads: map[string]map[int32][]byte{}, failAbort: failAbort,
	}
}

func readBody(t *testing.T, r io.Reader) []byte {
	t.Helper()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (c *fakeClient) PutObject(_ context.Context, in *awss3.PutObjectInput,
	_ ...func(*awss3.Options),
) (*awss3.PutObjectOutput, error) {
	c.calls = append(c.calls, "put_object")
	c.objects[*in.Key] = readBody(c.t, in.Body)
	return &awss3.PutObjectOutput{}, nil
}

func (c *fakeClient) CreateMultipartUpload(_ context.Context, _ *awss3.CreateMultipartUploadInput,
	_ ...func(*awss3.Options),
) (*awss3.CreateMultipartUploadOutput, error) {
	c.calls = append(c.calls, "create_multipart_upload")
	id := fmt.Sprintf("upload-%d", len(c.uploads))
	c.uploads[id] = map[int32][]byte{}
	return &awss3.CreateMultipartUploadOutput{UploadId: aws.String(id)}, nil
}

func (c *fakeClient) UploadPart(_ context.Context, in *awss3.UploadPartInput,
	_ ...func(*awss3.Options),
) (*awss3.UploadPartOutput, error) {
	n := *in.PartNumber
	c.calls = append(c.calls, fmt.Sprintf("upload_part:%d", n))
	c.uploads[*in.UploadId][n] = readBody(c.t, in.Body)
	return &awss3.UploadPartOutput{ETag: aws.String(fmt.Sprintf("etag-%d", n))}, nil
}

func (c *fakeClient) CompleteMultipartUpload(_ context.Context, in *awss3.CompleteMultipartUploadInput,
	_ ...func(*awss3.Options),
) (*awss3.CompleteMultipartUploadOutput, error) {
	c.calls = append(c.calls, "complete_multipart_upload")
	parts := in.MultipartUpload.Parts
	numbers := make([]int32, len(parts))
	for i, p := range parts {
		numbers[i] = *p.PartNumber
		if *p.ETag != fmt.Sprintf("etag-%d", *p.PartNumber) {
			c.t.Errorf("part %d has ETag %q", *p.PartNumber, *p.ETag)
		}
	}
	if !slices.IsSorted(numbers) {
		c.t.Errorf("parts %v are not listed in order", numbers)
	}
	stored := c.uploads[*in.UploadId]
	delete(c.uploads, *in.UploadId)
	var object []byte
	for _, n := range numbers {
		object = append(object, stored[n]...)
	}
	c.objects[*in.Key] = object
	return &awss3.CompleteMultipartUploadOutput{}, nil
}

func (c *fakeClient) AbortMultipartUpload(_ context.Context, in *awss3.AbortMultipartUploadInput,
	_ ...func(*awss3.Options),
) (*awss3.AbortMultipartUploadOutput, error) {
	c.calls = append(c.calls, "abort_multipart_upload")
	if c.failAbort {
		return nil, errNetworkDown
	}
	delete(c.uploads, *in.UploadId)
	return &awss3.AbortMultipartUploadOutput{}, nil
}

func newTestStorage(t *testing.T, c *fakeClient, partSize int, key string) *uploader {
	t.Helper()
	s, err := New(Config{Bucket: "recordings", AccessKeyID: "id", Key: key})
	if err != nil {
		t.Fatal(err)
	}
	s.up.newClient = func(context.Context) (client, error) { return c, nil }
	if partSize > 0 {
		s.up.partSize = partSize
	}
	return s.up
}

// readWAV reads the rate, channel count and audio of a 16-bit PCM WAV file.
func readWAV(t *testing.T, data []byte) (rate, channels int, audio []byte) {
	t.Helper()
	if len(data) < 44 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WAVE" ||
		string(data[12:16]) != "fmt " || string(data[36:40]) != "data" {
		t.Fatalf("not a WAV file: % x", data[:min(len(data), 44)])
	}
	le := binary.LittleEndian
	if got := le.Uint32(data[4:8]); int(got) != len(data)-8 {
		t.Fatalf("RIFF size = %d, want %d", got, len(data)-8)
	}
	size := int(le.Uint32(data[40:44]))
	if size != len(data)-44 {
		t.Fatalf("data size = %d, want %d", size, len(data)-44)
	}
	return int(le.Uint32(data[24:28])), int(le.Uint16(data[22:24])), data[44:]
}

func keyOf(t *testing.T, location string) string {
	t.Helper()
	const prefix = "s3://recordings/"
	if !strings.HasPrefix(location, prefix) {
		t.Fatalf("location %q is not in the bucket", location)
	}
	return strings.TrimPrefix(location, prefix)
}

func testAudio(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i % 251)
	}
	return b
}

func checkWAV(t *testing.T, data, audio []byte) {
	t.Helper()
	rate, channels, got := readWAV(t, data)
	if rate != 16000 || channels != 2 || !bytes.Equal(got, audio) {
		t.Fatalf("stored %d Hz, %d channels, %d bytes; want 16000 Hz, 2 channels and the %d bytes written",
			rate, channels, len(got), len(audio))
	}
}

func TestShortRecordingIsOnePut(t *testing.T) {
	ctx := t.Context()
	c := newFakeClient(t, false)
	s := newTestStorage(t, c, 0, "")
	audio := testAudio(4000)

	_ = s.Start(ctx, 16000, 2)
	if err := s.Write(ctx, audio[:1000]); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, audio[1000:]); err != nil {
		t.Fatal(err)
	}
	location, err := s.Finish(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if fmt.Sprint(c.calls) != "[put_object]" {
		t.Fatalf("calls = %v, want one put_object", c.calls)
	}
	checkWAV(t, c.objects[keyOf(t, location)], audio)
}

func TestLongRecordingUploadsPartsAsItGoes(t *testing.T) {
	ctx := t.Context()
	c := newFakeClient(t, false)
	const partSize = 1000
	s := newTestStorage(t, c, partSize, "")
	audio := testAudio(4500)

	_ = s.Start(ctx, 16000, 2)
	for offset := 0; offset < len(audio); offset += 300 {
		if err := s.Write(ctx, audio[offset:min(offset+300, len(audio))]); err != nil {
			t.Fatal(err)
		}
	}

	// Part 1 is held back for the header; full parts after it are already up.
	if !slices.Contains(c.calls, "upload_part:2") || slices.Contains(c.calls, "upload_part:1") {
		t.Fatalf("calls = %v, want part 2 up and part 1 held back", c.calls)
	}
	for _, upload := range c.uploads {
		for n, body := range upload {
			if len(body) != partSize {
				t.Fatalf("part %d is %d bytes, want %d", n, len(body), partSize)
			}
		}
	}

	location, err := s.Finish(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if last := c.calls[len(c.calls)-2:]; fmt.Sprint(last) != "[upload_part:1 complete_multipart_upload]" {
		t.Fatalf("last calls = %v, want part 1 then the completion", last)
	}
	checkWAV(t, c.objects[keyOf(t, location)], audio)
}

func TestAbortRemovesUploadedParts(t *testing.T) {
	ctx := t.Context()
	c := newFakeClient(t, false)
	s := newTestStorage(t, c, 1000, "")

	_ = s.Start(ctx, 16000, 2)
	if err := s.Write(ctx, testAudio(3000)); err != nil {
		t.Fatal(err)
	}
	s.Abort(ctx)

	if last := c.calls[len(c.calls)-1]; last != "abort_multipart_upload" {
		t.Fatalf("last call = %q, want abort_multipart_upload", last)
	}
	if len(c.uploads) != 0 || len(c.objects) != 0 {
		t.Fatalf("left %d uploads and %d objects, want none", len(c.uploads), len(c.objects))
	}
}

func TestAbortDoesNotFail(t *testing.T) {
	ctx := t.Context()
	c := newFakeClient(t, true)
	s := newTestStorage(t, c, 1000, "")

	_ = s.Start(ctx, 16000, 2)
	if err := s.Write(ctx, testAudio(3000)); err != nil {
		t.Fatal(err)
	}
	s.Abort(ctx)

	if last := c.calls[len(c.calls)-1]; last != "abort_multipart_upload" {
		t.Fatalf("last call = %q, want abort_multipart_upload", last)
	}
}

func TestEachRecordingGetsItsOwnKey(t *testing.T) {
	ctx := t.Context()
	c := newFakeClient(t, false)
	s := newTestStorage(t, c, 0, "calls/session-1/{recording_id}.wav")

	var keys []string
	for range 2 {
		_ = s.Start(ctx, 16000, 2)
		if err := s.Write(ctx, testAudio(100)); err != nil {
			t.Fatal(err)
		}
		location, err := s.Finish(ctx)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, keyOf(t, location))
	}

	if keys[0] == keys[1] {
		t.Fatalf("both recordings were stored under %q", keys[0])
	}
	for _, key := range keys {
		if !strings.HasPrefix(key, "calls/session-1/") {
			t.Errorf("key %q does not follow the template", key)
		}
		if _, ok := c.objects[key]; !ok {
			t.Errorf("nothing stored under %q", key)
		}
	}
}

func TestStartAfterAbortIsAllowed(t *testing.T) {
	ctx := t.Context()
	c := newFakeClient(t, false)
	s := newTestStorage(t, c, 1000, "")

	_ = s.Start(ctx, 16000, 2)
	if err := s.Write(ctx, testAudio(3000)); err != nil {
		t.Fatal(err)
	}
	s.Abort(ctx)
	_ = s.Start(ctx, 16000, 2)
	if err := s.Write(ctx, testAudio(100)); err != nil {
		t.Fatal(err)
	}
	location, err := s.Finish(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := c.objects[keyOf(t, location)]; !ok {
		t.Fatalf("nothing stored at %s", location)
	}
}

// The key template fills its two fields and keeps a doubled brace as a literal
// one; a field it does not know, or a lone brace, fails the template.
func TestKeyTemplateFillsItsFieldsAndRejectsOthers(t *testing.T) {
	fields := map[string]string{"recording_id": "abc", "start_time": "20261216T000000Z"}
	for _, tc := range []struct {
		template, want string
		fails          bool
	}{
		{template: "recordings/{start_time}-{recording_id}.wav", want: "recordings/20261216T000000Z-abc.wav"},
		{template: "a/{{literal}}/{recording_id}", want: "a/{literal}/abc"},
		{template: "plain.wav", want: "plain.wav"},
		{template: "{call_id}.wav", fails: true},
		{template: "{recording_id", fails: true},
		{template: "recording}.wav", fails: true},
	} {
		got, err := formatKey(tc.template, fields)
		if tc.fails {
			if err == nil {
				t.Errorf("formatKey(%q) = %q, want an error", tc.template, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("formatKey(%q) = %q, %v; want %q", tc.template, got, err, tc.want)
		}
	}
}

// A recording whose key template names an unknown field fails when it starts.
func TestStartFailsOnAnUnknownKeyField(t *testing.T) {
	u := &uploader{cfg: Config{Key: "{call_id}.wav"}}
	if err := u.Start(context.Background(), 16000, 1); err == nil {
		t.Error("Start succeeded with an unknown key field")
	}
}
