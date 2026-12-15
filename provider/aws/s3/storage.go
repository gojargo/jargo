package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/gojargo/jargo/audio/recording"
	"github.com/gojargo/jargo/tasks"
	"github.com/google/uuid"
)

// contentType is the type every recording is stored with.
const contentType = "audio/wav"

// client is the part of the S3 client the storage uses.
type client interface {
	PutObject(ctx context.Context, in *awss3.PutObjectInput,
		optFns ...func(*awss3.Options)) (*awss3.PutObjectOutput, error)
	CreateMultipartUpload(ctx context.Context, in *awss3.CreateMultipartUploadInput,
		optFns ...func(*awss3.Options)) (*awss3.CreateMultipartUploadOutput, error)
	UploadPart(ctx context.Context, in *awss3.UploadPartInput,
		optFns ...func(*awss3.Options)) (*awss3.UploadPartOutput, error)
	CompleteMultipartUpload(ctx context.Context, in *awss3.CompleteMultipartUploadInput,
		optFns ...func(*awss3.Options)) (*awss3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(ctx context.Context, in *awss3.AbortMultipartUploadInput,
		optFns ...func(*awss3.Options)) (*awss3.AbortMultipartUploadOutput, error)
}

// Storage stores each recording as a WAV file in an S3 bucket, uploaded in
// parts as the call runs. Give each audiobuffer.Processor its own instance.
type Storage struct {
	*recording.Base
	up *uploader
}

// New builds an S3 recording storage. It fails when cfg is not valid.
func New(cfg Config) (*Storage, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Key == "" {
		cfg.Key = DefaultKey
	}
	up := &uploader{cfg: cfg, partSize: PartSize}
	up.newClient = up.createClient
	s := &Storage{up: up}
	s.Base = recording.New("S3Storage", up, recording.WithCleanupTimeout(cfg.CleanupTimeout))
	up.name = s.Name()
	return s, nil
}

// loadOptions builds the AWS config load options from the static fields. An
// empty Region or empty credentials fall back to the default AWS chain, which
// renews the temporary credentials it hands out.
func (c Config) loadOptions() []func(*awsconfig.LoadOptions) error {
	var opts []func(*awsconfig.LoadOptions) error
	if c.Region != "" {
		opts = append(opts, awsconfig.WithRegion(c.Region))
	}
	if c.AccessKeyID != "" && c.SecretAccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken),
		))
	}
	return opts
}

// uploader stores one recording at a time in the bucket: it is the storage's
// recording.Backend.
type uploader struct {
	name      string
	cfg       Config
	partSize  int
	newClient func(ctx context.Context) (client, error)

	key         string
	sampleRate  int
	numChannels int
	client      client

	// firstPart is the audio of part 1, which is uploaded last, behind the
	// header, once the recording's size is known. pending is the audio not
	// uploaded yet after it.
	firstPart []byte
	pending   []byte
	dataSize  int
	uploadID  *string
	parts     []types.CompletedPart
}

// Start begins a new recording, under a key of its own.
func (u *uploader) Start(_ context.Context, sampleRate, numChannels int) error {
	u.reset()
	u.sampleRate = sampleRate
	u.numChannels = numChannels
	key, err := formatKey(u.cfg.Key, map[string]string{
		"recording_id": strings.ReplaceAll(uuid.NewString(), "-", ""),
		"start_time":   time.Now().UTC().Format("20060102T150405Z"),
	})
	if err != nil {
		return err
	}
	u.key = key
	return nil
}

// errKeyTemplate is what a key template that cannot be filled fails with.
var errKeyTemplate = errors.New("s3: bad key template")

// formatKey fills the {name} fields of a key template from fields. Doubled
// braces stand for a literal brace. A field that is not in fields, a format
// spec or conversion after the name, and a brace left unmatched are errors,
// which fail the recording.
func formatKey(template string, fields map[string]string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(template); i++ {
		c := template[i]
		switch {
		case c == '{' && i+1 < len(template) && template[i+1] == '{':
			b.WriteByte('{')
			i++
		case c == '}' && i+1 < len(template) && template[i+1] == '}':
			b.WriteByte('}')
			i++
		case c == '}':
			return "", fmt.Errorf("%w %q: single '}' encountered", errKeyTemplate, template)
		case c == '{':
			end := strings.IndexByte(template[i+1:], '}')
			if end < 0 {
				return "", fmt.Errorf("%w %q: single '{' encountered", errKeyTemplate, template)
			}
			name := template[i+1 : i+1+end]
			value, ok := fields[name]
			if !ok {
				return "", fmt.Errorf("%w %q: unknown field %q", errKeyTemplate, template, name)
			}
			b.WriteString(value)
			i += end + 1
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}

// Write adds audio to the recording, uploading each part as it fills.
func (u *uploader) Write(ctx context.Context, audio []byte) error {
	u.dataSize += len(audio)

	room := u.partSize - recording.WAVHeaderSize - len(u.firstPart)
	if room > 0 {
		n := min(room, len(audio))
		u.firstPart = append(u.firstPart, audio[:n]...)
		audio = audio[n:]
	}
	u.pending = append(u.pending, audio...)

	for len(u.pending) >= u.partSize {
		if err := u.uploadPart(ctx, u.pending[:u.partSize]); err != nil {
			return err
		}
		u.pending = append([]byte(nil), u.pending[u.partSize:]...)
	}
	return nil
}

// Finish uploads what remains and completes the recording's file. It returns
// the recording's location, as s3://<bucket>/<key>.
func (u *uploader) Finish(ctx context.Context) (string, error) {
	header, err := recording.WAVHeader(u.sampleRate, u.numChannels, u.dataSize)
	if err != nil {
		return "", err
	}
	c, err := u.getClient(ctx)
	if err != nil {
		return "", err
	}

	if u.uploadID == nil {
		err = u.putObject(ctx, c, concat(header, u.firstPart, u.pending))
	} else {
		err = u.completeUpload(ctx, c, header)
	}
	if err != nil {
		return "", err
	}

	location := u.location()
	slog.DebugContext(ctx, "recording stored", "storage", u.name, "location", location)
	u.closeClient()
	u.reset()
	return location, nil
}

// putObject stores a recording smaller than a part in a single request.
func (u *uploader) putObject(ctx context.Context, c client, body []byte) error {
	_, err := await(func() (*awss3.PutObjectOutput, error) {
		return c.PutObject(ctx, &awss3.PutObjectInput{
			Bucket:      aws.String(u.cfg.Bucket),
			Key:         aws.String(u.key),
			Body:        bytes.NewReader(body),
			ContentType: aws.String(contentType),
		})
	})
	return err
}

// completeUpload uploads the audio still pending and then part 1, behind the
// header, and completes the multipart upload.
func (u *uploader) completeUpload(ctx context.Context, c client, header []byte) error {
	if len(u.pending) > 0 {
		if err := u.uploadPart(ctx, u.pending); err != nil {
			return err
		}
	}
	body := concat(header, u.firstPart)
	resp, err := await(func() (*awss3.UploadPartOutput, error) {
		return c.UploadPart(ctx, &awss3.UploadPartInput{
			Bucket:     aws.String(u.cfg.Bucket),
			Key:        aws.String(u.key),
			UploadId:   u.uploadID,
			PartNumber: aws.Int32(1),
			Body:       bytes.NewReader(body),
		})
	})
	if err != nil {
		return err
	}
	parts := append([]types.CompletedPart{{PartNumber: aws.Int32(1), ETag: resp.ETag}}, u.parts...)
	_, err = await(func() (*awss3.CompleteMultipartUploadOutput, error) {
		return c.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
			Bucket:          aws.String(u.cfg.Bucket),
			Key:             aws.String(u.key),
			UploadId:        u.uploadID,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		})
	})
	return err
}

// Abort aborts the recording's upload, removing any parts already uploaded. A
// failure to abort is logged.
func (u *uploader) Abort(ctx context.Context) {
	if u.uploadID != nil && u.client != nil {
		c := u.client
		if _, err := await(func() (*awss3.AbortMultipartUploadOutput, error) {
			return c.AbortMultipartUpload(ctx, &awss3.AbortMultipartUploadInput{
				Bucket:   aws.String(u.cfg.Bucket),
				Key:      aws.String(u.key),
				UploadId: u.uploadID,
			})
		}); err != nil {
			slog.WarnContext(ctx, "unable to abort upload",
				"storage", u.name, "location", u.location(), "error", err)
		}
	}
	u.closeClient()
	u.reset()
}

func (u *uploader) location() string {
	return "s3://" + u.cfg.Bucket + "/" + u.key
}

func (u *uploader) reset() {
	u.firstPart = nil
	u.pending = nil
	u.dataSize = 0
	u.uploadID = nil
	u.parts = nil
}

// uploadPart uploads the next part after part 1, creating the multipart upload
// on the first.
func (u *uploader) uploadPart(ctx context.Context, body []byte) error {
	c, err := u.getClient(ctx)
	if err != nil {
		return err
	}
	if u.uploadID == nil {
		created, createErr := await(func() (*awss3.CreateMultipartUploadOutput, error) {
			return c.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
				Bucket:      aws.String(u.cfg.Bucket),
				Key:         aws.String(u.key),
				ContentType: aws.String(contentType),
			})
		})
		if createErr != nil {
			return createErr
		}
		u.uploadID = created.UploadId
	}

	// Part 1 is uploaded by Finish, so these start at 2.
	partNumber := int32(len(u.parts) + 2) //nolint:gosec // S3 allows 10,000 parts
	resp, err := await(func() (*awss3.UploadPartOutput, error) {
		return c.UploadPart(ctx, &awss3.UploadPartInput{
			Bucket:     aws.String(u.cfg.Bucket),
			Key:        aws.String(u.key),
			UploadId:   u.uploadID,
			PartNumber: aws.Int32(partNumber),
			Body:       bytes.NewReader(body),
		})
	})
	if err != nil {
		return err
	}
	u.parts = append(u.parts, types.CompletedPart{PartNumber: aws.Int32(partNumber), ETag: resp.ETag})
	return nil
}

// getClient returns the client of the recording being stored, creating it on
// first use.
func (u *uploader) getClient(ctx context.Context) (client, error) {
	if u.client == nil {
		c, err := u.newClient(ctx)
		if err != nil {
			return nil, err
		}
		u.client = c
	}
	return u.client, nil
}

// createClient builds an S3 client from the AWS configuration, which may read
// the environment, shared config files or instance metadata.
func (u *uploader) createClient(ctx context.Context) (client, error) {
	awsCfg, err := await(func() (aws.Config, error) {
		return awsconfig.LoadDefaultConfig(ctx, u.cfg.loadOptions()...)
	})
	if err != nil {
		return nil, err
	}
	if awsCfg.Region == "" {
		awsCfg.Region = defaultRegion
	}
	opts := []func(*awss3.Options){func(o *awss3.Options) {
		// Checksums only where an operation requires one, so the parts match
		// an upload created without a checksum algorithm.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		if u.cfg.EndpointURL != "" {
			o.BaseEndpoint = aws.String(u.cfg.EndpointURL)
		}
	}}
	return awss3.NewFromConfig(awsCfg, append(opts, u.cfg.ClientOptions...)...), nil
}

// closeClient drops the recording's client, so the next recording makes its
// own.
func (u *uploader) closeClient() {
	u.client = nil
}

// await runs fn, which blocks on the network, letting the session's other
// tasks run meanwhile.
func await[T any](fn func() (T, error)) (T, error) {
	var (
		v   T
		err error
	)
	tasks.Await(func() { v, err = fn() })
	return v, err
}

func concat(parts ...[]byte) []byte {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	out := make([]byte, 0, n)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}
