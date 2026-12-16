// Package s3 stores an audiobuffer.Processor's recordings as WAV files in an
// Amazon S3 bucket, or in an S3-compatible store, while the call runs. Give a
// Storage to the processor as audiobuffer.Config.Storage.
//
// Audio is uploaded in 5 MiB parts as the call runs, using an S3 multipart
// upload, so the process holds at most about 10 MiB of a recording. The first
// part, which starts with the WAV header, is uploaded last, once the
// recording's size is known. A recording smaller than a part is uploaded in a
// single request when it finishes.
//
// Credentials come from the Config, then the default AWS credential chain
// (the AWS_* environment variables, shared config and credential files, IAM
// roles, SSO and so on). They need s3:PutObject and s3:AbortMultipartUpload on
// the bucket.
//
// If the process stops before a recording finishes, its uploaded parts stay in
// the bucket without forming a file. Add a lifecycle rule to the bucket that
// aborts incomplete multipart uploads to remove them.
//
// A WAV file holds at most 4 GiB of audio, about 9 hours at 16 kHz stereo; a
// longer recording fails when it finishes.
package s3

import (
	"time"

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/gojargo/jargo/internal/validate"
)

const (
	// PartSize is the size of each uploaded part: S3's minimum for every part
	// but the last.
	PartSize = 5 * 1024 * 1024
	// DefaultKey is the object key template used when Config.Key is empty.
	DefaultKey = "recordings/{start_time}-{recording_id}.wav"
	// defaultRegion is the region used when neither the Config nor the AWS
	// chain names one.
	defaultRegion = "us-east-1"
)

// Config configures the S3 recording storage.
type Config struct {
	// Bucket is the name of the bucket to store recordings in.
	Bucket string `validate:"required"`
	// Key is the object key of each recording. {recording_id} is replaced with
	// an ID unique to the recording and {start_time} with the UTC time it
	// started, as YYYYMMDDTHHMMSSZ. Empty uses DefaultKey.
	Key string
	// Region is the AWS region of the bucket. Empty uses the AWS chain's
	// (AWS_REGION, shared config), and failing that us-east-1.
	Region string
	// AccessKeyID and SecretAccessKey set static credentials. Leave both empty
	// to use the default AWS credential chain (environment, shared config, IAM
	// role, SSO).
	AccessKeyID     string
	SecretAccessKey string
	// SessionToken is the session token for temporary static credentials.
	SessionToken string
	// EndpointURL is the endpoint of an S3-compatible service; empty uses
	// Amazon S3's.
	EndpointURL string
	// CleanupTimeout is how long the processor's cleanup waits for queued
	// recordings to be stored before aborting them; 0 uses 60 seconds.
	CleanupTimeout time.Duration `validate:"min=0"`
	// ClientOptions configure the S3 client: its HTTP client, retryer or
	// addressing style (UsePathStyle, which some S3-compatible stores need),
	// say.
	ClientOptions []func(*awss3.Options)
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }
