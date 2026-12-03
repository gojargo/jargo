package bedrock

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"strings"

	sdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/bedrock"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/gojargo/jargo/provider/anthropic"
	"github.com/gojargo/jargo/service/llm"
)

// loadOptions builds the AWS config load options from the static fields. An
// empty Region or empty credentials fall back to the default AWS chain.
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

// anthropicConfig maps the Bedrock config onto the Anthropic provider's config.
// APIKey and BaseURL are left empty: auth and addressing come from the Bedrock
// SDK option instead. The interleaved-thinking beta is left off: Bedrock may
// reject a beta the model does not support.
func (c Config) anthropicConfig() anthropic.Config {
	return anthropic.Config{
		Model:                       c.Model,
		MaxTokens:                   c.MaxTokens,
		Temperature:                 c.Temperature,
		TopP:                        c.TopP,
		TopK:                        c.TopK,
		RequestTimeout:              c.RequestTimeout,
		EnablePromptCaching:         c.EnablePromptCaching,
		OmitInterleavedThinkingBeta: true,
	}
}

// LLMService is the Amazon Bedrock LLM service NewLLM builds: the Anthropic
// service, authorized and addressed through Bedrock.
type LLMService struct {
	*anthropic.LLMService
}

// NewLLM builds a Bedrock-backed Anthropic LLM service. It loads AWS
// configuration (which may read the environment, shared config files or
// instance metadata), so it takes a context and can fail.
func NewLLM(ctx context.Context, cfg Config) (*LLMService, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, cfg.loadOptions()...)
	if err != nil {
		return nil, err
	}
	return newLLM(cfg, awsCfg), nil
}

// newLLM builds the service from a loaded AWS config. extra is appended after
// the Bedrock option, which is how a test points the service at a stub.
func newLLM(cfg Config, awsCfg aws.Config, extra ...option.RequestOption) *LLMService {
	s := &LLMService{}
	reqOpts := append([]option.RequestOption{bedrock.WithConfig(awsCfg)}, extra...)
	s.LLMService = anthropic.NewLLMWithOptions("BedrockLLM", cfg.anthropicConfig(), reqOpts, llm.WithSelf(s))
	return s
}

// IsPayloadError implements llm.PayloadErrorClassifier. Bedrock answers most
// refusals with a 4xx, so it is the error code that tells them apart: a
// ValidationException (a bad document name, an unsupported format, a file whose
// bytes do not match its declared type) is a refusal of what the request
// carried, where an AccessDeniedException or a ThrottlingException says nothing
// about it. The code is compared without regard to case: a request refused up
// front reports ValidationException, one refused mid-stream the event stream's
// validationException.
func (s *LLMService) IsPayloadError(err error) bool {
	return strings.EqualFold(errorCode(err), "ValidationException")
}

// errorCode is the error code Bedrock refused a request with, or "" when err is
// not a refusal from Bedrock. A refusal arriving mid-stream carries the code as
// its error type; one arriving up front names it in the X-Amzn-ErrorType
// header, or failing that in the body.
func errorCode(err error) string {
	e, ok := errors.AsType[*sdk.Error](err)
	if !ok {
		return ""
	}
	if t := string(e.Type()); t != "" {
		return t
	}
	code := ""
	if e.Response != nil {
		code = e.Response.Header.Get("X-Amzn-ErrorType")
	}
	if code == "" {
		var body struct {
			Type string `json:"__type"` //nolint:tagliatelle // the field AWS names its error code by
			Code string `json:"code"`
		}
		_ = json.Unmarshal([]byte(e.RawJSON()), &body)
		code = cmp.Or(body.Type, body.Code)
	}
	// A code may be qualified by a namespace before a # and followed by a URI
	// after a colon.
	code, _, _ = strings.Cut(code, ":")
	if _, after, found := strings.Cut(code, "#"); found {
		code = after
	}
	return code
}
