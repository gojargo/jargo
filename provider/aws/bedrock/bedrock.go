// Package bedrock provides a streaming LLM service for the models Amazon
// Bedrock serves through its Converse API: Amazon Nova, Anthropic Claude, Meta
// Llama, Mistral and every other model that supports Converse. Responses stream
// through ConverseStream, and a one-shot inference goes through Converse.
//
// Credentials and region come from the Config when it sets them, and otherwise
// from the standard AWS chain (environment, shared config, an IAM role), whose
// temporary credentials are renewed as they expire. The region defaults to
// us-east-1.
package bedrock

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/gojargo/jargo/internal/validate"
)

const (
	// defaultModel is the model the service runs when the Config names none.
	defaultModel = "us.amazon.nova-lite-v1:0"
	// defaultRegion is the region used when neither the Config nor the AWS
	// chain names one.
	defaultRegion = "us-east-1"
	// defaultRetryTimeout is how long the stream is waited for before a
	// request is sent again, with RetryOnTimeout.
	defaultRetryTimeout = 5 * time.Second
)

// Config configures the Amazon Bedrock LLM service.
type Config struct {
	// Model is the Bedrock model id or inference-profile id, such as
	// "us.amazon.nova-pro-v1:0" or "us.anthropic.claude-sonnet-4-6". Empty uses
	// Amazon Nova Lite.
	Model string
	// Region is the AWS region, such as us-east-1. Empty uses the AWS chain's
	// (AWS_REGION, shared config), and failing that us-east-1.
	Region string
	// AccessKeyID and SecretAccessKey set static credentials. Leave both empty
	// to use the default AWS credential chain (environment, shared config, IAM
	// role, SSO).
	AccessKeyID     string
	SecretAccessKey string
	// SessionToken is the session token for temporary static credentials.
	SessionToken string
	// MaxTokens caps the response length; 0 leaves the model's default.
	MaxTokens int `validate:"min=0"`
	// Temperature and TopP are optional sampling controls; nil leaves the
	// model's default. Each is sent only when set, since some models refuse
	// both together.
	Temperature *float64
	TopP        *float64
	// StopSequences are strings that stop generation.
	StopSequences []string
	// Latency is the performance mode, "standard" or "optimized". Any other
	// value, empty included, leaves it unset.
	Latency string
	// Effort is how much reasoning the model spends before answering: "low",
	// "medium", "high", "xhigh" or "max". It is sent as Converse's
	// outputConfig.effort. Only reasoning models accept it, and a model that
	// does not support it refuses the request.
	Effort string
	// ServiceTier is which service tier serves the request: "reserved",
	// "priority", "default" or "flex". It is sent as Converse's
	// serviceTier.type; a model that does not offer the tier refuses the
	// request, and empty serves it on the standard tier.
	ServiceTier string
	// EnablePromptCaching puts cache points after the system prompt and the
	// tools, which can cut the time to first token substantially on a
	// multi-turn conversation, on the models that cache.
	EnablePromptCaching bool
	// AdditionalModelRequestFields are model-specific request fields Converse
	// does not model, such as {"thinking": {"type": "enabled",
	// "budget_tokens": 2048}} for Claude.
	AdditionalModelRequestFields map[string]any
	// RetryOnTimeout sends a streamed request again, once and with no time
	// limit, when its stream has not opened within RetryTimeout.
	RetryOnTimeout bool
	// RetryTimeout is how long the stream is waited for with RetryOnTimeout;
	// 0 uses 5 seconds.
	RetryTimeout time.Duration `validate:"min=0"`
	// ClientOptions configure the Bedrock runtime client: its HTTP client,
	// retryer or endpoint, say.
	ClientOptions []func(*bedrockruntime.Options)
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error { return validate.Struct(c) }

// retryTimeout is how long the stream is waited for before the request is sent
// again.
func (c Config) retryTimeout() time.Duration {
	if c.RetryTimeout == 0 {
		return defaultRetryTimeout
	}
	return c.RetryTimeout
}
