package modal

import (
	"errors"
	"maps"
	"regexp"
	"strings"

	"github.com/gojargo/jargo/internal/validate"
	"github.com/gojargo/jargo/provider/openai/chat"
	"github.com/gojargo/jargo/service/llm"
	"github.com/google/uuid"
)

var (
	errMissingModel  = errors.New("modal: the LLM requires a model, the Modal endpoint hostname")
	errMissingAPIKey = errors.New("modal: the LLM requires an api_key")
)

// LLMConfig configures a Modal LLM service.
//
// Model is required, as Modal endpoints are per user: it is the endpoint
// hostname, such as "my-endpoint.us-west.modal.direct". APIKey is required too:
// the proxy token, as "<token id>.<token secret>".
//
// An empty BaseURL uses the shared inference gateway in the region the model's
// hostname names. Set it to reach a dedicated endpoint or a self-hosted server.
// It is fixed at construction, so a model changed at runtime stays on the same
// gateway.
type LLMConfig struct {
	chat.LLMConfig
}

// Validate reports whether the configuration is usable.
func (c LLMConfig) Validate() error {
	if err := validate.Struct(c); err != nil {
		return err
	}
	if c.Model == "" {
		return errMissingModel
	}
	if c.APIKey == "" {
		return errMissingAPIKey
	}
	return nil
}

// LLMService is the Modal LLM service NewLLM builds.
type LLMService struct {
	*chat.LLMService
}

// NewLLM builds a Modal LLM service.
//
// Each service sends a Modal-Routing-Affinity-Key header of its own, which a
// key in DefaultHeaders replaces. Modal's servers have no developer role, so a
// developer message is sent as a user message.
//
// Some models reason by default, which delays the reply. On a model that
// accepts it, setting reasoning_effort to "none" in Extra turns that off.
func NewLLM(cfg LLMConfig) *LLMService {
	s := &LLMService{}
	s.LLMService = buildLLM(cfg, llm.WithSelf(s))
	return s
}

// buildLLM builds the service NewLLM returns, registering the
// service opts names as the processor the pipeline runs.
func buildLLM(cfg LLMConfig, opts ...llm.Option) *chat.LLMService {
	compat := cfg.LLMConfig
	compat.DefaultHeaders = withAffinityKey(compat.DefaultHeaders)
	return chat.NewCompatLLM(chat.Compat{
		Name:                    "ModalLLM",
		BaseURL:                 gatewayURL(cfg.Model),
		NoDeveloperRole:         true,
		TopLevelReasoningTokens: true,
	}, compat, opts...)
}

// regionLabel matches a single DNS label, so that a region taken from a model
// can't change the host the API key is sent to.
var regionLabel = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?$`)

// gatewayURL is the shared inference gateway in the region model's hostname
// names: <endpoint>.<region>.modal.direct. A model that names no valid region
// uses defaultRegion.
func gatewayURL(model string) string {
	region := defaultRegion
	parts := strings.Split(model, ".")
	if len(parts) >= 4 && strings.HasSuffix(model, ".modal.direct") {
		if label := parts[len(parts)-3]; regionLabel.MatchString(label) {
			region = label
		}
	}
	return "https://inference." + region + ".modal.direct/v1"
}

// withAffinityKey returns headers with a random affinity key added, unless
// they already carry one. Requests sharing a key reach the same container, so
// each turn reuses the prompt cache the earlier ones filled.
func withAffinityKey(headers map[string]string) map[string]string {
	for name := range headers {
		if strings.EqualFold(name, affinityHeader) {
			return headers
		}
	}
	out := map[string]string{affinityHeader: uuid.NewString()}
	maps.Copy(out, headers)
	return out
}
