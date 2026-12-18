package openrouter

import (
	"encoding/json"
	"maps"
)

// ProviderPreferences are OpenRouter's preferences for which upstream provider
// serves a request. Every model on OpenRouter can be served by several
// providers, and by default OpenRouter picks among them and falls back to
// another when one fails; these constrain that choice. See
// https://openrouter.ai/docs/guides/routing/provider-selection for the provider
// slugs and the full semantics. A field left at its zero value is left out.
type ProviderPreferences struct {
	// Order lists provider slugs to try, in order, before any others. Setting
	// it turns off load balancing.
	Order []string `json:"order,omitempty"`
	// AllowFallbacks is whether to fall back to providers outside Order, Only
	// and Quantizations. OpenRouter defaults it to true.
	AllowFallbacks *bool `json:"allow_fallbacks,omitempty"`
	// RequireParameters is whether to route only to providers that support
	// every parameter in the request. OpenRouter defaults it to false.
	RequireParameters *bool `json:"require_parameters,omitempty"`
	// DataCollection set to "deny" restricts routing to providers that do not
	// collect user data. OpenRouter defaults it to "allow".
	DataCollection string `json:"data_collection,omitempty"`
	// ZDR is whether to route only to zero-data-retention endpoints.
	ZDR *bool `json:"zdr,omitempty"`
	// TEE is whether to route only to TEE endpoints, where the request is
	// encrypted to a key held inside the provider's enclave.
	TEE *bool `json:"tee,omitempty"`
	// EnforceDistillableText is whether to route only to models that allow
	// text distillation.
	EnforceDistillableText *bool `json:"enforce_distillable_text,omitempty"`
	// Only lists provider slugs to route to, to the exclusion of all others.
	Only []string `json:"only,omitempty"`
	// Ignore lists provider slugs never to route to.
	Ignore []string `json:"ignore,omitempty"`
	// Quantizations lists the quantization levels to accept, e.g. "fp8".
	Quantizations []string `json:"quantizations,omitempty"`
	// Sort is the attribute to rank providers by: "price", "throughput" or
	// "latency", or an object such as {"by": "price", "partition": "none"}.
	// Setting it turns off load balancing.
	Sort any `json:"sort,omitempty"`
	// PreferredMinThroughput is the throughput, in tokens per second, below
	// which a provider is deprioritized: a number, or percentile thresholds
	// keyed "p50", "p75", "p90" and "p99".
	PreferredMinThroughput any `json:"preferred_min_throughput,omitempty"`
	// PreferredMaxLatency is the latency, in seconds, above which a provider is
	// deprioritized: a number, or percentile thresholds as above.
	PreferredMaxLatency any `json:"preferred_max_latency,omitempty"`
	// MaxPrice caps what a request may cost, in USD: "prompt" and "completion"
	// per million tokens, "request" per request, and "image" per image.
	MaxPrice map[string]float64 `json:"max_price,omitempty"`
	// Extra carries routing options not modeled above, sent as they are, so
	// one OpenRouter adds later is usable without waiting for a field here.
	Extra map[string]any `json:"-"`
}

// providerFields is the modeled preferences, without the custom JSON methods.
type providerFields ProviderPreferences

// modeledKeys are the JSON names of the modeled preferences.
//
//nolint:gochecknoglobals // read-only list
var modeledKeys = []string{
	"order", "allow_fallbacks", "require_parameters", "data_collection", "zdr", "tee",
	"enforce_distillable_text", "only", "ignore", "quantizations", "sort",
	"preferred_min_throughput", "preferred_max_latency", "max_price",
}

// MarshalJSON writes the modeled preferences with the extra ones alongside;
// a modeled field wins over an extra one of the same name.
func (p ProviderPreferences) MarshalJSON() ([]byte, error) {
	modeled, err := json.Marshal(providerFields(p))
	if err != nil || len(p.Extra) == 0 {
		return modeled, err
	}
	var out map[string]any
	if err := json.Unmarshal(modeled, &out); err != nil {
		return nil, err
	}
	merged := maps.Clone(p.Extra)
	maps.Copy(merged, out)
	return json.Marshal(merged)
}

// UnmarshalJSON reads the modeled preferences, and keeps any other key in
// Extra.
func (p *ProviderPreferences) UnmarshalJSON(data []byte) error {
	var modeled providerFields
	if err := json.Unmarshal(data, &modeled); err != nil {
		return err
	}
	var all map[string]any
	if err := json.Unmarshal(data, &all); err != nil {
		return err
	}
	for _, k := range modeledKeys {
		delete(all, k)
	}
	*p = ProviderPreferences(modeled)
	if len(all) > 0 {
		p.Extra = all
	}
	return nil
}
