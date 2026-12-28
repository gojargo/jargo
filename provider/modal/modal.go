// Package modal provides Modal's OpenAI-compatible LLM service.
package modal

const (
	// defaultRegion is the gateway region for a model that names none.
	defaultRegion = "us-west"
	// affinityHeader keys the container Modal routes a request to.
	affinityHeader = "Modal-Routing-Affinity-Key"
)
