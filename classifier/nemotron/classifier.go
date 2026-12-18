package nemotron

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gojargo/jargo/classifier"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/internal/ordered"
	"github.com/gojargo/jargo/internal/pytext"
)

const (
	// MaxQuestions is the most questions Nemotron Decision takes in one
	// request.
	MaxQuestions = 512
	// MaxOptions is the most options a choice question, or levels a score
	// question, can have.
	MaxOptions = 256
)

// Config configures a Nemotron Decision classifier.
type Config struct {
	// APIKey is the NVIDIA API key, when the classifier should have a client
	// of its own that asks NVIDIA's API catalog.
	APIKey string
	// Client is a client to share. Without one, the classifier makes its own
	// from APIKey, Model, BaseURL and Timeout.
	Client *Client
	// Name names the classifier in its metrics; empty uses
	// "NemotronDecisionClassifier#<n>".
	Name string
	// Model is the decision model a client of its own asks; empty uses
	// DefaultModel.
	Model string
	// BaseURL is where a client of its own sends its questions: empty uses
	// DefaultBaseURL, NVIDIA's API catalog, or a self-hosted server.
	BaseURL string
	// Timeout is how long a client of its own waits for an answer, retries
	// included; zero uses DefaultTimeout.
	Timeout time.Duration
}

// Classifier answers questions by asking NVIDIA Nemotron Decision.
//
// Nemotron Decision is an open model that scores the options it is given in
// one forward pass instead of writing text, so it answers in tens of
// milliseconds: fast enough to decide something on every turn of a voice
// conversation. It reads text only.
//
// Structured state, instructions and descriptions are sent as JSON. Build one
// with an API key to ask NVIDIA's API catalog, with a BaseURL to ask a model
// you run yourself (llama.cpp's llama-server, SGLang or vLLM), or pass a Client
// to share one between several classifiers. A client the classifier created is
// closed in Cleanup; a shared one is left to whoever made it.
//
// One request takes up to MaxQuestions questions, and a choice or score
// question up to MaxOptions options or levels.
//
//	c, err := nemotron.New(nemotron.Config{APIKey: os.Getenv("NVIDIA_API_KEY")})
//
//	// A model you run yourself, here with llama.cpp's llama-server. No key needed.
//	c, err := nemotron.New(nemotron.Config{BaseURL: "http://localhost:8080/v1"})
type Classifier struct {
	*classifier.Base
	client     *Client
	ownsClient bool
}

// New builds a Nemotron Decision classifier. It fails when there is no client,
// and no API key for NVIDIA's API catalog.
func New(cfg Config) (*Classifier, error) {
	c := &Classifier{client: cfg.Client, ownsClient: cfg.Client == nil}
	if c.client == nil {
		client, err := NewClient(ClientConfig{
			APIKey: cfg.APIKey, Model: cfg.Model, BaseURL: cfg.BaseURL, Timeout: cfg.Timeout,
		})
		if err != nil {
			return nil, err
		}
		c.client = client
	}
	c.Base = classifier.NewBase("NemotronDecisionClassifier", cfg.Name, c)
	return c, nil
}

// Client is the client this classifier asks through.
func (c *Classifier) Client() *Client { return c.client }

// Model is the decision model the questions go to.
func (c *Classifier) Model() string { return c.client.Model() }

// Setup opens the connection to the server ahead of the first question. A
// connection that cannot be opened now is only a warning: the first question
// opens it itself.
func (c *Classifier) Setup(ctx context.Context) error {
	if err := c.Base.Setup(ctx); err != nil {
		return err
	}
	if err := c.client.Connect(ctx); err != nil {
		slog.WarnContext(ctx, "nemotron: could not connect", "classifier", c.Name(), "error", err)
	}
	return nil
}

// Cleanup closes the client if this classifier created it.
func (c *Classifier) Cleanup(ctx context.Context) error {
	err := c.Base.Cleanup(ctx)
	if c.ownsClient {
		c.client.Close()
	}
	return err
}

// AskQuestions implements classifier.Asker, answering the questions in one
// request.
func (c *Classifier) AskQuestions(
	ctx context.Context, state any, questions []classifier.Named[classifier.Question], _ []classifier.Input,
) (map[string]classifier.Result, *frames.LLMTokenUsage, error) {
	if err := checkLimits(questions); err != nil {
		return nil, nil, err
	}
	stateText, err := text(state)
	if err != nil {
		return nil, nil, err
	}
	wire, err := questionsToWire(questions)
	if err != nil {
		return nil, nil, err
	}
	answers, usage, err := c.client.Ask(ctx, stateText, wire)
	if err != nil {
		return nil, nil, err
	}
	results := make(map[string]classifier.Result, len(questions))
	for _, q := range questions {
		r, err := fromWire(q.Name, q.Question, answers[q.Name])
		if err != nil {
			return nil, nil, err
		}
		results[q.Name] = r
	}
	return results, &frames.LLMTokenUsage{
		PromptTokens:     int64(usage.InputTokens),
		CompletionTokens: int64(usage.OutputTokens),
		TotalTokens:      int64(usage.InputTokens + usage.OutputTokens),
	}, nil
}

// checkLimits reports a request that is more than the model takes in one.
func checkLimits(questions []classifier.Named[classifier.Question]) error {
	if len(questions) > MaxQuestions {
		return fmt.Errorf("%w: Nemotron Decision takes at most %d questions per request, got %d",
			classifier.ErrClassifier, MaxQuestions, len(questions))
	}
	for _, q := range questions {
		var n int
		switch question := q.Question.(type) {
		case classifier.ChoiceQuestion:
			n = len(question.Options)
		case classifier.ScoreQuestion:
			n = len(question.Levels)
		default:
			continue
		}
		if n > MaxOptions {
			return fmt.Errorf("%w: Nemotron Decision takes at most %d options or levels, got %d for %s",
				classifier.ErrClassifier, MaxOptions, n, pytext.Repr(q.Name))
		}
	}
	return nil
}

// questionsToWire is the questions in the systemone format, in order, each
// named by the name it was asked under.
func questionsToWire(questions []classifier.Named[classifier.Question]) ([]NamedQuestion, error) {
	wire := make([]NamedQuestion, 0, len(questions))
	for _, q := range questions {
		w, err := toWire(q.Question)
		if err != nil {
			return nil, err
		}
		wire = append(wire, NamedQuestion{Name: q.Name, Question: w})
	}
	return wire, nil
}

// toWire writes a question in the systemone format.
func toWire(question classifier.Question) (Question, error) {
	switch q := question.(type) {
	case classifier.YesNoQuestion:
		return yesNoToWire(q)
	case classifier.ChoiceQuestion:
		instructions, err := text(q.Instructions)
		if err != nil {
			return Question{}, err
		}
		// Each option needs a description; one without says itself.
		criteria := ordered.Object{}
		for _, o := range q.Options {
			description := o.Name
			if o.Description != nil {
				if description, err = text(o.Description); err != nil {
					return Question{}, err
				}
			}
			criteria.Set(o.Name, description)
		}
		return Question{Type: "choice", Instructions: instructions, Criteria: criteria}, nil
	case classifier.ScoreQuestion:
		instructions, err := text(q.Instructions)
		if err != nil {
			return Question{}, err
		}
		criteria := make([]string, 0, len(q.Levels))
		for _, level := range q.Levels {
			t, err := text(level)
			if err != nil {
				return Question{}, err
			}
			criteria = append(criteria, t)
		}
		return Question{Type: "score", Instructions: instructions, Criteria: criteria}, nil
	default:
		return Question{}, fmt.Errorf("%w: unknown question type %T", classifier.ErrClassifier, question)
	}
}

// yesNoToWire writes a yes or no question. The criteria describe both
// answers, so a description of only one goes in the instructions.
func yesNoToWire(q classifier.YesNoQuestion) (Question, error) {
	instructions, err := text(q.Instructions)
	if err != nil {
		return Question{}, err
	}
	w := Question{Type: "noul", Instructions: instructions}
	switch {
	case q.Yes != nil && q.No != nil:
		yes, err := text(q.Yes)
		if err != nil {
			return Question{}, err
		}
		no, err := text(q.No)
		if err != nil {
			return Question{}, err
		}
		w.Criteria = ordered.Object{{Key: "true", Value: yes}, {Key: "false", Value: no}}
	case q.Yes != nil || q.No != nil:
		lines := []string{instructions}
		for _, meaning := range []struct {
			prefix string
			value  any
		}{{"Yes means: ", q.Yes}, {"No means: ", q.No}} {
			if meaning.value == nil {
				continue
			}
			t, err := text(meaning.value)
			if err != nil {
				return Question{}, err
			}
			lines = append(lines, meaning.prefix+t)
		}
		w.Instructions = strings.Join(lines, "\n")
	}
	return w, nil
}

// fromWire builds a result from the model's answer to the question.
func fromWire(name string, question classifier.Question, answer map[string]any) (classifier.Result, error) {
	switch q := question.(type) {
	case classifier.YesNoQuestion:
		// noul is the probability of yes.
		p, err := number(answer, "noul")
		if err != nil {
			return nil, err
		}
		return classifier.YesNoResult{Probability: p}, nil
	case classifier.ChoiceQuestion:
		choice := ""
		if v, ok := answer["choice"]; ok {
			choice = choiceText(v)
		}
		if !q.Has(choice) {
			return nil, fmt.Errorf("%w: Nemotron Decision chose %s for %s, which is not an option",
				classifier.ErrClassifier, pytext.Repr(choice), pytext.Repr(name))
		}
		probabilities, err := probabilitiesOf(answer, q.OptionNames())
		if err != nil {
			return nil, err
		}
		confidence, err := number(answer, "confidence")
		if err != nil {
			return nil, err
		}
		return classifier.ChoiceResult{Choice: choice, Probabilities: probabilities, Confidence: confidence}, nil
	case classifier.ScoreQuestion:
		return scoreFromWire(q, answer)
	default:
		return nil, fmt.Errorf("%w: unknown question type %T", classifier.ErrClassifier, question)
	}
}

// scoreFromWire builds a score result. Level probabilities are keyed by
// position: "0" for the lowest level.
func scoreFromWire(q classifier.ScoreQuestion, answer map[string]any) (classifier.Result, error) {
	positions := make([]string, len(q.Levels))
	for i := range q.Levels {
		positions[i] = strconv.Itoa(i)
	}
	probabilities, err := probabilitiesOf(answer, positions)
	if err != nil {
		return nil, err
	}
	score, err := number(answer, "score")
	if err != nil {
		return nil, err
	}
	confidence, err := number(answer, "confidence")
	if err != nil {
		return nil, err
	}
	levels := make([]classifier.ScoreLevel, len(q.Levels))
	for i, level := range q.Levels {
		levels[i] = classifier.ScoreLevel{Level: level, Probability: probabilities[positions[i]]}
	}
	return classifier.ScoreResult{Score: score, Levels: levels, Confidence: confidence}, nil
}

// text is a value as text for the model: a string as is, structured data as
// JSON indented by two spaces, with everything outside printable ASCII
// escaped.
func text(value any) (string, error) {
	if s, ok := value.(string); ok {
		return s, nil
	}
	raw, err := ordered.Marshal(value)
	if err == nil {
		var s string
		if s, err = pytext.DumpsIndentASCII(raw, 2); err == nil {
			return s, nil
		}
	}
	return "", fmt.Errorf("%w: cannot write %T as JSON: %w", classifier.ErrClassifier, value, err)
}

// number reads the number the model gave under key, or an error if it gave
// none.
func number(answer map[string]any, key string) (float64, error) {
	v, ok := pytext.FloatOf(answer[key])
	if !ok {
		return 0, fmt.Errorf("%w: Nemotron Decision reply has no usable '%s'", classifier.ErrClassifier, key)
	}
	return v, nil
}

// probabilitiesOf reads the probability the model gave for each key, 0 for the
// ones it left out.
func probabilitiesOf(answer map[string]any, keys []string) (map[string]float64, error) {
	given, _ := answer["probabilities"].(map[string]any)
	out := make(map[string]float64, len(keys))
	for _, key := range keys {
		v, present := given[key]
		if !present {
			out[key] = 0
			continue
		}
		f, ok := pytext.FloatOf(v)
		if !ok {
			return nil, fmt.Errorf("%w: Nemotron Decision reply has an unusable probability: %s",
				classifier.ErrClassifier, unusable(v))
		}
		out[key] = f
	}
	return out, nil
}

// unusable says why a value cannot be read as a number.
func unusable(v any) string {
	if s, ok := v.(string); ok {
		return "could not convert string to float: " + pytext.Repr(s)
	}
	kind := "NoneType"
	switch v.(type) {
	case []any:
		kind = "list"
	case map[string]any:
		kind = "dict"
	}
	return "float() argument must be a string or a real number, not '" + kind + "'"
}

// choiceText reads the choice the model wrote as text: a string as it is, null
// as None, a boolean as True or False, and a number as its digits.
func choiceText(value any) string {
	switch v := value.(type) {
	case nil, bool:
		return pytext.Str(v)
	case string:
		return v
	default:
		return fmt.Sprint(v)
	}
}

var _ classifier.Classifier = (*Classifier)(nil)
