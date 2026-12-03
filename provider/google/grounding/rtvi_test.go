package grounding_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
	"github.com/gojargo/jargo/provider/google/grounding"
	"github.com/gojargo/jargo/workers"
)

func TestTheProcessorBuildsAGoogleObserver(t *testing.T) {
	off := false
	params := rtvi.ObserverParams{BotLLMEnabled: &off, MetricsEnabled: &off}
	observer := grounding.NewRTVIProcessor().CreateObserver(params)
	if _, ok := observer.(*grounding.RTVIObserver); !ok {
		t.Fatalf("observer = %T, want *grounding.RTVIObserver", observer)
	}
	if !rtvi.IsObserver(observer) {
		t.Error("the observer is not recognized as an RTVI observer")
	}
}

// passThrough forwards every frame, standing in for the services a search
// response travels through.
type passThrough struct{ *processor.Base }

func newPassThrough() *passThrough {
	p := &passThrough{}
	p.Base = processor.New("PassThrough", p)
	return p
}

func (p *passThrough) ProcessFrame(ctx context.Context, f frames.Frame, dir processor.Direction) error {
	if err := p.Base.ProcessFrame(ctx, f, dir); err != nil {
		return err
	}
	return p.PushFrame(ctx, f, dir)
}

func TestASearchResponseIsReportedToTheClient(t *testing.T) {
	var (
		mu   sync.Mutex
		msgs []rtvi.Message
	)
	task := pipeline.NewWorker(pipeline.New(newPassThrough()), pipeline.WorkerConfig{
		RTVIProcessor:           grounding.NewRTVIProcessor(),
		ReachedDownstreamFilter: pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		if m, ok := f.(*frames.OutputTransportMessageUrgentFrame); ok {
			if msg, ok := m.Message.(rtvi.Message); ok && msg.Type == grounding.TypeBotLLMSearchResponse {
				mu.Lock()
				msgs = append(msgs, msg)
				mu.Unlock()
			}
		}
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	task.QueueFrame(grounding.NewLLMSearchResponseFrame("The answer.", "suggestions",
		[]grounding.LLMSearchOrigin{{
			SiteURI: "https://example.com", SiteTitle: "Example",
			Results: []grounding.LLMSearchResult{{Text: "The answer.", Confidence: []float64{0.9}}},
		}, {SiteTitle: "Untitled"}}))
	time.Sleep(200 * time.Millisecond)
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the pipeline did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(msgs) == 0 {
		t.Fatal("no bot-llm-search-response message was sent")
	}
	got, err := json.Marshal(msgs[0])
	if err != nil {
		t.Fatal(err)
	}
	want := `{"label":"rtvi-ai","type":"bot-llm-search-response","data":{` +
		`"search_result":"The answer.","rendered_content":"suggestions","origins":[` +
		`{"site_uri":"https://example.com","site_title":"Example","results":[{"text":"The answer.","confidence":[0.9]}]},` +
		`{"site_title":"Untitled","results":[]}]}}`
	if string(got) != want {
		t.Errorf("message = %s\nwant %s", got, want)
	}
}
