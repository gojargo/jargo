package grounding

import (
	"github.com/gojargo/jargo/processor"
	"github.com/gojargo/jargo/processor/rtvi"
)

// TypeBotLLMSearchResponse is the RTVI message reporting the web search a
// Gemini model answered from.
const TypeBotLLMSearchResponse = "bot-llm-search-response"

// RTVISearchResult is one piece of the answer a site supports, as a client is
// told it.
type RTVISearchResult struct {
	// Text is the part of the answer the site supports.
	Text string `json:"text"`
	// Confidence are the model's confidence scores for that support.
	Confidence []float64 `json:"confidence"`
}

// RTVISearchOrigin is a site the answer came from, as a client is told it.
type RTVISearchOrigin struct {
	// SiteURI is the site's address, when known.
	SiteURI string `json:"site_uri,omitempty"`
	// SiteTitle is the site's title, when known.
	SiteTitle string `json:"site_title,omitempty"`
	// Results are the parts of the answer the site supports.
	Results []RTVISearchResult `json:"results"`
}

// RTVISearchResponseMessageData is the data of a bot-llm-search-response
// message.
type RTVISearchResponseMessageData struct {
	// SearchResult is the bot's answer, grounded in the search.
	SearchResult string `json:"search_result,omitempty"`
	// RenderedContent is the HTML of the search suggestions the provider asks
	// to be shown with a grounded answer, when it gave any.
	RenderedContent string `json:"rendered_content,omitempty"`
	// Origins are the sites the answer came from.
	Origins []RTVISearchOrigin `json:"origins"`
}

// NewRTVIBotLLMSearchResponseMessage builds the bot-llm-search-response message
// reporting f.
func NewRTVIBotLLMSearchResponseMessage(f *LLMSearchResponseFrame) rtvi.Message {
	origins := make([]RTVISearchOrigin, 0, len(f.Origins))
	for _, o := range f.Origins {
		results := make([]RTVISearchResult, 0, len(o.Results))
		for _, r := range o.Results {
			confidence := r.Confidence
			if confidence == nil {
				confidence = []float64{}
			}
			results = append(results, RTVISearchResult{Text: r.Text, Confidence: confidence})
		}
		origins = append(origins, RTVISearchOrigin{SiteURI: o.SiteURI, SiteTitle: o.SiteTitle, Results: results})
	}
	return rtvi.Message{
		Label: rtvi.MessageLabel,
		Type:  TypeBotLLMSearchResponse,
		Data: RTVISearchResponseMessageData{
			SearchResult:    f.SearchResult,
			RenderedContent: f.RenderedContent,
			Origins:         origins,
		},
	}
}

// RTVIObserver is an RTVI observer that also tells the client about the web
// search a Gemini model answered from, in a bot-llm-search-response message.
type RTVIObserver struct {
	*rtvi.Observer

	sink *rtvi.Processor
}

// NewRTVIObserver builds an observer that sends through sink and reports what
// params allows, search responses included.
func NewRTVIObserver(sink *rtvi.Processor, params rtvi.ObserverParams) *RTVIObserver {
	return &RTVIObserver{Observer: rtvi.NewObserverWithParams(sink, params), sink: sink}
}

// OnPushFrame implements processor.Observer: the frames every RTVI observer
// reports, and a search response on each of its pushes.
func (o *RTVIObserver) OnPushFrame(data processor.FramePushed) {
	o.Observer.OnPushFrame(data)
	if f, ok := data.Frame.(*LLMSearchResponseFrame); ok {
		o.sink.Send(NewRTVIBotLLMSearchResponseMessage(f))
	}
}

// NewRTVIProcessor builds an RTVI processor whose observer is an RTVIObserver,
// so a pipeline worker adding RTVI for it reports search responses too.
func NewRTVIProcessor() *rtvi.Processor {
	p := rtvi.NewProcessor()
	p.SetObserverFactory(func(sink *rtvi.Processor, params rtvi.ObserverParams) processor.Observer {
		return NewRTVIObserver(sink, params)
	})
	return p
}
