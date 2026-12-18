package gradium

// The Gradium TTS services against a fake Gradium server: the multi-speaker
// service's speakers, markup and word matching, and the model settings both
// services send.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gojargo/jargo/event"
	"github.com/gojargo/jargo/frames"
	"github.com/gojargo/jargo/pipeline"
	"github.com/gojargo/jargo/service/settings"
	"github.com/gojargo/jargo/service/tts"
	ttstext "github.com/gojargo/jargo/text"
	"github.com/gojargo/jargo/workers"
)

// fakeAudio is 80 ms of 48 kHz silence, as the server sends audio.
func fakeAudio() string { return base64.StdEncoding.EncodeToString(make([]byte, 7680)) }

// fakeReplyToken is the tokens the fake server answers a text with.
var fakeReplyToken = regexp.MustCompile(`<[^>]*>|\[\[.*?\]\]|\[[^\[\]]*\]|[^\s\[<]+`)

// fakeConn is one connection to the fake Gradium server.
type fakeConn struct {
	mu      sync.Mutex
	sent    []map[string]any
	closed  bool
	pending map[string][]fakeReply
}

// fakeReply is a text the fake server is to answer, with its speaker.
type fakeReply struct {
	text    string
	speaker int
}

// fakeWord is a word the fake server reports, with the stream that spoke it.
type fakeWord struct {
	stream int
	word   string
}

// fakeGradium is a Gradium TTS server: it records what it is sent, and
// answers like the server. Each text is answered with a word and an audio
// chunk for its request, and each end_of_stream with the request's own
// end_of_stream. With bufferUntilEOS, the answers to a request's texts wait
// for its end_of_stream. With words, the server reports those words instead,
// as stream and word, when the request ends. With failText, the first text is
// answered with an error, and nothing more.
type fakeGradium struct {
	mu             sync.Mutex
	conns          []*fakeConn
	bufferUntilEOS bool
	words          []fakeWord
	failText       bool
}

func newFakeGradium(t *testing.T) (*fakeGradium, string) {
	t.Helper()
	f := &fakeGradium{}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return f, "ws" + strings.TrimPrefix(srv.URL, "http")
}

func (f *fakeGradium) serve(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	conn := &fakeConn{pending: map[string][]fakeReply{}}
	f.mu.Lock()
	f.conns = append(f.conns, conn)
	f.mu.Unlock()
	ctx := r.Context()
	write := func(m map[string]any) {
		b, _ := json.Marshal(m)
		_ = c.Write(ctx, websocket.MessageText, b)
	}
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			conn.mu.Lock()
			conn.closed = true
			conn.mu.Unlock()
			return
		}
		msg := map[string]any{}
		if json.Unmarshal(data, &msg) != nil {
			return
		}
		conn.mu.Lock()
		conn.sent = append(conn.sent, msg)
		conn.mu.Unlock()
		f.answer(conn, msg, write)
	}
}

func (f *fakeGradium) answer(conn *fakeConn, msg map[string]any, write func(map[string]any)) {
	req, _ := msg[keyClientReqID].(string)
	f.mu.Lock()
	buffer, words, fail := f.bufferUntilEOS, slices.Clone(f.words), f.failText
	f.mu.Unlock()
	switch msg[msgType] {
	case msgText:
		if fail {
			write(map[string]any{msgType: msgError, "message": "bad markup", keyClientReqID: req})
			return
		}
		speaker := 0
		if id, ok := msg["speaker_id"].(float64); ok {
			speaker = int(id)
		}
		text, _ := msg[msgText].(string)
		reply := fakeReply{text, speaker}
		switch {
		case words != nil:
		case buffer:
			conn.mu.Lock()
			conn.pending[req] = append(conn.pending[req], reply)
			conn.mu.Unlock()
		default:
			replyToText(req, text, speaker, write)
		}
	case msgEndStream:
		if words != nil {
			for _, w := range words {
				replyWord(req, w.word, w.stream, write)
			}
			write(map[string]any{msgType: msgAudio, msgAudio: fakeAudio(), keyClientReqID: req})
		}
		conn.mu.Lock()
		pending := conn.pending[req]
		delete(conn.pending, req)
		conn.mu.Unlock()
		for _, reply := range pending {
			replyToText(req, reply.text, reply.speaker, write)
		}
		write(map[string]any{msgType: msgEndStream, keyClientReqID: req})
	}
}

// replyToText replies as Gradium does: a word at a time, emotion tags
// unspoken, a backchannel as the other speaker's word, then the text's audio.
func replyToText(req, text string, speaker int, write func(map[string]any)) {
	for _, token := range fakeReplyToken.FindAllString(text, -1) {
		word, stream := token, speaker
		switch {
		case strings.HasPrefix(token, "<"):
			continue
		case strings.HasPrefix(token, "[["):
			word, stream = token[2:len(token)-2], 1-speaker
		case strings.HasPrefix(token, "[") && token != "[laughter]":
			continue
		}
		replyWord(req, word, stream, write)
	}
	write(map[string]any{msgType: msgAudio, msgAudio: fakeAudio(), keyClientReqID: req})
}

func replyWord(req, word string, stream int, write func(map[string]any)) {
	write(map[string]any{msgType: msgText, msgText: word, "start_s": 0.0, "stream_id": stream, keyClientReqID: req})
}

// connections is every connection the server took, in order.
func (f *fakeGradium) connections() []*fakeConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.conns)
}

// ofType is the messages of a type the server was sent, on every connection.
func (f *fakeGradium) ofType(kind string) []map[string]any {
	var out []map[string]any
	for _, c := range f.connections() {
		out = append(out, c.ofType(kind)...)
	}
	return out
}

func (c *fakeConn) ofType(kind string) []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []map[string]any
	for _, m := range c.sent {
		if m[msgType] == kind {
			out = append(out, m)
		}
	}
	return out
}

// speak runs steps through svc, as runTTSPipeline does, with expressive
// conversation on or off, and waits for the service to be done.
func speak(t *testing.T, svc *tts.Base, expressive bool, steps ...any) (down, up []frames.Frame) {
	t.Helper()
	var mu sync.Mutex
	task := pipeline.NewWorker(pipeline.New(svc), pipeline.WorkerConfig{
		Params:                  pipeline.Params{EnableExpressiveConversation: expressive},
		ReachedDownstreamFilter: pipeline.AnyFrame,
		ReachedUpstreamFilter:   pipeline.AnyFrame,
	})
	event.On(&task.Registry, pipeline.EventFrameReachedDownstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		down = append(down, f)
		mu.Unlock()
	})
	event.On(&task.Registry, pipeline.EventFrameReachedUpstream, func(_ context.Context, f frames.Frame) {
		mu.Lock()
		up = append(up, f)
		mu.Unlock()
	})
	done := make(chan error, 1)
	go func() { done <- task.Run(context.Background(), workers.Params{}) }()
	for _, s := range append(steps, 300*time.Millisecond) {
		switch v := s.(type) {
		case time.Duration:
			time.Sleep(v)
		case frames.Frame:
			task.QueueFrame(v)
		default:
			t.Fatalf("cannot run step %T", s)
		}
	}
	task.StopWhenDone()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the pipeline did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(down), slices.Clone(up)
}

// tag is the tag of a speaker, by number: 1 for the first.
func tag(number int) string { return ttstext.SpeakerTag(number - 1) }

// reply is an LLM response made of texts.
func reply(texts ...string) []any {
	steps := []any{frames.NewLLMFullResponseStartFrame()}
	for _, text := range texts {
		steps = append(steps, frames.NewLLMTextFrame(text))
	}
	return append(steps, frames.NewLLMFullResponseEndFrame())
}

// spokenWords is the words the service reported, in order, leaving out a part
// that is only markup, which carries the LLM's text for the context and no
// word.
func spokenWords(fs []frames.Frame) []string {
	var out []string
	for _, f := range framesOf[*frames.TTSTextFrame](fs) {
		if f.TextType == frames.TextTypeWord && f.Text != "" {
			out = append(out, f.Text)
		}
	}
	return out
}

// backchannels is the backchannels the service reported, in order.
func backchannels(fs []frames.Frame) []string {
	var out []string
	for _, f := range framesOf[*frames.TTSTextFrame](fs) {
		if f.TextType == frames.TextTypeBackchannel {
			out = append(out, f.Text)
		}
	}
	return out
}

// contextText is the LLM text the spoken frames carry for the context, joined
// by sep.
func contextText(fs []frames.Frame, sep string) string {
	var parts []string
	for _, f := range framesOf[*frames.TTSTextFrame](fs) {
		if f.AppendToContext {
			parts = append(parts, f.RawText)
		}
	}
	return strings.Join(parts, sep)
}

// sentences is the text of the AggregatedTextFrames pushed, not the frames
// built on them.
func sentences(fs []frames.Frame) []string {
	var out []string
	for _, f := range fs {
		if a, ok := f.(*frames.AggregatedTextFrame); ok {
			out = append(out, a.Text)
		}
	}
	return out
}

// textsSent is the text and speaker of every text message the server got.
func textsSent(f *fakeGradium) [][2]any {
	var out [][2]any
	for _, m := range f.ofType(msgText) {
		out = append(out, [2]any{m[msgText], m["speaker_id"]})
	}
	return out
}

func texts(f *fakeGradium) []string {
	var out []string
	for _, m := range f.ofType(msgText) {
		out = append(out, asString(m[msgText]))
	}
	return out
}

// asString is v, a string decoded from JSON, or "".
func asString(v any) string {
	s, _ := v.(string)
	return s
}

func speakerIDs(f *fakeGradium) []any {
	var out []any
	for _, m := range f.ofType(msgText) {
		out = append(out, m["speaker_id"])
	}
	return out
}

func multiTTS(url string, opts ...func(*MultiSpeakerTTSConfig)) (*tts.Base, *multiSpeakerSynthesizer) {
	cfg := MultiSpeakerTTSConfig{APIKey: "key", URL: url}
	for _, o := range opts {
		o(&cfg)
	}
	return newMultiSpeakerTTS(cfg)
}

func singleSetup(t *testing.T, f *fakeGradium) map[string]any {
	t.Helper()
	setups := f.ofType(msgSetup)
	if len(setups) != 1 {
		t.Fatalf("setups %v, want one", setups)
	}
	return setups[0]
}

// captureLogWarnings collects the warnings logged while run runs.
func captureLogWarnings(run func()) string {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(prev)
	run()
	return buf.String()
}

// The server is asked for one voice per speaker, and for the speakers mixed
// into the single mono stream the pipeline plays.
func TestMultiSetupNamesEveryVoiceAndAsksForOneMixedStream(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url, func(c *MultiSpeakerTTSConfig) {
		c.JSONConfig = `{"temp": 0.5, "separate_output_streams": true}`
		c.Voices = []string{"a", "b", "c"}
	})

	speak(t, svc, false, frames.NewTTSSpeakFrame("Hello."))

	setup := singleSetup(t, f)
	if setup["model_name"] != "tts-multistream" || setup["voice_id"] != "a" {
		t.Errorf("setup %v, want the multi-stream model and the first voice", setup)
	}
	if got := setup["additional_voice_ids"]; !reflect.DeepEqual(got, []any{"b", "c"}) {
		t.Errorf("additional voices %v, want [b c]", got)
	}
	wantConfig := map[string]any{"temp": 0.5, "separate_output_streams": false}
	if got := setup["json_config"]; !reflect.DeepEqual(got, wantConfig) {
		t.Errorf("json_config %v, want the temperature and one mixed stream", got)
	}
}

// Model settings that are set go in json_config, over the same keys passed as
// JSONConfig, and settings left unset are not sent.
func TestModelSettingsAreSentInJSONConfig(t *testing.T) {
	temp := 0.3
	builds := map[string]func(url string) *tts.Base{
		"single": func(url string) *tts.Base {
			b, _ := newTTS(TTSConfig{
				APIKey: "key", URL: url, JSONConfig: `{"temp": 0.9, "extra_key": 1}`,
				Temp: &temp, RewriteRules: "none",
			})
			return b
		},
		"multi": func(url string) *tts.Base {
			b, _ := multiTTS(url, func(c *MultiSpeakerTTSConfig) {
				c.JSONConfig = `{"temp": 0.9, "extra_key": 1}`
				c.Temp = &temp
				c.RewriteRules = "none"
			})
			return b
		},
	}
	for name, build := range builds {
		t.Run(name, func(t *testing.T) {
			f, url := newFakeGradium(t)

			speak(t, build(url), false, frames.NewTTSSpeakFrame("Hello."))

			config, _ := singleSetup(t, f)["json_config"].(map[string]any)
			modelSettings := maps.Clone(config)
			maps.DeleteFunc(modelSettings, func(k string, _ any) bool { return strings.HasPrefix(k, "separate_") })
			want := map[string]any{"temp": 0.3, "rewrite_rules": "none", "extra_key": 1.0}
			if !reflect.DeepEqual(modelSettings, want) {
				t.Errorf("model settings %v, want %v", modelSettings, want)
			}
		})
	}
}

// A model setting changed at runtime is sent with the next request, and isn't
// reported as unsupported.
func TestMultiModelSettingUpdateAppliesToTheNextRequest(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	warnings := captureLogWarnings(func() {
		speak(t, svc, false,
			frames.NewTTSUpdateSettingsFrame(&MultiSpeakerTTSSettings{TurnGap: settings.Set(12)}),
			frames.NewTTSSpeakFrame(tag(1)+"Hello."))
	})

	config, _ := singleSetup(t, f)["json_config"].(map[string]any)
	if config["turn_gap"] != 12.0 {
		t.Errorf("json_config %v, want the turn gap", config)
	}
	if strings.Contains(warnings, "not currently supported") {
		t.Errorf("warned %s", warnings)
	}
}

// Each speaker tag starts a message for that speaker, the speaker carries over
// between sentences, and the whole response is one request, so the model
// voices the speakers together.
func TestMultiTagsPickTheSpeakerOfTheTextThatFollows(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	speak(t, svc, false, reply("Before any tag. "+tag(2)+"Welcome to the show.", " Glad you're here."+tag(1)+"Thanks!")...)

	want := [][2]any{{"Before any tag.", 0.0}, {"Welcome to the show.", 1.0}, {"Glad you're here.", 1.0}, {"Thanks!", 0.0}}
	if got := textsSent(f); !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	requests := map[any]bool{}
	for _, m := range f.ofType(msgText) {
		requests[m[keyClientReqID]] = true
	}
	if len(requests) != 1 {
		t.Errorf("the texts were sent on %d requests, want one", len(requests))
	}
}

// A reaction is sent as Gradium's backchannel; clients are shown the text
// without the speaker tags or the reaction, each word with its speaker, and
// the reaction as text of its own type, with the speaker who says it.
func TestMultiReportsWordsAsSentAndReactionsApart(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	down, _ := speak(t, svc, true, reply(tag(1)+"I tried the robot barista,[[react: oh no]] twice."+tag(2)+"Brave.")...)

	want := []string{"[none] I tried the robot barista, [[oh no]] twice.", "[none] Brave."}
	if got := texts(f); !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	wantSentences := []string{"I tried the robot barista, twice.", "Brave."}
	if got := sentences(down); !slices.Equal(got, wantSentences) {
		t.Errorf("sentences %q, want %q", got, wantSentences)
	}
	var words [][2]string
	for _, w := range framesOf[*frames.TTSTextFrame](down) {
		if w.TextType == frames.TextTypeWord {
			words = append(words, [2]string{w.Text, w.Speaker.Label})
		}
	}
	wantWords := [][2]string{
		{"I", "Speaker 1"},
		{"tried", "Speaker 1"},
		{"the", "Speaker 1"},
		{"robot", "Speaker 1"},
		{"barista,", "Speaker 1"},
		{"twice.", "Speaker 1"},
		{"Brave.", "Speaker 2"},
	}
	if !slices.Equal(words, wantWords) {
		t.Errorf("words %q, want %q", words, wantWords)
	}
	if got, want := contextText(down, " "), "I tried the robot barista,[[react: oh no]] twice. Brave."; got != want {
		t.Errorf("context %q, want %q", got, want)
	}
	var reactions []*frames.TTSTextFrame
	for _, w := range framesOf[*frames.TTSTextFrame](down) {
		if w.TextType == frames.TextTypeBackchannel {
			reactions = append(reactions, w)
		}
	}
	if len(reactions) != 1 || reactions[0].Text != "oh no" || reactions[0].Speaker.Label != "Speaker 2" ||
		reactions[0].AppendToContext {
		t.Errorf("backchannels %+v, want oh no by Speaker 2, kept out of the context", reactions)
	}
}

// With expressive conversation on, the universal tags are sent in Gradium's
// markup, the delivery written again for a new speaker, who starts neutral;
// the context keeps them as the LLM wrote them.
func TestMultiFormatsExpressionTagsInGradiumMarkup(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	down, _ := speak(t, svc, true, reply(
		tag(1)+"<<amused>> I tried it [[laugh]] ^^twice^^.",
		tag(2)+"Brave, <<neutral>> really.")...)

	want := [][2]any{{"[amused] I tried it [laughter] **twice**.", 0.0}, {"[amused] Brave, [none] really.", 1.0}}
	if got := textsSent(f); !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	wantContext := "<<amused>> I tried it [[laugh]] ^^twice^^. Brave, <<neutral>> really."
	if got := contextText(down, " "); got != wantContext {
		t.Errorf("context %q, want %q", got, wantContext)
	}
}

func TestMultiSendsExpressionTagsInGradiumMarkup(t *testing.T) {
	cases := []struct{ text, sent string }{
		{"<<amused>> I tried it [[laugh]] ^^twice^^.", "[amused] I tried it [laughter] **twice**."},
		// Emphasis inside a sentence keeps the space after it.
		{"That is ^^very^^ good news.", "[none] That is **very** good news."},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			f, url := newFakeGradium(t)
			svc, _ := multiTTS(url)

			speak(t, svc, true, reply(tc.text)...)

			if got := texts(f); !slices.Equal(got, []string{tc.sent}) {
				t.Errorf("sent %q, want %q", got, tc.sent)
			}
		})
	}
}

// Markup after a pause goes with the word after it: the word reaches clients
// on time, and the context keeps the LLM's text whole.
func TestMultiTracksTheWordAfterMarkupAfterAPause(t *testing.T) {
	cases := []struct{ text, sent string }{
		{"Wait [[pause 300]] ^^what^^?", `[none] Wait <break time="0.3s"/> **what**?`},
		{"Wait [[pause 300]] [[laugh]] okay.", `[none] Wait <break time="0.3s"/> [laughter] okay.`},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			f, url := newFakeGradium(t)
			svc, _ := multiTTS(url)

			down, _ := speak(t, svc, true, reply(tag(1)+tc.text)...)

			if got := texts(f); len(got) == 0 || got[0] != tc.sent {
				t.Errorf("sent %q, want %q first", got, tc.sent)
			}
			var words []*frames.TTSTextFrame
			for _, w := range framesOf[*frames.TTSTextFrame](down) {
				if w.AppendToContext {
					words = append(words, w)
				}
			}
			fields := strings.Fields(tc.text)
			if len(words) == 0 || words[len(words)-1].Text != strings.ReplaceAll(fields[len(fields)-1], "^^", "") {
				t.Errorf("words %+v, want the last one %q", words, fields[len(fields)-1])
			}
			if got := contextText(down, " "); got != tc.text {
				t.Errorf("context %q, want %q", got, tc.text)
			}
		})
	}
}

// A reaction where a sentence starts, after the delivery the sentence states,
// or alone at the end of a line, leaves word tracking in step: every spoken
// word reaches clients, and the context keeps the LLM's text.
func TestMultiTracksEveryWordAroundReactionsInExpressiveConversation(t *testing.T) {
	f, url := newFakeGradium(t)
	_ = f
	svc, _ := multiTTS(url)
	text := tag(1) + "Fans are passionate, like in Latin America.[[react: Definitely]] Stadiums " +
		"get loud." + tag(2) + "Did you know that?[[react: Really?]]" + tag(1) + "Yeah, more than " +
		"the Olympics."

	down, _ := speak(t, svc, true, reply(text)...)

	want := "Fans are passionate, like in Latin America. Stadiums get loud. " +
		"Did you know that? Yeah, more than the Olympics."
	if got := strings.Join(spokenWords(down), " "); got != want {
		t.Errorf("words %q, want %q", got, want)
	}
	if got := backchannels(down); !slices.Equal(got, []string{"Definitely", "Really?"}) {
		t.Errorf("backchannels %q, want Definitely and Really?", got)
	}
	noSpaces := func(s string) string { return strings.ReplaceAll(s, " ", "") }
	wantContext := noSpaces(ttstext.SpeakerTagPattern.ReplaceAllString(text, ""))
	if got := noSpaces(contextText(down, "")); got != wantContext {
		t.Errorf("context %q, want %q", got, wantContext)
	}
}

// A tag for a speaker with no voice falls back to the first, and a backchannel
// that would open a turn, which fails the session, is dropped.
func TestMultiOutOfRangeSpeakerAndLeadingBackchannel(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	speak(t, svc, false, reply(ttstext.SpeakerTag(5)+"Who? "+tag(2)+"[[yeah]] Me.")...)

	if got, want := textsSent(f), [][2]any{{"Who?", 0.0}, {"Me.", 1.0}}; !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
}

// A sentence that opens with a backchannel, in the middle of a speaker's turn,
// keeps it; only one that opens a turn is dropped.
func TestMultiKeepsABackchannelThatOpensAMessageWithinATurn(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	speak(t, svc, false, reply(tag(2)+"I never told it my name. [[wait what]] I paid with my card."+
		tag(1)+"[[no way]] Really?")...)

	want := [][2]any{{"I never told it my name.", 1.0}, {"[[wait what]] I paid with my card.", 1.0}, {"Really?", 0.0}}
	if got := textsSent(f); !reflect.DeepEqual(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
}

// removalHost records the audio contexts removed.
type removalHost struct {
	tts.AudioContextHost
	mu      sync.Mutex
	removed []string
}

func (h *removalHost) RemoveAudioContext(contextID string) {
	h.mu.Lock()
	h.removed = append(h.removed, contextID)
	h.mu.Unlock()
	h.AudioContextHost.RemoveAudioContext(contextID)
}

func TestServerErrorEndsTheRequest(t *testing.T) {
	f, url := newFakeGradium(t)
	f.failText = true
	svc, s := multiTTS(url)
	host := &removalHost{AudioContextHost: s.host}
	s.host = host

	speak(t, svc, false, frames.NewTTSSpeakFrame(tag(1)+"Hello there."))

	id := asString(singleSetup(t, f)[keyClientReqID])
	host.mu.Lock()
	defer host.mu.Unlock()
	if !slices.Equal(host.removed, []string{id}) {
		t.Errorf("removed %v, want the request's %v", host.removed, id)
	}
}

func TestMultiCleansUpMarkupGradiumRejects(t *testing.T) {
	cases := []struct{ text, sent string }{
		{"Ha [laughter:2] good one.", "Ha [laughter] good one."},
		{"I lost it,[[oh no]] [[really]] twice.", "I lost it,[[oh no]] twice."},
		{"I lost it,[[[amused] ha]] twice.", "I lost it, twice."},
		{"Well [amused:2] fine.", "Well [amused:2] fine."},
		{"Let me see,[[[checking calendar]]] Tuesday.", "Let me see, Tuesday."},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			f, url := newFakeGradium(t)
			svc, _ := multiTTS(url)

			speak(t, svc, false, frames.NewTTSSpeakFrame(tag(1)+tc.text))

			if got := texts(f); !slices.Equal(got, []string{tc.sent}) {
				t.Errorf("sent %q, want %q", got, tc.sent)
			}
		})
	}
}

// Text the LLM made up in three brackets, which fails the session, isn't sent,
// no stray bracket of it either; one in single brackets is sent as the tag it
// reads as, which Gradium ignores.
func TestMultiDropsAStageDirectionInBrackets(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	speak(t, svc, false, reply(tag(1)+"Let me see,[[[checking calendar]]] Tuesday.",
		tag(2)+"Okay, [checking calendar] fine.")...)

	want := []string{"Let me see, Tuesday.", "Okay, [checking calendar] fine."}
	if got := texts(f); !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
}

func TestMultiKeepsAReactionWithSentencePunctuationWhole(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	speak(t, svc, true, reply(tag(2)+"Sure,[[react: oh! really?]] fine.")...)

	if got, want := texts(f), []string{"[none] Sure, [[oh! really?]] fine."}; !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
}

// The server can report a backchannel before the word it follows: it still
// reaches clients, once, and the words of the line all match.
func TestMultiReportsABackchannelHeardAWordEarly(t *testing.T) {
	f, url := newFakeGradium(t)
	f.words = []fakeWord{
		{1, "I"},
		{1, "never"},
		{1, "told"},
		{1, "it"},
		{1, "my"},
		{0, "wait what"},
		{1, "name."},
		{1, "I"},
		{1, "paid."},
	}
	svc, _ := multiTTS(url)

	down, _ := speak(t, svc, true, reply(tag(2)+"I never told it my name.[[react: wait what]] I paid.")...)

	want := []string{"I", "never", "told", "it", "my", "name.", "I", "paid."}
	if got := spokenWords(down); !slices.Equal(got, want) {
		t.Errorf("words %q, want %q", got, want)
	}
	if got := backchannels(down); !slices.Equal(got, []string{"wait what"}) {
		t.Errorf("backchannels %q, want wait what once", got)
	}
}

// A reaction at the end of a line, behind the delivery its sentence states,
// heard a word early as Gradium reports it: the next speaker's first word is
// still matched as a word, not taken for the backchannel.
func TestMultiTellsABackchannelFromTheNextSpeakersWordByItsWords(t *testing.T) {
	f, url := newFakeGradium(t)
	// The order Gradium reported a reaction at the end of a line in.
	f.words = []fakeWord{
		{1, "Did"},
		{1, "you"},
		{1, "know"},
		{0, "Really?"},
		{1, "that?"},
		{0, "Yeah,"},
		{0, "even"},
		{0, "more."},
	}
	svc, _ := multiTTS(url)

	down, _ := speak(t, svc, true, reply(tag(2)+"Did you know that?[[react: Really?]]"+tag(1)+"Yeah, even more.")...)

	want := []string{"Did", "you", "know", "that?", "Yeah,", "even", "more."}
	if got := spokenWords(down); !slices.Equal(got, want) {
		t.Errorf("words %q, want %q", got, want)
	}
	if got := backchannels(down); !slices.Equal(got, []string{"Really?"}) {
		t.Errorf("backchannels %q, want Really?", got)
	}
}

// Gradium can't cancel a request, and one left open holds one of the model's
// few sessions, so an interrupted request is ended by closing its connection,
// and the next reply is sent on a new one.
func TestMultiInterruptionEndsTheRequestByReconnecting(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := multiTTS(url)

	steps := []any{
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame(tag(1) + "Let me tell you a story. It"),
		100 * time.Millisecond,
		frames.NewInterruptionFrame(),
	}
	speak(t, svc, false, append(steps, reply(tag(2)+"Go ahead.")...)...)

	conns := f.connections()
	if len(conns) < 2 {
		t.Fatalf("%d connections, want a second one after the interruption", len(conns))
	}
	first, second := conns[0], conns[1]
	var sentFirst, sentSecond []string
	for _, m := range first.ofType(msgText) {
		sentFirst = append(sentFirst, asString(m[msgText]))
	}
	for _, m := range second.ofType(msgText) {
		sentSecond = append(sentSecond, asString(m[msgText]))
	}
	if !slices.Equal(sentFirst, []string{"Let me tell you a story."}) {
		t.Errorf("first connection got %q", sentFirst)
	}
	first.mu.Lock()
	closed := first.closed
	first.mu.Unlock()
	if !closed {
		t.Error("the first connection is still open")
	}
	if !slices.Equal(sentSecond, []string{"Go ahead."}) {
		t.Errorf("second connection got %q", sentSecond)
	}
}

func TestMultiRejectsAnEmptyVoiceList(t *testing.T) {
	err := MultiSpeakerTTSConfig{APIKey: "key", Voices: []string{}}.Validate()
	if err == nil || !strings.Contains(err.Error(), "at least one voice") {
		t.Errorf("Validate() = %v, want an error about the voices", err)
	}
}

// A new voice list applies from the next request.
func TestMultiVoicesUpdateWaitsForTheNextRequest(t *testing.T) {
	f, url := newFakeGradium(t)
	f.bufferUntilEOS = true
	svc, _ := multiTTS(url, func(c *MultiSpeakerTTSConfig) { c.Voices = []string{"first", "second"} })

	speak(t, svc, false,
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame(tag(1)+"Welcome to the show."),
		frames.NewLLMTextFrame(" "+tag(2)+"Thanks."),
		frames.NewLLMFullResponseEndFrame(),
		frames.NewTTSUpdateSettingsFrame(&MultiSpeakerTTSSettings{Voices: settings.Set([]string{"a", "b", "c"})}),
		frames.NewTTSSpeakFrame(tag(3)+"Hello."))

	setups := f.ofType(msgSetup)
	if len(setups) != 2 {
		t.Fatalf("setups %v, want two", setups)
	}
	if got := setups[0]["additional_voice_ids"]; !reflect.DeepEqual(got, []any{"second"}) {
		t.Errorf("first request's other voices %v, want [second]", got)
	}
	if got := setups[1]["additional_voice_ids"]; !reflect.DeepEqual(got, []any{"b", "c"}) {
		t.Errorf("second request's other voices %v, want [b c]", got)
	}
	if got := speakerIDs(f); !reflect.DeepEqual(got, []any{0.0, 1.0, 2.0}) {
		t.Errorf("speakers %v, want [0 1 2]", got)
	}
}

// A new voice list changes the speakers, and the LLM is told, even of none.
func TestMultiVoicesUpdateTellsTheLLMTheNewSpeakers(t *testing.T) {
	cases := []struct {
		voices   []string
		speakers []string
	}{
		{[]string{"a", "b", "c"}, []string{"Ana", "Bo", "Speaker 3"}},
		{[]string{"a"}, nil},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.voices, ","), func(t *testing.T) {
			_, url := newFakeGradium(t)
			svc, _ := multiTTS(url, func(c *MultiSpeakerTTSConfig) {
				c.SpeakerNames = []string{"Ana", "Bo"}
				c.Voices = []string{"first", "second"}
			})

			_, up := speak(t, svc, false,
				frames.NewTTSUpdateSettingsFrame(&MultiSpeakerTTSSettings{Voices: settings.Set(tc.voices)}))

			var broadcast [][]string
			for _, md := range framesOf[*frames.TTSMetadataFrame](up) {
				broadcast = append(broadcast, md.Speakers)
			}
			if want := [][]string{{"Ana", "Bo"}, tc.speakers}; !reflect.DeepEqual(broadcast, want) {
				t.Errorf("speakers broadcast %v, want %v", broadcast, want)
			}
		})
	}
}

// The model and voice settings both reach the server.
func TestSingleSetupAsksForTheConfiguredModelAndVoice(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := newTTS(TTSConfig{APIKey: "key", URL: url, Model: "m-1", VoiceID: "v-1"})

	speak(t, svc, false, reply("Hello there.")...)

	setup := singleSetup(t, f)
	if setup["model_name"] != "m-1" || setup["voice_id"] != "v-1" {
		t.Errorf("setup %v, want the model and voice configured", setup)
	}
	if _, ok := f.ofType(msgText)[0]["speaker_id"]; ok {
		t.Error("a single-speaker text names a speaker")
	}
}

// A model change leaves the current request on the original connection.
func TestSingleModelUpdateWaitsForTheNextRequest(t *testing.T) {
	f, url := newFakeGradium(t)
	f.bufferUntilEOS = true
	svc, _ := newTTS(TTSConfig{APIKey: "key", URL: url})
	update := &TTSSettings{}
	update.Model = settings.Set("other-model")

	down, _ := speak(t, svc, false,
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMTextFrame("This is the first sentence. This is"),
		frames.NewTTSUpdateSettingsFrame(update),
		frames.NewLLMTextFrame(" the second sentence."),
		frames.NewLLMFullResponseEndFrame(),
		frames.NewTTSSpeakFrame("This is the next request."))

	if n := len(f.connections()); n != 1 {
		t.Errorf("%d connections, want one", n)
	}
	setups := f.ofType(msgSetup)
	if len(setups) != 2 || setups[0]["model_name"] != "default" || setups[1]["model_name"] != "other-model" {
		t.Fatalf("setups %v, want the default model then the new one", setups)
	}
	var contexts []string
	for _, a := range framesOf[*frames.TTSAudioRawFrame](down) {
		contexts = append(contexts, a.ContextID)
	}
	first, second := asString(setups[0][keyClientReqID]), asString(setups[1][keyClientReqID])
	if want := []string{first, first, second}; !slices.Equal(contexts, want) {
		t.Errorf("audio of contexts %q, want %q", contexts, want)
	}
}

func TestSingleSetupSelectsTheDefaultModel(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := newTTS(TTSConfig{APIKey: "key", URL: url})

	speak(t, svc, false, frames.NewTTSSpeakFrame("Hello."))

	if got := singleSetup(t, f)["model_name"]; got != "default" {
		t.Errorf("model_name %v, want default", got)
	}
}

func TestSingleModelUpdateIsNotReportedAsUnsupported(t *testing.T) {
	f, url := newFakeGradium(t)
	svc, _ := newTTS(TTSConfig{APIKey: "key", URL: url})
	update := &TTSSettings{}
	update.Model = settings.Set("other-model")

	warnings := captureLogWarnings(func() {
		speak(t, svc, false, frames.NewTTSUpdateSettingsFrame(update), frames.NewTTSSpeakFrame("Hello."))
	})

	if got := singleSetup(t, f)["model_name"]; got != "other-model" {
		t.Errorf("model_name %v, want other-model", got)
	}
	if strings.Contains(warnings, "not currently supported") {
		t.Errorf("warned %s", warnings)
	}
}

// A speaker is checked against the request's own voices, so a voice list
// changed mid-request can't send a speaker the request has no voice for.
func TestMultiSpeakerRangeFollowsTheVoicesTheRequestOpenedWith(t *testing.T) {
	f, url := newFakeGradium(t)
	f.bufferUntilEOS = true
	svc, _ := multiTTS(url)

	speak(t, svc, false,
		frames.NewLLMFullResponseStartFrame(),
		// The word after the first sentence sends it before the update.
		frames.NewLLMTextFrame(tag(2)+"Hi. Then"),
		frames.NewTTSUpdateSettingsFrame(&MultiSpeakerTTSSettings{Voices: settings.Set([]string{"a", "b", "c"})}),
		frames.NewLLMTextFrame(" more."+tag(3)+"Hello."),
		frames.NewLLMFullResponseEndFrame())

	if got := speakerIDs(f); !reflect.DeepEqual(got, []any{1.0, 1.0, 0.0}) {
		t.Errorf("speakers %v, want [1 1 0]", got)
	}
}

// The service's speakers are its speaker names, one for each voice, so the LLM
// is taught to tag its lines with them.
func TestMultiDeclaresASpeakerForEachVoice(t *testing.T) {
	named, namedSyn := multiTTS("", func(c *MultiSpeakerTTSConfig) { c.SpeakerNames = []string{"Harper", "Nolan"} })
	_, unnamed := multiTTS("")
	_, oneVoice := multiTTS("", func(c *MultiSpeakerTTSConfig) { c.Voices = []string{"a"} })

	if got := namedSyn.Speakers(); !slices.Equal(got, []string{"Harper", "Nolan"}) {
		t.Errorf("named speakers %q", got)
	}
	if got := unnamed.Speakers(); !slices.Equal(got, []string{"Speaker 1", "Speaker 2"}) {
		t.Errorf("unnamed speakers %q", got)
	}
	if got := oneVoice.Speakers(); got != nil {
		t.Errorf("one voice's speakers %q, want none", got)
	}
	// With one voice, no other speaker can react.
	if !namedSyn.ExpressionAdapter().Capabilities().Reactions || oneVoice.ExpressionAdapter().Capabilities().Reactions {
		t.Error("reactions offered wrong")
	}
	md, ok := named.ServiceMetadataFrame().(*frames.TTSMetadataFrame)
	if !ok || !slices.Equal(md.Speakers, []string{"Harper", "Nolan"}) {
		t.Errorf("metadata %+v, want the speakers", named.ServiceMetadataFrame())
	}
}
