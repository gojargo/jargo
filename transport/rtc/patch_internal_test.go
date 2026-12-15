package rtc

import (
	"testing"

	"github.com/pion/webrtc/v4"
)

// A browser sends an RFC 8840 end-of-candidates marker per media line: a
// candidate whose candidate string is empty. Pion takes an empty candidate
// string as that marker, so the handler must forward it as one rather than
// fail to parse it or drop it.

const realCandidateSDP = "candidate:0 1 UDP 2121990399 192.168.1.1 35628 typ host"

// patchHandler returns a request handler holding one connection under pc-1,
// and the candidates that reach that connection.
func patchHandler(t *testing.T) (*RequestHandler, *[]webrtc.ICECandidateInit) {
	t.Helper()
	conn, err := NewConnection(WithICEServers())
	if err != nil {
		t.Fatal(err)
	}
	var added []webrtc.ICECandidateInit
	conn.addICECandidate = func(c webrtc.ICECandidateInit) error {
		added = append(added, c)
		return nil
	}
	h := NewRequestHandler(RequestHandlerConfig{})
	t.Cleanup(func() { _ = h.Close() })
	h.mu.Lock()
	h.pcs["pc-1"] = conn
	h.mu.Unlock()
	return h, &added
}

// A single empty marker is forwarded as the end-of-candidates marker, not an
// error.
func TestEmptyCandidateForwardedAsNone(t *testing.T) {
	h, added := patchHandler(t)

	err := h.HandlePatchRequest(PatchRequest{PCID: "pc-1", Candidates: []ICECandidate{
		{Candidate: "", SDPMid: "0", SDPMLineIndex: 0},
	}})
	if err != nil {
		t.Fatalf("patch: %v", err)
	}

	if len(*added) != 1 {
		t.Fatalf("%d candidates added, want 1", len(*added))
	}
	if c := (*added)[0]; c.Candidate != "" {
		t.Errorf("candidate = %q, want the end-of-candidates marker", c.Candidate)
	}
}

// Real candidates are forwarded with their media line and empty markers as the
// end-of-candidates marker, in the batch a browser trickles: real candidates
// followed by a marker for each media line, audio (mid 0), video (mid 1) and
// data (mid 3).
func TestMixedRealAndEmptyCandidatesAcrossMids(t *testing.T) {
	h, added := patchHandler(t)

	err := h.HandlePatchRequest(PatchRequest{PCID: "pc-1", Candidates: []ICECandidate{
		{Candidate: realCandidateSDP, SDPMid: "0", SDPMLineIndex: 0},
		{Candidate: "", SDPMid: "0", SDPMLineIndex: 0},
		{Candidate: realCandidateSDP, SDPMid: "1", SDPMLineIndex: 1},
		{Candidate: "", SDPMid: "1", SDPMLineIndex: 1},
		{Candidate: "", SDPMid: "3", SDPMLineIndex: 3},
	}})
	if err != nil {
		t.Fatalf("patch: %v", err)
	}

	calls := *added
	if len(calls) != 5 {
		t.Fatalf("%d candidates added, want 5", len(calls))
	}
	for _, want := range []struct {
		call  int
		mid   string
		mline uint16
	}{{0, "0", 0}, {2, "1", 1}} {
		c := calls[want.call]
		if c.Candidate == "" {
			t.Errorf("call %d is the end-of-candidates marker, want a real candidate", want.call)
		}
		if c.SDPMid == nil || *c.SDPMid != want.mid {
			t.Errorf("call %d sdpMid = %v, want %q", want.call, c.SDPMid, want.mid)
		}
		if c.SDPMLineIndex == nil || *c.SDPMLineIndex != want.mline {
			t.Errorf("call %d sdpMLineIndex = %v, want %d", want.call, c.SDPMLineIndex, want.mline)
		}
	}
	for _, i := range []int{1, 3, 4} {
		if calls[i].Candidate != "" {
			t.Errorf("call %d candidate = %q, want the end-of-candidates marker", i, calls[i].Candidate)
		}
	}
}
