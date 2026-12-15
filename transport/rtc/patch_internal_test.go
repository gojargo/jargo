package rtc

import (
	"slices"
	"testing"

	"github.com/pion/webrtc/v4"
)

// Real candidates reach the peer connection and empty end-of-candidates markers
// pass through, in the batch a browser trickles: real candidates followed by a
// marker for each media line, audio (mid 0), video (mid 1) and data (mid 3).
func TestMixedRealAndEmptyCandidatesAcrossMids(t *testing.T) {
	conn := answeredConnection(t)
	h := NewRequestHandler(RequestHandlerConfig{})
	t.Cleanup(func() { _ = h.Close() })
	h.mu.Lock()
	h.pcs[conn.pcID] = conn
	h.mu.Unlock()

	const (
		audioCandidate = "candidate:0 1 UDP 2121990399 203.0.113.1 35628 typ host"
		videoCandidate = "candidate:1 1 UDP 2121990399 203.0.113.2 35629 typ host"
	)
	err := h.HandlePatchRequest(PatchRequest{PCID: conn.pcID, Candidates: []ICECandidate{
		{Candidate: audioCandidate, SDPMid: "0", SDPMLineIndex: 0},
		{Candidate: "", SDPMid: "0", SDPMLineIndex: 0},
		{Candidate: videoCandidate, SDPMid: "1", SDPMLineIndex: 1},
		{Candidate: "", SDPMid: "1", SDPMLineIndex: 1},
		{Candidate: "", SDPMid: "3", SDPMLineIndex: 3},
	}})
	if err != nil {
		t.Fatalf("patch: %v", err)
	}

	var remote []string
	for _, s := range conn.pc.GetStats() {
		if c, ok := s.(webrtc.ICECandidateStats); ok && c.Type == webrtc.StatsTypeRemoteCandidate {
			remote = append(remote, c.IP)
		}
	}
	for _, ip := range []string{"203.0.113.1", "203.0.113.2"} {
		if !slices.Contains(remote, ip) {
			t.Errorf("the candidate on %s did not reach the peer connection: remote candidates %v", ip, remote)
		}
	}
}
