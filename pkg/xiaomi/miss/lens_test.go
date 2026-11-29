package miss

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

func TestLensFirstPictureAndRewind(t *testing.T) {
	m := &mux{lenses: &dualLens{}, startedMask: 3}
	m.lenses.video[0].codec = &core.Codec{Name: core.CodecH265}
	s := &muxClient{mux: m, video: &lensPlayback{state: lensWaiting}, deadlineCh: make(chan struct{})}
	m.clients = []*muxClient{s}
	// The 082ac1 replayed 656 ms on the original lens after a second VideoStart.
	for _, frame := range []struct {
		ms   uint64
		nalu byte
		want bool
	}{
		{3602, 1, false}, {3652, 19, true}, {3702, 19, true},
		{2996, 19, false}, {3752, 1, false}, {3702, 19, false},
		{4052, 19, true}, {4102, 1, true},
	} {
		pkt := &Packet{CodecID: codecH265, Timestamp: frame.ms}
		if s.acceptPicture(pkt, []byte{0, 0, 0, 2, frame.nalu << 1, 1}) != frame.want {
			t.Fatalf("timestamp %d NAL type %d: want delivery %t", frame.ms, frame.nalu, frame.want)
		}
	}
}
