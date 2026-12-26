package opus

import (
	"bytes"
	"testing"

	"github.com/pion/rtp"
)

func TestVBRFrameLengths(t *testing.T) {
	for _, n := range []int{251, 252, 253, 255, 256, 1275} {
		a := append([]byte{0xfc}, bytes.Repeat([]byte{1}, n)...)
		b := []byte{0xfc, 2}
		check := func(packet []byte, want ...[]byte) {
			t.Helper()
			frames, err := Split20(packet)
			if err != nil || len(frames) != len(want) {
				t.Fatalf("size %d: got %d frames, %v", n, len(frames), err)
			}
			for i, frame := range frames {
				if !bytes.Equal(frame, want[i]) {
					t.Fatalf("size %d: frame %d changed", n, i)
				}
			}
		}
		check(JoinFrames(a, b), a, b)
		var out []byte
		send := RepackToHAP(60, func(p *rtp.Packet) { out = p.Payload })
		for _, payload := range [][]byte{b, a, b} {
			send(&rtp.Packet{Payload: payload})
		}
		check(out, b, a, b)
	}
}
