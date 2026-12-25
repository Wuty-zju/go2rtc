package opus

import "testing"

func TestJoinFramesVBRLength(t *testing.T) {
	for _, size := range []int{252, 253, 255, 256, 1275} {
		first := make([]byte, 1+size)
		first[0] = 0xfc
		packet := JoinFrames(first, []byte{0xfc, 1})
		if n := int(packet[1]) + 4*int(packet[2]); n != size {
			t.Fatalf("first frame length %d, want %d", n, size)
		}
	}
}
