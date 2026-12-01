package miss

import (
	"fmt"
	"net/url"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/opus"
)

// ValidatePtime runs before cloud discovery as well as direct MISS dialing.
func ValidatePtime(q url.Values) error {
	if q.Has("ptime") && (len(q["ptime"]) != 1 || q.Get("ptime") != "20" || q.Get("audio") == "0") {
		return fmt.Errorf("xiaomi: ptime requires ptime=20 and enabled Opus audio")
	}
	return nil
}

func (p *Packet) supportsOpus20() bool {
	if p.CodecID != codecOPUS {
		return false
	}
	_, err := opus.Split20(p.Payload)
	return err == nil
}

// One device packet may carry multiple 20 ms coded frames. A damaged packet
// or a gap in the source counter must leave a gap in the output timeline.
type opus20Clock struct {
	timestamp uint32
	sequence  uint16
	source    uint32
	samples   uint32
}

type opusBatch struct {
	timestamp uint32
	sequence  uint16
	frames    [][]byte
}

func (c *opus20Clock) split(p *Packet) opusBatch {
	if c.samples == 0 {
		c.samples = timestamp40ms
		c.source = p.Sequence
	} else if delta := p.Sequence - c.source; delta > 0 && delta < 1<<31 {
		missing := delta - 1
		c.timestamp += missing * c.samples
		c.sequence += uint16(missing * (c.samples / 960))
		c.source = p.Sequence
	}
	frames, err := opus.Split20(p.Payload)
	batch := opusBatch{timestamp: c.timestamp, sequence: c.sequence, frames: frames}
	if err == nil {
		c.samples = uint32(len(frames)) * 960
	}
	c.timestamp += c.samples
	c.sequence += uint16(c.samples / 960)
	return batch
}

func (b opusBatch) frame(base core.Packet, i int) core.Packet {
	base.Timestamp = b.timestamp + uint32(i)*960
	base.SequenceNumber = b.sequence + uint16(i)
	base.Payload = b.frames[i]
	return base
}

// The device counter is a 40 ms clock only for the native 082ac1 mode.
func opus40ms(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	h := opus.UnmarshalHeader(payload)
	frames := h.Frames
	if payload[0]&3 == 3 {
		if len(payload) < 2 {
			return false
		}
		frames = payload[1] & 63
	}
	return time.Duration(frames)*h.FrameSize == 40*time.Millisecond
}
