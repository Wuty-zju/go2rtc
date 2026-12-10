package miss

import (
	"slices"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	"github.com/pion/rtp"
)

func (p *Producer) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	if err := p.client.StartSpeaker(); err != nil {
		return err
	}
	// TODO: check this!!!
	time.Sleep(time.Second)

	sender := p.client.speakerSender(media, track, func(codec uint32, data []byte) { p.Send += len(data); _ = p.client.WriteAudio(codec, data) })
	sender.HandleRTP(track)
	p.Senders = append(p.Senders, sender)
	return nil
}

func (c *Client) speakerSender(media *core.Media, track *core.Receiver, write func(uint32, []byte)) *core.Sender {
	sender := core.NewSender(media, track.Codec)

	switch track.Codec.Name {
	case core.CodecPCMA:
		var buf []byte

		if c.SpeakerCodec() == codecPCM {
			dst := &core.Codec{Name: core.CodecPCML, ClockRate: 8000}
			transcode := pcm.Transcode(dst, track.Codec)

			sender.Handler = func(pkt *rtp.Packet) {
				buf = append(buf, transcode(pkt.Payload)...)
				const size = 2 * 8000 * 0.040 // 16bit 40ms
				for len(buf) >= size {
					write(codecPCM, buf[:size])
					buf = buf[size:]
				}
			}
		} else {
			sender.Handler = func(pkt *rtp.Packet) {
				buf = append(buf, pkt.Payload...)
				const size = 8000 * 0.040 // 8bit 40 ms
				for len(buf) >= size {
					write(codecPCMA, buf[:size])
					buf = buf[size:]
				}
			}
		}
	case core.CodecOpus:
		if c.SpeakerCodec() == codecOPUS {
			var buf []byte
			sender.Handler = func(pkt *rtp.Packet) {
				if buf == nil {
					buf = pkt.Payload
				} else {
					// convert two 20ms to one 40ms
					buf = opus.JoinFrames(buf, pkt.Payload)
					write(codecOPUS, buf)
					buf = nil
				}
			}
		} else {
			sender.Handler = func(pkt *rtp.Packet) {
				write(codecOPUS, pkt.Payload)
			}
		}
	}

	return sender
}

type speaker struct {
	sync.Mutex       // a blocked audio write must never hold the media lock
	owner      *view // read under the speaker mutex or camera.mu, updated under both
	timer      *time.Timer
	last       time.Time
}

func (v *view) write(s *core.Sender, codec uint32, b []byte) {
	if len(b) == 0 {
		return
	}
	c := v.camera
	sp := &c.speaker
	sp.Lock()
	defer sp.Unlock()
	c.mu.Lock()
	owner := sp.owner
	live := c.err == nil && v.err == nil && slices.Contains(v.Senders, s)
	available := owner == nil || owner == v || owner.err != nil
	if !live || !available {
		c.mu.Unlock()
		return
	}
	sp.owner = v
	c.mu.Unlock()
	if owner != v {
		if owner != nil {
			_ = c.client.StopSpeaker()
		}
		err := c.client.StartSpeaker()
		c.mu.Lock()
		if err != nil || c.err != nil {
			sp.owner = nil
			c.mu.Unlock()
			return
		}
		// The view can leave while the speaker is starting.
		departed := v.err != nil
		c.mu.Unlock()
		if departed {
			c.releaseSpeaker()
			return
		}
	}
	err := c.client.WriteAudio(codec, b)
	c.mu.Lock()
	dead, departed := c.err != nil, v.err != nil
	if err == nil {
		v.Send += len(b)
	}
	c.mu.Unlock()
	if dead {
		return
	}
	if err != nil || departed {
		c.releaseSpeaker()
		return
	}
	sp.last = time.Now()
	if sp.timer == nil {
		sp.timer = time.AfterFunc(time.Second, func() {
			sp.Lock()
			defer sp.Unlock()
			c.mu.Lock()
			dead := c.err != nil
			c.mu.Unlock()
			if !dead && sp.owner != nil && time.Since(sp.last) >= time.Second {
				c.releaseSpeaker()
			}
		})
	} else {
		sp.timer.Reset(time.Second)
	}
}

func (c *camera) releaseSpeaker() {
	sp := &c.speaker
	if sp.timer != nil {
		sp.timer.Stop()
	}
	c.mu.Lock()
	sp.owner = nil
	c.mu.Unlock()
	_ = c.client.StopSpeaker()
}
