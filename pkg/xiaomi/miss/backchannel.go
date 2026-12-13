package miss

import (
	"errors"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/transcode"
	"github.com/pion/rtp"
)

func (p *Producer) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	if err := p.client.StartSpeaker(); err != nil {
		return err
	}
	// TODO: check this!!!
	time.Sleep(time.Second)

	sender := p.client.speakerSender(media, track, func(codec uint32, data []byte) {
		p.Send += len(data)
		_ = p.client.WriteAudio(codec, data)
	})
	sender.HandleRTP(track)
	p.Senders = append(p.Senders, sender)
	return nil
}

func (c *Client) speakerSender(media *core.Media, track *core.Receiver, write func(uint32, []byte)) *core.Sender {
	sender := core.NewSender(media, track.Codec)

	switch track.Codec.Name {
	case core.CodecPCMA:
		var buf []byte

		var convert func([]byte) []byte
		if c.SpeakerCodec() == codecPCM {
			dst := &core.Codec{Name: core.CodecPCML, ClockRate: 8000}
			convert = transcode.Bytes(dst, track.Codec)
		}

		if convert != nil {
			sender.Handler = func(pkt *rtp.Packet) {
				buf = append(buf, convert(pkt.Payload)...)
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

// The two lenses share one speaker. The camera mutex protects its state,
// but must never be held during a device write.
type speaker struct {
	owner *view
	busy  bool
	timer *time.Timer
	last  time.Time
}

func (v *view) AddTrack(m *core.Media, _ *core.Codec, track *core.Receiver) error {
	c := v.camera
	c.mu.Lock()
	defer c.mu.Unlock()
	if v.err != nil {
		return v.err
	}
	if len(v.Senders) != 0 {
		if c.speaker.owner == v && v.Senders[0].HasParent() {
			return errors.New("xiaomi: speaker busy")
		}
		v.Senders[0].Close()
	}
	var s *core.Sender
	s = c.client.speakerSender(m, track, func(codec uint32, data []byte) { v.write(s, codec, data) })
	v.Senders = []*core.Sender{s}
	s.WithParent(track).Start()
	return nil
}

// The connection can outlive a video subscription or a microphone.
func (v *view) StopUnusedTracks() {
	v.camera.mu.Lock()
	defer v.camera.mu.Unlock()
	v.managed = true
	v.syncVideo()
	if len(v.Senders) != 0 && !v.Senders[0].HasParent() {
		v.Senders[0].Close()
		v.Senders = nil
		v.stopSpeaker()
	}
}

func (v *view) write(s *core.Sender, codec uint32, b []byte) {
	c := v.camera
	c.mu.Lock()
	defer c.mu.Unlock()
	sp := &c.speaker
	live := func() bool { return c.err == nil && v.err == nil && s.HasParent() }
	if len(b) == 0 || !live() {
		return
	}
	// Never queue another microphone behind a slow command or audio write.
	if sp.busy || sp.owner != nil && sp.owner != v {
		return
	}
	sp.busy = true
	if sp.owner == nil {
		sp.owner = v
		c.mu.Unlock()
		err := c.client.StartSpeaker()
		c.mu.Lock()
		if err != nil {
			sp.owner, sp.busy = nil, false
			return
		}
		// Either the microphone or the view can leave during startup.
		if !live() {
			sp.busy = false
			v.stopSpeaker()
			return
		}
	}

	c.mu.Unlock()
	err := c.client.WriteAudio(codec, b)
	c.mu.Lock()
	sp.busy = false
	if err == nil {
		v.Send += len(b)
	}
	if err != nil || !live() {
		v.stopSpeaker()
		return
	}
	sp.last = time.Now()
	if sp.timer == nil {
		sp.timer = time.AfterFunc(time.Second, func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if sp.owner != nil && time.Since(sp.last) >= time.Second {
				sp.owner.stopSpeaker()
			}
		})
	} else {
		sp.timer.Reset(time.Second)
	}
}

// Called under mu. A pending write releases the speaker itself on return.
func (v *view) stopSpeaker() {
	c := v.camera
	sp := &c.speaker
	if c.err != nil || sp.owner != v || sp.busy {
		return
	}
	if sp.timer != nil {
		sp.timer.Stop()
	}
	sp.owner, sp.busy = nil, true
	c.mu.Unlock()
	_ = c.client.StopSpeaker()
	c.mu.Lock()
	sp.busy = false
}
