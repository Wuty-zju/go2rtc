package miss

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/transcode"
	"github.com/pion/rtp"
)

func (p *Producer) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	p.tracks.Lock()
	defer p.tracks.Unlock()
	if p.stopped.Load() {
		return fmt.Errorf("miss: producer is stopped")
	}
	if track.Codec.Name != core.CodecPCMA && track.Codec.Name != core.CodecOpus {
		return fmt.Errorf("miss: unsupported speaker codec %s", track.Codec.Name)
	}
	p.Senders = slices.DeleteFunc(p.Senders, func(s *core.Sender) bool { return s.State() == "closed" })
	sender := core.NewSender(media, track.Codec)
	write := func(codec uint32, payload []byte) {
		if err := p.client.WriteAudio(codec, payload); err != nil {
			_ = p.client.Conn.Close()
			return
		}
		p.tracks.Lock()
		p.Send += len(payload)
		p.tracks.Unlock()
	}
	var handle core.HandlerFunc
	sender.Handler = func(pkt *core.Packet) {
		p.speakerMu.Lock()
		defer p.speakerMu.Unlock()
		if p.stopped.Load() || len(pkt.Payload) == 0 {
			return
		}
		idle := time.Since(p.speakerTime) >= time.Second
		if p.speaker != sender && !idle {
			return
		}
		if p.speaker == nil {
			if err := p.client.StartSpeaker(); err != nil {
				_ = p.client.Conn.Close()
				return
			}
		}
		if p.speaker != sender || idle {
			handle = p.client.speakerHandler(track.Codec, write)
			p.speaker = sender
		}
		handle(pkt)
		p.speakerTime = time.Now()
		if p.speakerTimer == nil {
			p.speakerTimer = time.AfterFunc(time.Second, p.stopSpeaker)
		} else {
			p.speakerTimer.Reset(time.Second)
		}
	}
	sender.HandleRTP(track)
	p.Senders = append(p.Senders, sender)
	return nil
}

// Release only the physical speaker; its video and microphone remain in use.
func (p *Producer) stopSpeaker() {
	p.speakerMu.Lock()
	defer p.speakerMu.Unlock()
	if p.stopped.Load() || p.speaker == nil {
		return
	}
	if remaining := time.Until(p.speakerTime.Add(time.Second)); remaining > 0 {
		p.speakerTimer.Reset(remaining)
		return
	}
	if err := p.client.StopSpeaker(); err != nil {
		_ = p.client.Conn.Close()
	}
	p.speaker = nil
}

func (c *Client) speakerHandler(codec *core.Codec, write func(uint32, []byte)) core.HandlerFunc {
	switch codec.Name {
	case core.CodecPCMA:
		var buf []byte

		var convert func([]byte) []byte
		if c.SpeakerCodec() == codecPCM {
			dst := &core.Codec{Name: core.CodecPCML, ClockRate: 8000}
			convert = transcode.Bytes(dst, codec)
		}

		if convert != nil {
			return func(pkt *rtp.Packet) {
				buf = append(buf, convert(pkt.Payload)...)
				const size = 2 * 8000 * 0.040 // 16bit 40ms
				for len(buf) >= size {
					write(codecPCM, buf[:size])
					buf = buf[size:]
				}
			}
		} else {
			return func(pkt *rtp.Packet) {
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
			return func(pkt *rtp.Packet) {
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
			return func(pkt *rtp.Packet) {
				write(codecOPUS, pkt.Payload)
			}
		}
	}

	return nil
}

// The two lenses share one speaker. The camera mutex protects its state,
// but must never be held during a device write.
type speaker struct {
	owner *view
	busy  bool
	timer *time.Timer
	last  time.Time

	due time.Time
	lag time.Duration
	ts  uint32
}

func (v *view) AddTrack(m *core.Media, _ *core.Codec, track *core.Receiver) error {
	c := v.camera
	c.mu.Lock()
	defer c.mu.Unlock()
	if v.err != nil {
		return v.err
	}
	if track.Codec.Name != core.CodecOpus && track.Codec.Name != core.CodecPCMA {
		return errors.New("xiaomi: unsupported speaker codec")
	}
	if len(v.Senders) != 0 {
		if c.speaker.owner == v && v.Senders[0].HasParent() {
			return errors.New("xiaomi: speaker busy")
		}
		v.Senders[0].Close()
	}
	s := core.NewSender(m, track.Codec)
	if c.client.model == "xiaomi.camera.082ac1" && track.Codec.Name == core.CodecOpus {
		opus.Prefer(s, "maxplaybackrate=16000;maxaveragebitrate=16000;stereo=0;cbr=0", "40")
		s.Handler = func(pkt *core.Packet) { v.write(s, codecOPUS, pkt.Payload, pkt) }
	} else {
		s.Handler = c.client.speakerHandler(track.Codec, func(codec uint32, data []byte) { v.write(s, codec, data, nil) })
	}
	previous := v.Senders
	v.Senders = []*core.Sender{s}
	s.WithParent(track)
	// Release a detached Opus sender even if it is still waiting for its first write.
	if len(previous) != 0 && previous[0].Codec.Name == core.CodecOpus {
		v.stopSpeaker()
	}
	s.Start()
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

// Track the 48 kHz RTP clock separately from delay introduced by a read stall.
func (sp *speaker) deadline(pkt *core.Packet) time.Time {
	step := time.Duration(pkt.Timestamp-sp.ts) * time.Second / 48000
	sp.ts = pkt.Timestamp
	sp.due = sp.due.Add(step)

	const gap = 60 * time.Millisecond
	now := time.Now()
	idle := now.Sub(sp.last)
	paused := idle > gap
	// Allow a single 40 ms frame to arrive up to one frame late. A missing
	// 20 ms packet has the same RTP step, so check the frame as well.
	if paused && step == 40*time.Millisecond && idle <= 2*step {
		h := opus.UnmarshalHeader(pkt.Payload)
		paused = h.Frames != 1 || h.FrameSize != step
	}
	const headroom = 20 * time.Millisecond
	if sp.owner == nil || step > 2*gap || sp.due.Add(sp.lag).Sub(now) > gap || paused && step != 20*time.Millisecond {
		sp.due = now.Add(headroom)
		sp.lag = 0
		return sp.due
	}

	if paused {
		sp.lag = max(0, now.Sub(sp.due)+headroom)
	} else if step != 20*time.Millisecond {
		sp.due = sp.due.Add(sp.lag)
		sp.lag = 0
	} else if sp.lag > 0 {
		// Recover one frame per 60 at most. Never consume a frame before it arrives.
		sp.lag = max(0, sp.lag-step/60, now.Sub(sp.due))
	}
	due := sp.due.Add(sp.lag)
	if earliest := sp.last.Add(step / 2); earliest.After(due) {
		return earliest
	}
	return due
}

func (v *view) write(s *core.Sender, codec uint32, b []byte, pkt *core.Packet) {
	c := v.camera
	c.mu.Lock()
	defer c.mu.Unlock()
	sp := &c.speaker
	live := func() bool { return c.err == nil && v.err == nil && s.HasParent() }
	// Never queue another microphone behind a slow command or audio write.
	if len(b) == 0 || sp.busy || (sp.owner != nil && sp.owner != v) || !live() {
		return
	}
	var due time.Time
	if pkt != nil && pkt.Version == 2 {
		due = sp.deadline(pkt)
	}
	if sp.owner == nil {
		sp.owner, sp.busy = v, true
		c.mu.Unlock()
		err := c.client.StartSpeaker()
		c.mu.Lock()
		sp.busy = false
		if err != nil {
			sp.owner = nil
			return
		}
	}
	if wait := time.Until(due); wait > 0 && live() {
		// A pending packet counts as activity while the camera lock is free.
		sp.last = due
		c.mu.Unlock()
		time.Sleep(wait)
		c.mu.Lock()
		if sp.owner != v || len(v.Senders) == 0 || v.Senders[0] != s {
			return
		}
	}
	if !live() {
		v.stopSpeaker()
		return
	}
	sp.busy = true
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
