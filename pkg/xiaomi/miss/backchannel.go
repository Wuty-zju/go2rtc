package miss

import (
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
