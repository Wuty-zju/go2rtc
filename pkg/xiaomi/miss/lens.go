package miss

import (
	"errors"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h264/annexb"
	"github.com/AlexxIT/go2rtc/pkg/h265"
)

const model082ac1 = "xiaomi.camera.082ac1"

// Only descriptions are shared. Each logical client joins at its next live keyframe.
type dualLens struct {
	video [2]lens
	audio *core.Codec
}

type lens struct {
	codec     *core.Codec
	retry     bool
	last      uint64 // highest device timestamp delivered to a playing track
	recovery  time.Time
	recovered bool
}

const (
	lensProbing = iota
	lensIdle
	lensRunning // playback started without a video track
	lensWaiting
	lensPlaying
)

// Playback state is protected by mux.mu. last is the time handed to this video track.
type lensPlayback struct {
	tracks   sync.Mutex // this Producer's receivers and delivery; independent of the device reader
	receiver *core.Receiver
	managed  bool // Stream calls StopUnusedTracks after matching or removing consumers
	state    int
	last     uint64
	rewound  bool
}

func (c *Client) lensSubscription() *muxClient {
	if c != nil && c.sub != nil && c.sub.video != nil {
		return c.sub
	}
	return nil
}

// probe uses the normal Client read and deadline. Only codec descriptions survive
// the probe: PLAY must begin at a live keyframe with its full sequence of pictures.
func (s *muxClient) probeCodecs() (video, audio *core.Codec) {
	m := s.mux
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || s.isClosed() {
		return nil, nil
	}
	video = m.lenses.video[s.channel].codec
	if s.audio {
		audio = m.lenses.audio
	}
	if video != nil && (!s.audio || audio != nil) {
		s.video.state = lensIdle
		for len(s.packets) != 0 {
			<-s.packets
		}
	}
	return
}

func (m *mux) observeLens(ch uint8, pkt *Packet, video bool) error {
	l := m.lenses
	for i := range l.video {
		if d := l.video[i].recovery; !d.IsZero() && !time.Now().Before(d) {
			m.finishRecovery(uint8(i)) // DESCRIBE may have ended without requesting video
			if !l.video[i].recovery.IsZero() {
				return errors.New("xiaomi: original lens stalled on expansion")
			}
		}
	}
	lens := &l.video[ch]
	if video {
		if lens.codec == nil {
			codec := pkt.videoCodec()
			if !completeVideo(codec) {
				return nil
			}
			lens.codec = codec
		}
		if lens.retry && pkt.keyframe(lens.codec, annexb.EncodeToAVCC(pkt.Payload)) {
			lens.retry = false
		}
	} else if l.audio == nil {
		l.audio = pkt.audioCodec()
	}
	return nil
}

func completeVideo(c *core.Codec) bool {
	if c == nil {
		return false
	}
	if c.Name == core.CodecH265 {
		v, s, p := h265.GetParameterSet(c.FmtpLine)
		return len(v) != 0 && len(s) != 0 && len(p) != 0
	}
	s, p := h264.GetParameterSet(c.FmtpLine)
	return len(s) != 0 && len(p) != 0
}

func (p *Packet) keyframe(c *core.Codec, avcc []byte) bool {
	if len(avcc) <= 4 {
		return false
	}
	if p.CodecID == codecH265 {
		return c.Name == core.CodecH265 && h265.IsKeyframe(avcc)
	}
	return c.Name == core.CodecH264 && h264.IsKeyframe(avcc)
}

func (s *muxClient) awaitPicture() {
	if s.video.state == lensRunning {
		s.video.state = lensWaiting
		_ = s.setDeadline(time.Now().Add(15 * time.Second))
	}
}

func (s *muxClient) updateVideoDemand() {
	v := s.video
	if !v.managed || v.receiver == nil || v.state < lensRunning {
		return
	}
	if len(v.receiver.Senders()) != 0 {
		s.awaitPicture()
		return
	}
	if v.state >= lensWaiting {
		v.state = lensRunning
		v.last, v.rewound = 0, false
		_ = s.setDeadline(time.Time{})
		if _, playing := s.mux.videoDemand(s.channel); !playing {
			l := &s.mux.lenses.video[s.channel]
			l.last, l.recovered, l.recovery = 0, false, time.Time{}
		}
		s.mux.finishRecovery(s.channel ^ 1)
	}
}

func (m *mux) videoDemand(ch uint8) (waiting, playing bool) {
	for _, c := range m.clients {
		v := c.video
		if c.channel != ch || v == nil {
			continue
		}
		if v.managed && v.receiver != nil && v.state >= lensRunning && len(v.receiver.Senders()) == 0 {
			continue
		}
		switch v.state {
		case lensProbing, lensWaiting:
			waiting = true
		case lensPlaying:
			playing = true
		}
	}
	return
}

func (m *mux) finishRecovery(ch uint8) {
	l := &m.lenses.video[ch]
	if !l.recovered {
		return
	}
	if waiting, _ := m.videoDemand(ch ^ 1); waiting {
		return
	}
	l.recovery = time.Time{}
	l.recovered = false
}

func (s *muxClient) acceptPicture(pkt *Packet, avcc []byte) bool {
	s.mux.mu.Lock()
	defer s.mux.mu.Unlock()
	v := s.video
	if v.state < lensWaiting {
		return false
	}
	l := &s.mux.lenses.video[s.channel]
	// A second VideoStart can replay pictures even after a forward keyframe.
	if v.state == lensPlaying && s.mux.startedMask == 3 && pkt.Timestamp < v.last && !v.rewound {
		v.rewound = true
		if v.last == l.last { // a lagging subscriber cannot rearm the whole camera
			l.recovered = false
			l.recovery = time.Now().Add(10 * time.Second)
		}
	}
	if v.state == lensWaiting || v.rewound || !l.recovery.IsZero() {
		key := pkt.keyframe(l.codec, avcc)
		if (v.state == lensWaiting && !key) || (v.rewound && (!key || pkt.Timestamp <= v.last)) {
			return false
		}
		if v.state == lensWaiting {
			v.state = lensPlaying
			_ = s.setDeadline(time.Time{})
			s.mux.finishRecovery(s.channel ^ 1)
		}
		v.rewound = false
		if !l.recovery.IsZero() && pkt.Timestamp > l.last {
			l.recovery = time.Now().Add(10 * time.Second)
			if key {
				l.recovered = true
				s.mux.finishRecovery(s.channel)
			}
		}
	}
	v.last = pkt.Timestamp
	l.last = max(l.last, pkt.Timestamp)
	return true
}
