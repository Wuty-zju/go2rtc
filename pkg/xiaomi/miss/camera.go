package miss

import (
	"cmp"
	"errors"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h265"
)

// Cameras shares active CS2 sessions for the two lenses of a cloud-authorized 082ac1.
type Cameras struct{ active sync.Map }

type cameraID struct{ account, host, did, key, audio string }

type camera struct {
	pool       *Cameras
	id         cameraID
	open       sync.Mutex // one dial or change of video mode at a time
	mu         sync.Mutex // media and membership after login
	client     *Client
	lenses     [2]lens
	audio      *core.Codec
	splitAudio bool
	opus20     *opus20Clock
	speaker    speaker
	done       chan struct{}
	err        error
}

type lens struct {
	views   []*view
	quality string
	codec   *core.Codec
	ready   chan struct{} // open until both descriptors are available
	retry   bool

	rewound, recovered bool
	last               uint64
	recovery           time.Time // start of the current recovery window
}

// Dial shares only freshly cloud-authorized CS2 cameras.
func (d *Cameras) Dial(u *url.URL) (core.Producer, error) {
	q := u.Query()
	if err := ValidatePtime(q); err != nil {
		return nil, err
	}
	ch, tr := q.Get("channel"), q.Get("transport")
	if q.Get("model") != "xiaomi.camera.082ac1" || q.Get("vendor") != "cs2" ||
		q.Get("subdid") != "" || q.Get("did") == "" ||
		(tr != "" && tr != "tcp" && tr != "udp") || (ch != "" && ch != "0" && ch != "2") {
		return dial(u.Host, q)
	}
	id := cameraID{u.User.String(), u.Host, q.Get("did"), q.Get("device_public"), cmp.Or(q.Get("audio"), "1")}
	i := 0
	if ch == "2" {
		i = 1
	}

	var c *camera
	for {
		entry, ok := d.active.Load(id)
		if !ok {
			entry, _ = d.active.LoadOrStore(id, &camera{pool: d, id: id, done: make(chan struct{})})
		}
		c = entry.(*camera)
		c.open.Lock()
		c.mu.Lock()
		if c.err == nil {
			break
		}
		c.mu.Unlock()
		c.open.Unlock()
		<-c.done
	}

	first := c.client == nil
	if first {
		c.client, c.err = newClient(u.Host, q)
		if c.err != nil {
			d.active.CompareAndDelete(id, c)
			close(c.done)
			c.mu.Unlock()
			c.open.Unlock()
			return nil, c.err
		}
	}
	l := &c.lenses[i]
	quality := c.client.quality(q.Get("subtype"))
	// Match the negotiated transport, even if the first URL didn't specify one.
	if (!first && tr != "" && c.client.Protocol() != "cs2+"+tr) ||
		(l.quality != "" && l.quality != quality) {
		c.mu.Unlock()
		c.open.Unlock()
		return dial(u.Host, q)
	}
	request := l.quality == "" || l.retry
	l.retry = false
	if l.quality == "" {
		l.quality = quality
		l.ready = make(chan struct{})
	}
	v := &view{camera: c, index: i, done: make(chan struct{})}
	v.opus20 = q.Has("ptime")
	if v.opus20 && c.opus20 == nil {
		c.opus20 = new(opus20Clock)
	}
	l.views = append(l.views, v)
	ready := l.ready
	other := &c.lenses[1-i]
	if request && other.hasPlayingVideo() {
		other.recovered = false
		other.recovery = time.Now()
	}
	c.mu.Unlock()

	if request {
		c.start(first)
	}
	c.open.Unlock()
	return v.probe(ready)
}

// A busy reader can keep refreshing the deadline during a blocked VideoStart.
func (c *camera) start(first bool) {
	fail := func(err error) {
		c.mu.Lock()
		c.retire(err, false)
		c.mu.Unlock()
	}
	timer := time.AfterFunc(15*time.Second, func() {
		fail(errors.New("xiaomi: video start timed out"))
	})
	err := c.client.startVideo(c.lenses[0].quality, c.lenses[1].quality, c.id.audio)
	if err != nil {
		fail(err)
	}
	if !timer.Stop() || err != nil {
		<-c.done
	} else if first {
		go c.read()
	}
}

// Called under mu. Keep the retired slot occupied until Close has interrupted any pending write.
func (c *camera) retire(err error, graceful bool) {
	if c.err != nil {
		return
	}
	c.err = err
	stop := graceful && !c.speaker.busy
	go func() {
		if stop {
			_ = c.client.SetDeadline(time.Now().Add(time.Second))
			if c.speaker.owner != nil {
				_ = c.client.StopSpeaker()
			}
			_ = c.client.StopMedia()
		}
		_ = c.client.Close()
		c.pool.active.CompareAndDelete(c.id, c)
		close(c.done)
	}()
}

func (c *camera) read() {
	var audioTS uint32
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.err == nil {
		_ = c.client.SetDeadline(time.Now().Add(10 * time.Second))
		c.mu.Unlock()
		pkt, err := c.client.ReadPacket()
		c.mu.Lock()
		if err != nil {
			c.retire(err, false)
		} else if c.err == nil {
			c.receive(pkt, &audioTS)
		}
	}
}

func (c *camera) receive(p *Packet, audioTS *uint32) {
	// A new viewer can join before the next packet. Check both lenses'
	// subscriptions before routing, even if this packet will be dropped.
	for i := range c.lenses {
		for _, v := range c.lenses[i].views {
			v.syncVideo()
		}
	}
	for i := range c.lenses {
		if c.updateRecovery(i) {
			c.retire(errors.New("xiaomi: original lens stalled on expansion"), false)
			return
		}
	}
	if p.CodecID != codecH264 && p.CodecID != codecH265 {
		if c.audio == nil {
			if codec := p.audioCodec(); codec != nil {
				c.audio = codec
				c.splitAudio = p.supportsOpus20()
				*audioTS = TimeToRTP(uint64(time.Now().UnixMilli()), uint64(codec.ClockRate))
			}
		}
		name, rt := p.rtp(audioTS)
		if name == "" {
			return
		}
		var batch opusBatch
		if name == core.CodecOpus {
			if opus40ms(p.Payload) {
				rt.Timestamp = p.Sequence * timestamp40ms
			}
			if c.opus20 != nil {
				if c.opus20.samples == 0 {
					c.opus20.timestamp = TimeToRTP(uint64(time.Now().UnixMilli()), 48000)
				}
				batch = c.opus20.split(p)
			}
		}
		for i := range c.lenses {
			c.deliver(&c.lenses[i], name, &rt, false, &batch)
		}
		return
	}

	// On 082ac1 only video packets carry the lens in bit 24.
	index := int(p.Flags >> 24 & 1)
	l := &c.lenses[index]
	// Only probing and late keyframes after a timeout need video without a track.
	if l.ready == nil && !l.retry && !slices.ContainsFunc(l.views, func(v *view) bool { return v.interval != 0 }) {
		return
	}
	name, rt := p.rtp(audioTS)
	if l.codec == nil {
		l.codec = p.lensCodec(rt.Payload)
	}
	if l.codec == nil || l.codec.Name != name {
		return
	}
	key := p.CodecID == codecH265 && h265.IsKeyframe(rt.Payload) ||
		p.CodecID == codecH264 && h264.IsKeyframe(rt.Payload)
	if key {
		l.retry = false
	}
	if !l.accept(p.Timestamp, key) || !c.deliver(l, name, &rt, key, nil) {
		return
	}
	if !l.recovery.IsZero() && p.Timestamp > l.last {
		l.recovery = time.Now()
		l.recovered = l.recovered || key
	}
	l.last = p.Timestamp
	if key {
		c.updateRecovery(index)
		c.updateRecovery(1 - index)
	}
}

func (c *camera) deliver(l *lens, name string, pkt *core.Packet, key bool, batch *opusBatch) bool {
	if l.ready != nil && l.codec != nil && (c.audio != nil || c.id.audio == "0") {
		close(l.ready)
		l.ready = nil
	}
	delivered := false
	for _, v := range l.views {
		if !v.running {
			continue
		}
		if v.video != nil && v.video.Codec.Name == name {
			// A viewer may have rejoined while this keyframe was being parsed.
			if key {
				v.syncVideo()
				v.stopWaiting()
			}
			if v.interval == 0 || v.pictureTimer != nil {
				continue
			}
			if !v.managed {
				v.video.Input(new(*pkt))
			} else if !v.video.WriteRTPIfCurrent(new(*pkt), v.interval) {
				continue
			}
		} else if v.opus20 && name == core.CodecOpus {
			for i := range batch.frames {
				frame := batch.frame(*pkt, i)
				if writeRTP(v.Receivers, name, &frame) {
					v.Recv += len(frame.Payload)
					delivered = true
				}
			}
			continue
		} else if !writeRTP(v.Receivers, name, pkt) {
			continue
		}
		v.Recv += len(pkt.Payload)
		delivered = true
	}
	return delivered
}

// Descriptor-only access units are useful to DESCRIBE. A bare IDR alone is not.
func (p *Packet) lensCodec(avcc []byte) *core.Codec {
	codec := p.videoCodec(avcc)
	if codec == nil {
		return nil
	}
	if p.CodecID == codecH265 {
		if v, s, pp := h265.GetParameterSet(codec.FmtpLine); len(v) != 0 && len(s) != 0 && len(pp) != 0 {
			return codec
		}
	} else if s, pp := h264.GetParameterSet(codec.FmtpLine); len(s) != 0 && len(pp) != 0 {
		return codec
	}
	return nil
}

func (l *lens) hasPlayingVideo() bool {
	return slices.ContainsFunc(l.views, func(v *view) bool {
		return v.interval != 0 && v.pictureTimer == nil
	})
}

// Each view selects its own tracks between probe and Start. A DESCRIBE
// alone must not keep the camera stalled once the recovery deadline expires.
func (l *lens) waitingForVideo(selecting bool) bool {
	return slices.ContainsFunc(l.views, func(v *view) bool {
		return v.Medias == nil || v.pictureTimer != nil || selecting && !v.running
	})
}

func (c *camera) updateRecovery(i int) (stalled bool) {
	l := &c.lenses[i]
	if l.recovery.IsZero() {
		return false
	}
	expired := time.Since(l.recovery) > 10*time.Second
	if !l.recovered || c.lenses[1-i].waitingForVideo(!expired) {
		return expired
	}
	l.recovery = time.Time{}
	return false
}

// A second VideoStart can replay an old GOP even after the lens has recovered.
func (l *lens) accept(ms uint64, key bool) bool {
	if l.rewound {
		l.rewound = !key || ms <= l.last
	} else if ms < l.last && (l.recovered || !l.recovery.IsZero()) {
		l.rewound = true
		l.recovered = false
		l.recovery = time.Now()
	}
	return !l.rewound
}
