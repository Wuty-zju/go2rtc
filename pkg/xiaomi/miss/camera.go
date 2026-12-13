package miss

import (
	"errors"
	"io"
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
	pool    *Cameras
	id      cameraID
	open    sync.Mutex // one dial or change of video mode at a time
	mu      sync.Mutex // media and membership after login
	client  *Client
	lenses  [2]lens
	audio   *core.Codec
	speaker speaker
	done    chan struct{}
	err     error
}

type lens struct {
	views   []*view
	quality string
	codec   *core.Codec
	ready   chan struct{} // open until both descriptors are available
	retry   bool
	// A second VideoStart can return pictures from before the original viewer's last picture.
	guarded, rewound bool
	last             uint64
	recovery         time.Time
	recovered        bool // delivered a forward keyframe since the last expansion or rewind
}

// Dial is the entry for a freshly cloud-authorized MISS camera.
func (d *Cameras) Dial(u *url.URL) (core.Producer, error) {
	q := u.Query()
	ch, tr := q.Get("channel"), q.Get("transport")
	if q.Get("model") != "xiaomi.camera.082ac1" || q.Get("subdid") != "" || q.Get("did") == "" ||
		(tr != "" && tr != "tcp" && tr != "udp") || (ch != "" && ch != "0" && ch != "2") {
		return Dial(u.String())
	}
	audio := q.Get("audio")
	if audio == "" {
		audio = "1"
	}
	id := cameraID{u.User.String(), u.Host, q.Get("did"), q.Get("device_public"), audio}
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
		client, err := NewClient(u.String())
		if err != nil || (client.Protocol() != "cs2+tcp" && client.Protocol() != "cs2+udp") {
			d.active.CompareAndDelete(id, c)
			c.err = io.EOF
			close(c.done)
			c.mu.Unlock()
			c.open.Unlock()
			if err != nil {
				return nil, err
			}
			return dial(client, q)
		}
		c.client = client
	}
	l := &c.lenses[i]
	quality := c.client.quality(q.Get("subtype"))
	// Match the negotiated transport, even if the first URL didn't specify one.
	if (!first && tr != "" && c.client.Protocol() != "cs2+"+tr) ||
		(l.quality != "" && l.quality != quality) {
		c.mu.Unlock()
		c.open.Unlock()
		return Dial(u.String())
	}
	request := l.quality == "" || l.retry
	l.retry = false
	if l.quality == "" {
		l.quality = quality
		l.ready = make(chan struct{})
	}
	v := &view{Connection: c.client.connection(), camera: c, index: i, done: make(chan struct{})}
	l.views = append(l.views, v)
	ready := l.ready
	other := &c.lenses[1-i]
	if request && other.hasPlayingVideo() {
		other.guarded = true
		other.recovered = false
		other.recovery = time.Now().Add(10 * time.Second)
	}
	c.mu.Unlock()

	var err error
	if request {
		err = c.start()
	}
	c.open.Unlock()
	if err != nil {
		return nil, err
	}
	if first {
		go c.read()
	}
	return v.probe(ready)
}

// The open lock serializes VideoStart commands, not media reads or probes.
func (c *camera) start() error {
	fail := func(err error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.retire(err, false)
	}
	// Incoming video refreshes the transport deadline even when a control write is stuck.
	deadline := time.AfterFunc(15*time.Second, func() {
		fail(errors.New("xiaomi: video start timed out"))
	})
	err := c.client.startVideo(c.lenses[0].quality, c.lenses[1].quality, c.id.audio)
	if err != nil {
		fail(err)
	}
	if !deadline.Stop() || err != nil {
		<-c.done
		return c.err
	}
	return nil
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
		name, rt := p.rtp(audioTS)
		if name == "" {
			return
		}
		if c.audio == nil {
			c.audio = p.audioCodec()
		}
		for i := range c.lenses {
			c.deliver(&c.lenses[i], name, &rt, false)
		}
		return
	}

	// On 082ac1 only video packets carry the lens in bit 24.
	index := int(p.Flags >> 24 & 1)
	l := &c.lenses[index]
	// Only probing and late keyframes after a timeout need video without a track.
	if l.ready == nil && !l.retry && !slices.ContainsFunc(l.views, func(v *view) bool { return v.feed != nil }) {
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
	if !l.accept(p.Timestamp, key) || !c.deliver(l, name, &rt, key) {
		return
	}
	if !l.recovery.IsZero() && p.Timestamp > l.last {
		l.recovery = time.Now().Add(10 * time.Second)
		l.recovered = l.recovered || key
	}
	l.last = p.Timestamp
	if key {
		c.updateRecovery(index)
		c.updateRecovery(1 - index)
	}
}

func (c *camera) deliver(l *lens, name string, pkt *core.Packet, key bool) bool {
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
			if v.feed == nil || v.pictureTimer != nil {
				continue
			}
			v.feed.Input(new(*pkt))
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
		return v.feed != nil && v.pictureTimer == nil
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
	expired := time.Now().After(l.recovery)
	if !l.recovered || c.lenses[1-i].waitingForVideo(!expired) {
		return expired
	}
	l.recovered = false
	l.recovery = time.Time{}
	return false
}

// The other lens' keyframe cannot mark the end of an older queued GOP on this lens.
func (l *lens) accept(ms uint64, key bool) bool {
	if l.guarded && !l.rewound && ms < l.last {
		l.rewound = true
		l.recovered = false
		l.recovery = time.Now().Add(10 * time.Second)
	}
	if l.rewound && key && ms > l.last {
		l.rewound = false
	}
	return !l.rewound
}
