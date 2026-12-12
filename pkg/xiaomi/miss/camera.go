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

// Cameras shares active TCP sessions for the two lenses of a cloud-authorized 082ac1.
type Cameras struct{ active sync.Map }

type cameraID struct{ account, host, did, key, audio string }

type camera struct {
	pool    *Cameras
	id      cameraID
	open    sync.Mutex // one dial or change of video mode at a time
	mu      sync.Mutex // media and membership; never held over a device write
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
		(tr != "" && tr != "tcp") || (ch != "" && ch != "0" && ch != "2") {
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
	for {
		entry, _ := d.active.LoadOrStore(id, &camera{pool: d, id: id, done: make(chan struct{})})
		c := entry.(*camera)
		c.open.Lock()
		c.mu.Lock()
		if c.err != nil {
			c.mu.Unlock()
			c.open.Unlock()
			<-c.done
			continue
		}
		first := c.client == nil
		if first {
			client, err := NewClient(u.String())
			if err != nil || client.Protocol() != "cs2+tcp" {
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
		if l.quality != "" && l.quality != quality {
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
		v := &view{Connection: c.client.connection(nil), camera: c, index: i, done: make(chan struct{})}
		v.Transport = nil // only the last view closes the device.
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
			// Incoming video refreshes the transport deadline even when a control write is stuck.
			deadline := time.AfterFunc(15*time.Second, func() {
				c.mu.Lock()
				defer c.mu.Unlock()
				c.retire(errors.New("xiaomi: video start timed out"), false)
			})
			if other.quality == "" {
				err = c.client.StartMedia(ch, quality, audio)
			} else {
				err = c.client.startBoth(c.lenses[0].quality, c.lenses[1].quality, audio)
			}
			if !deadline.Stop() {
				<-c.done
				err = c.err
			}
		}
		if err != nil {
			c.mu.Lock()
			c.retire(err, false)
			c.mu.Unlock()
			c.open.Unlock()
			<-c.done
			return nil, err
		}
		if first {
			go c.read()
		}
		c.open.Unlock()
		return v.probe(ready)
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
	for i := range c.lenses {
		l := &c.lenses[i]
		if !l.recovery.IsZero() && time.Now().After(l.recovery) && !c.finishRecovery(i) {
			c.retire(errors.New("xiaomi: original lens stalled on expansion"), false)
			return
		}
	}
	video := p.CodecID == codecH264 || p.CodecID == codecH265
	index := int(p.Flags >> 24 & 1)
	l := &c.lenses[index]
	// An audio-only view needs no Annex B conversion. Keep probing or watching for a late retry keyframe.
	if video && l.ready == nil && !l.retry && !slices.ContainsFunc(l.views, (*view).hasVideoTrack) {
		return
	}
	name, rt := p.rtp(audioTS)
	if name == "" {
		return
	}
	key := false
	lenses := c.lenses[:]
	if video {
		lenses = lenses[index : index+1]
		if l.codec == nil {
			l.codec = p.lensCodec(rt.Payload)
		}
		if p.CodecID == codecH265 {
			key = h265.IsKeyframe(rt.Payload)
		} else {
			key = h264.IsKeyframe(rt.Payload)
		}
		key = key && l.codec != nil && name == l.codec.Name
		if key {
			l.retry = false
		}
	} else if c.audio == nil {
		c.audio = p.audioCodec()
	}
	for i := range lenses {
		l := &lenses[i]
		if l.ready != nil && l.codec != nil && (c.audio != nil || c.id.audio == "0") {
			close(l.ready)
			l.ready = nil
		}

		if video && !l.accept(p.Timestamp, key) {
			continue
		}
		delivered := false
		for _, v := range l.views {
			if v.deliver(name, &rt, key) {
				delivered = true
			}
		}
		if video && delivered {
			if !l.recovery.IsZero() && p.Timestamp > l.last {
				l.recovery = time.Now().Add(10 * time.Second)
				l.recovered = l.recovered || key
			}
			l.last = p.Timestamp
			if key {
				c.finishRecovery(index)
				c.finishRecovery(1 - index)
			}
		}
	}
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
	for _, v := range l.views {
		if v.running && v.pictureTimer == nil && v.hasVideoTrack() {
			return true
		}
	}
	return false
}

// A pending probe still needs the video description before it can select tracks.
func (l *lens) waitingForVideo() bool {
	for _, v := range l.views {
		if v.Medias == nil || v.pictureTimer != nil {
			return true
		}
	}
	return false
}

func (c *camera) finishRecovery(i int) bool {
	l := &c.lenses[i]
	if !l.recovered || c.lenses[1-i].waitingForVideo() {
		return false
	}
	l.recovered = false
	l.recovery = time.Time{}
	return true
}

// The other lens' keyframe cannot mark the end of an older queued GOP on this lens.
func (l *lens) accept(ms uint64, key bool) bool {
	if !l.guarded {
		return true
	}
	if ms < l.last && !l.rewound {
		l.rewound = true
		l.recovered = false
		l.recovery = time.Now().Add(10 * time.Second)
	}
	if l.rewound && key && ms > l.last {
		l.rewound = false
	}
	return !l.rewound
}
