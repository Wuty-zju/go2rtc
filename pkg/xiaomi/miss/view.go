package miss

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type view struct {
	core.Connection
	camera       *camera
	index        int
	done         chan struct{}
	err          error
	opus20       bool
	running      bool
	hasPicture   bool
	pictureTimer *time.Timer
}

func (v *view) probe(ready <-chan struct{}) (core.Producer, error) {
	c := v.camera
	if ready != nil {
		select {
		case <-ready:
		case <-c.done:
			return nil, c.err
		case <-time.After(15 * time.Second):
			err := errors.New("xiaomi: lens probe timed out")
			v.stop(err)
			return nil, err
		}
	}
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return nil, c.err
	}
	if v.opus20 && !c.splitAudio {
		c.mu.Unlock()
		err := errors.New("xiaomi: ptime requires Opus audio with 20 ms frames")
		v.stop(err)
		return nil, err
	}
	defer c.mu.Unlock()
	v.Medias = mediaTracks(c.lenses[v.index].codec, c.audio)
	return v, nil
}

func (v *view) MarshalJSON() ([]byte, error) {
	v.camera.mu.Lock()
	defer v.camera.mu.Unlock()
	return json.Marshal(&v.Connection)
}

func (v *view) GetSenderSources() []*core.Node {
	v.camera.mu.Lock()
	defer v.camera.mu.Unlock()
	return v.Connection.GetSenderSources()
}

func (v *view) GetTrack(m *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c := v.camera
	c.mu.Lock()
	defer c.mu.Unlock()
	if v.err != nil {
		return nil, v.err
	}
	r, err := v.Connection.GetTrack(m, codec)
	if v.running && err == nil {
		v.awaitPicture(codec)
	}
	return r, err
}

func (v *view) Start() error {
	c := v.camera
	c.mu.Lock()
	v.running = true
	for _, r := range v.Receivers {
		v.awaitPicture(r.Codec)
	}
	c.finishRecovery(1 - v.index)
	c.mu.Unlock()
	select {
	case <-v.done:
		return v.err
	case <-c.done:
		return c.err
	}
}

// Tracks can be attached before or after playback starts.
func (v *view) awaitPicture(codec *core.Codec) {
	if !codec.IsVideo() || v.hasPicture || v.pictureTimer != nil || v.err != nil {
		return
	}
	v.pictureTimer = time.AfterFunc(15*time.Second, func() {
		c := v.camera
		c.mu.Lock()
		defer c.mu.Unlock()
		if v.pictureTimer != nil && c.err == nil {
			v.detach(errors.New("xiaomi: timed out waiting for lens keyframe"))
		}
	})
}

// Leave receiver nodes alive until streams has moved their children on reconnect.
func (v *view) detach(err error) {
	if v.err != nil {
		return
	}
	c := v.camera
	v.err = err
	l := &c.lenses[v.index]
	delete(l.views, v)
	c.finishRecovery(1 - v.index)
	close(v.done)
	if v.pictureTimer != nil {
		v.pictureTimer.Stop()
		v.pictureTimer = nil
	}
	if len(l.views) == 0 && len(c.lenses[1-v.index].views) == 0 {
		c.retire(err, true)
		return
	}
	if l.hasPlayingVideo() {
		return
	}
	l.last = 0
	l.rewound, l.guarded, l.recovered = false, false, false
	l.recovery = time.Time{}
	if err != io.EOF && !l.waitingForVideo() {
		l.retry = true
	}
}

func (v *view) Stop() error { v.stop(io.EOF); return nil }

func (v *view) stop(reason error) {
	c := v.camera
	c.mu.Lock()
	v.detach(reason)
	_ = v.Connection.Stop()
	retiring := c.err != nil
	c.mu.Unlock()
	if retiring {
		<-c.done
	} else if c.speaker.TryLock() {
		if c.speaker.owner == v {
			c.releaseSpeaker()
		}
		c.speaker.Unlock()
	}
}

type speaker struct {
	sync.Mutex // a blocked audio write must never hold the media lock
	owner      *view
	timer      *time.Timer
	last       time.Time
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
		if !c.speaker.TryLock() {
			return errors.New("xiaomi: speaker busy")
		}
		active := c.speaker.owner == v
		c.speaker.Unlock()
		if active {
			return errors.New("xiaomi: speaker busy")
		}
		v.Senders[0].Close()
	}
	s := core.NewSender(m, track.Codec)
	s.Handler = c.client.speakerHandler(track.Codec, func(codec uint32, data []byte) { v.write(s, codec, data) })
	v.Senders = []*core.Sender{s}
	s.HandleRTP(track)
	return nil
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
	live := c.err == nil && v.err == nil && slices.Contains(v.Senders, s)
	abandoned := sp.owner != nil && sp.owner.err != nil
	c.mu.Unlock()
	if !live {
		return
	}
	if abandoned {
		c.releaseSpeaker()
	}
	if sp.owner != nil && sp.owner != v {
		return
	}
	if sp.owner == nil {
		if c.client.StartSpeaker() != nil {
			return
		}
		sp.owner = v
	}
	err := c.client.WriteAudio(codec, b)
	c.mu.Lock()
	dead := c.err != nil
	if err == nil {
		v.Send += len(b)
	}
	c.mu.Unlock()
	if dead {
		return
	}
	if err != nil {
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
	sp.owner = nil
	_ = c.client.WriteCommand(binary.BigEndian.AppendUint32(nil, cmdSpeakerStop))
}

func (v *view) deliver(name string, p *core.Packet, video, key bool) bool {
	if !v.running {
		return false
	}
	for _, r := range v.Receivers {
		if r.Codec.Name != name {
			continue
		}
		if video && v.pictureTimer != nil {
			if !key {
				return false
			}
			v.hasPicture = true
			v.pictureTimer.Stop()
			v.pictureTimer = nil
		}
		pkt := *p // consumers may rewrite their RTP header
		r.WriteRTP(&pkt)
		v.Recv += len(pkt.Payload)
		return true
	}
	return false
}
