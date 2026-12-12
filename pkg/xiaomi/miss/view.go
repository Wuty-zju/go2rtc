package miss

import (
	"encoding/json"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type view struct {
	core.Connection
	camera       *camera
	index        int
	done         chan struct{}
	err          error
	running      bool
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
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	v.Medias = mediaTracks(c.lenses[v.index].codec, c.audio)
	return v, nil
}

func (v *view) MarshalJSON() ([]byte, error) {
	v.camera.mu.Lock()
	defer v.camera.mu.Unlock()
	return json.Marshal(&v.Connection)
}

func (v *view) GetTrack(m *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c := v.camera
	c.mu.Lock()
	defer c.mu.Unlock()
	if v.err != nil {
		return nil, v.err
	}
	wait := v.running && codec.IsVideo() && !v.hasVideoTrack()
	r, err := v.Connection.GetTrack(m, codec)
	if wait && err == nil {
		v.awaitPicture()
	}
	return r, err
}

func (v *view) Start() error {
	c := v.camera
	c.mu.Lock()
	if !v.running && v.err == nil && v.hasVideoTrack() {
		v.awaitPicture()
	}
	v.running = true
	c.finishRecovery(1 - v.index)
	c.mu.Unlock()
	select {
	case <-v.done:
		return v.err
	case <-c.done:
		return c.err
	}
}

func (v *view) hasVideoTrack() bool {
	return slices.ContainsFunc(v.Receivers, func(r *core.Receiver) bool { return r.Codec.IsVideo() })
}

// The first selected video track can arrive before or after Start.
func (v *view) awaitPicture() {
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
	defer v.stopSpeaker()
	l := &c.lenses[v.index]
	l.views = slices.DeleteFunc(l.views, func(other *view) bool { return other == v })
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
	}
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

// StopUnusedTracks releases a disconnected microphone while video is still in use.
func (v *view) StopUnusedTracks() {
	v.camera.mu.Lock()
	defer v.camera.mu.Unlock()
	if len(v.Senders) != 0 && !v.Senders[0].HasParent() {
		v.Senders[0].Close()
		v.Senders = nil
		v.stopSpeaker()
	}
}

func (v *view) deliver(name string, p *core.Packet, key bool) bool {
	if !v.running {
		return false
	}
	for _, r := range v.Receivers {
		if r.Codec.Name != name {
			continue
		}
		if v.pictureTimer != nil && r.Codec.IsVideo() {
			if !key {
				return false
			}
			v.pictureTimer.Stop()
			v.pictureTimer = nil
		}
		r.Input(new(*p)) // consumers may rewrite their RTP header
		v.Recv += len(p.Payload)
		return true
	}
	return false
}
