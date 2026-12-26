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
	opus20       bool
	running      bool
	managed      bool           // once a stream owns the tracks, an empty track is idle
	video        *core.Receiver // cached track
	feed         *core.Receiver // source until the last video sender closes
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
	v.Connection = c.client.connection(c.lenses[v.index].codec, c.audio)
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
	if err == nil && codec.IsVideo() {
		v.video = r
		v.syncVideo()
	}
	return r, err
}

func (v *view) Start() error {
	c := v.camera
	c.mu.Lock()
	v.running = v.err == nil
	v.managed = v.managed || len(v.Senders) != 0
	v.syncVideo()
	c.updateRecovery(1 - v.index)
	c.mu.Unlock()
	select {
	case <-v.done:
		return v.err
	case <-c.done:
		return c.err
	}
}

// A stream can retain its video track for an audio-only consumer. Closing
// the last sender removes the track from its feed, even if a new sender
// attaches before StopUnusedTracks runs.
func (v *view) syncVideo() {
	// A stream may start with just an audio receiver and no cleanup call.
	if !v.managed {
		v.managed = slices.ContainsFunc(v.Receivers, func(r *core.Receiver) bool { return len(r.Senders()) != 0 })
	}
	if v.feed != nil && v.managed && !v.video.HasParent() {
		v.leaveVideo()
	}
	if !v.running || v.video == nil || v.feed != nil {
		return
	}

	feed := v.video
	if v.managed {
		if len(v.video.Senders()) == 0 {
			return
		}
		feed = core.NewReceiver(nil, v.video.Codec)
		v.video.WithParent(&feed.Node)
		// The last sender may have closed just before the link was installed.
		if len(v.video.Senders()) == 0 {
			v.video.Close()
			return
		}
	}
	v.feed = feed
	v.pictureTimer = time.AfterFunc(15*time.Second, func() {
		c := v.camera
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.err == nil && v.feed == feed && v.pictureTimer != nil && (!v.managed || v.video.HasParent()) {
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
	v.running = false
	defer v.stopSpeaker()
	l := &c.lenses[v.index]
	l.views = slices.DeleteFunc(l.views, func(other *view) bool { return other == v })
	v.leaveVideo()
	c.updateRecovery(1 - v.index)
	close(v.done)
	if len(l.views) == 0 && len(c.lenses[1-v.index].views) == 0 {
		c.retire(err, true)
	} else if err != io.EOF && !l.hasPlayingVideo() && !l.waitingForVideo(false) {
		l.retry = true
	}
}

func (v *view) stopWaiting() {
	if v.pictureTimer != nil {
		v.pictureTimer.Stop()
		v.pictureTimer = nil
	}
}

func (v *view) leaveVideo() {
	v.feed = nil
	v.stopWaiting()
	l := &v.camera.lenses[v.index]
	if !l.hasPlayingVideo() {
		l.last = 0
		l.rewound, l.recovered = false, false
		l.recovery = time.Time{}
	}
}

func (v *view) Stop() error {
	v.stop(io.EOF)
	return nil
}

func (v *view) stop(reason error) {
	c := v.camera
	c.mu.Lock()
	v.detach(reason)
	// Close normally walks up to the source. Stop must also detach any
	// remaining senders not already moved by streams on reconnect.
	if v.video != nil && len(v.video.Senders()) != 0 {
		var rest core.Node
		core.MoveNode(&rest, &v.video.Node)
		rest.Close()
	}
	_ = v.Connection.Stop()
	retiring := c.err != nil
	c.mu.Unlock()
	if retiring {
		<-c.done
	}
}
