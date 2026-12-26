package miss

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/crypto"
)

type speakerWire struct {
	Conn
	packets      [][]byte
	sequence     uint32
	starts       int
	stops        int
	fail         bool
	failCommand  uint32
	closed       chan struct{}
	writeStarted chan struct{}
	once         sync.Once
}

func (w *speakerWire) WriteCommand(_ uint32, data []byte) error {
	command, err := crypto.Decode(data, make([]byte, 32))
	if err != nil {
		return err
	}
	cmd := binary.BigEndian.Uint32(command)
	if cmd == w.failCommand {
		return errors.New("speaker command failed")
	}
	switch cmd {
	case cmdSpeakerStartReq:
		w.starts++
	case cmdSpeakerStop:
		w.stops++
	}
	return nil
}
func (w *speakerWire) WritePacket(header, data []byte) error {
	if w.writeStarted != nil {
		close(w.writeStarted)
		<-w.closed
		return net.ErrClosed
	}

	if w.fail {
		return errors.New("speaker write failed")
	}
	w.sequence = binary.LittleEndian.Uint32(header[8:])
	w.packets = append(w.packets, bytes.Clone(data))
	return nil
}
func (*speakerWire) SetDeadline(time.Time) error { return nil }
func (w *speakerWire) Close() error              { w.once.Do(func() { close(w.closed) }); return nil }
func sharedSpeaker(t *testing.T, inputs int) (*Producer, *speakerWire) {
	t.Helper()
	wire := &speakerWire{closed: make(chan struct{})}
	client := &Client{Conn: wire, key: make([]byte, 32), model: "xiaomi.camera.082ac1"}
	codec := &core.Codec{Name: core.CodecPCMA, ClockRate: 8000}
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{codec}}
	p := &Producer{Connection: core.Connection{Transport: client}, client: client}
	t.Cleanup(func() { _ = p.Stop() })
	for range inputs {
		if err := p.AddTrack(media, codec, core.NewReceiver(nil, codec)); err != nil {
			t.Fatal(err)
		}
	}
	return p, wire
}
func TestSharedSpeaker(t *testing.T) {
	p, wire := sharedSpeaker(t, 2)
	p.Senders[0].Handler(&core.Packet{}) // Empty keepalive is not speaker input.
	if wire.starts != 0 {
		t.Fatal("preloading claimed the speaker")
	}
	send := func(input int, value byte, size int) {
		p.Senders[input].Handler(&core.Packet{Payload: bytes.Repeat([]byte{value}, size)})
	}
	// Either lens can speak first; a competing input must not corrupt its frame.
	send(1, 2, 160)
	send(0, 1, 320)
	send(1, 2, 160)
	if len(wire.packets) != 1 || wire.starts != 1 {
		t.Fatal("competing source was not suppressed")
	}
	raw, err := crypto.Decode(wire.packets[0], make([]byte, 32))
	if err != nil || !bytes.Equal(raw, bytes.Repeat([]byte{2}, 320)) {
		t.Fatal("mixed speaker payload", err)
	}
	send(1, 2, 160) // This partial frame must be discarded after inactivity.
	time.Sleep(1100 * time.Millisecond)
	send(0, 1, 320)
	time.Sleep(1100 * time.Millisecond)
	p.speakerMu.Lock()
	stops := wire.stops
	p.speakerMu.Unlock()
	if stops != 2 {
		t.Fatal("idle speaker stop command was not sent", stops)
	}
	send(1, 3, 320)
	if len(wire.packets) != 3 || wire.starts != 3 {
		t.Fatal("idle speaker was not restarted for either input")
	}
	raw, err = crypto.Decode(wire.packets[2], make([]byte, 32))
	if err != nil || !bytes.Equal(raw, bytes.Repeat([]byte{3}, 320)) {
		t.Fatal("stale partial audio was reused", err)
	}
	_ = p.Stop()
	send(0, 4, 320)
	if len(wire.packets) != 3 {
		t.Fatal("stopped producer wrote audio")
	}
}

func TestSharedSpeakerReleasesDetachedInputs(t *testing.T) {
	p, _ := sharedSpeaker(t, 0)
	codec := &core.Codec{Name: core.CodecPCMA, ClockRate: 8000}
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{codec}}
	for range 100 {
		input := core.NewReceiver(nil, codec)
		if err := p.AddTrack(media, codec, input); err != nil {
			t.Fatal(err)
		}
		if len(p.Senders) != 1 {
			t.Fatal("long-lived camera retained detached speaker inputs", len(p.Senders))
		}
		input.Close()
		if p.Senders[0].State() != "closed" {
			t.Fatal("detached input kept its sender worker alive")
		}
		p.Senders[0].Wait()
	}
}

func TestSharedSpeakerIdleReleaseAndResume(t *testing.T) {
	p, wire := sharedSpeaker(t, 2)
	packet := &core.Packet{Payload: bytes.Repeat([]byte{1}, 160)}
	p.Senders[0].Handler(packet)
	accepted := p.speakerTime
	p.Senders[1].Handler(packet)
	p.stopSpeaker() // An old timer must not stop fresh activity.
	if p.speakerTime != accepted || wire.stops != 0 {
		t.Fatal("competing input renewed ownership or stale timer stopped speech")
	}
	p.speakerMu.Lock()
	p.speakerTime = time.Now().Add(-2 * time.Second)
	p.speakerMu.Unlock()
	p.stopSpeaker()
	p.stopSpeaker()
	if wire.stops != 1 {
		t.Fatal("idle release was not one-shot", wire.stops)
	}
	select {
	case <-wire.closed:
		t.Fatal("idle speaker release closed forward media")
	default:
	}
	p.Senders[1].Handler(&core.Packet{Payload: bytes.Repeat([]byte{2}, 320)})
	if wire.starts != 2 || len(wire.packets) != 1 {
		t.Fatal("speaker did not restart with a fresh frame")
	}
	_ = p.Stop()
	p.stopSpeaker()
	if wire.stops != 1 {
		t.Fatal("timer wrote after producer shutdown")
	}
}

func TestSpeakerWriteFailureClosesTransport(t *testing.T) {
	p, wire := sharedSpeaker(t, 1)
	wire.fail = true
	p.Senders[0].Handler(&core.Packet{Payload: make([]byte, 320)})
	select {
	case <-wire.closed:
	default:
		t.Fatal("asynchronous write error left media running")
	}
}

func TestSpeakerIdleReleaseFailureClosesTransport(t *testing.T) {
	p, wire := sharedSpeaker(t, 1)
	p.Senders[0].Handler(&core.Packet{Payload: make([]byte, 320)})
	p.speakerMu.Lock()
	wire.failCommand = cmdSpeakerStop
	p.speakerTime = time.Now().Add(-2 * time.Second)
	p.speakerMu.Unlock()
	p.stopSpeaker()
	select {
	case <-wire.closed:
	default:
		t.Fatal("failed device release left an unknown speaker lease running")
	}
}

func TestSpeakerStopJoinsBlockedWriter(t *testing.T) {
	p, wire := sharedSpeaker(t, 1)
	wire.writeStarted = make(chan struct{})
	p.GetSenderSources()[0].Input(&core.Packet{Payload: make([]byte, 320)})
	select {
	case <-wire.writeStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not start")
	}
	done := make(chan struct{})
	go func() { _ = p.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop deadlocked behind audio write")
	}
	if p.Senders[0].State() != "closed" {
		t.Fatal("writer was not closed")
	}
}

func TestSingleSpeakerActivityLifecycle(t *testing.T) {
	p, wire := sharedSpeaker(t, 0)
	p.client.model = "chuangmi.camera.81ac1"
	codec := &core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{codec}}
	if err := p.AddTrack(media, codec, core.NewReceiver(nil, codec)); err != nil {
		t.Fatal(err)
	}
	if wire.starts != 0 {
		t.Fatal("preloading a single camera claimed the physical speaker")
	}
	send := p.Senders[0].Handler
	send(&core.Packet{})
	if wire.starts != 0 || len(wire.packets) != 0 {
		t.Fatal("empty input claimed or wrote the speaker")
	}
	send(&core.Packet{Payload: []byte{0xf8, 0xff, 0xfe}})
	if wire.starts != 1 || len(wire.packets) != 1 {
		t.Fatal("actual single-camera audio did not start the speaker")
	}
	p.speakerMu.Lock()
	p.speakerTime = time.Now().Add(-2 * time.Second)
	p.speakerMu.Unlock()
	p.stopSpeaker()
	if wire.stops != 1 {
		t.Fatal("idle single-camera speaker was not released")
	}
	send(&core.Packet{Payload: []byte{0xf8, 0xff, 0xfe}})
	if wire.starts != 2 || len(wire.packets) != 2 {
		t.Fatal("single-camera speaker did not restart")
	}
	_ = p.Stop()
	send(&core.Packet{Payload: []byte{0xf8, 0xff, 0xfe}})
	if len(wire.packets) != 2 {
		t.Fatal("stopped single-camera producer wrote audio")
	}
}

func TestSpeakerTakeoverBeforeIdleTimerRuns(t *testing.T) {
	p, wire := sharedSpeaker(t, 2)
	p.Senders[0].Handler(&core.Packet{Payload: bytes.Repeat([]byte{1}, 160)})
	p.speakerMu.Lock()
	p.speakerTimer.Stop()
	p.speakerTime = time.Now().Add(-2 * time.Second)
	p.speakerMu.Unlock()

	p.Senders[1].Handler(&core.Packet{Payload: bytes.Repeat([]byte{2}, 320)})
	p.stopSpeaker() // The delayed callback may still run after takeover.
	if wire.starts != 1 || wire.stops != 0 || len(wire.packets) != 1 {
		t.Fatalf("device got %d starts, %d stops and %d packets", wire.starts, wire.stops, len(wire.packets))
	}
	raw, err := crypto.Decode(wire.packets[0], make([]byte, 32))
	if err != nil || !bytes.Equal(raw, bytes.Repeat([]byte{2}, 320)) {
		t.Fatal("previous speaker audio reached the new input", err)
	}
}

func TestPairedViewsShareSpeaker(t *testing.T) {
	wire := &speakerWire{closed: make(chan struct{})}
	c := &camera{client: &Client{Conn: wire, key: make([]byte, 32)}, pool: new(Cameras), done: make(chan struct{})}
	speaker := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecPCMA, ClockRate: 8000}}}
	var views []*view
	for _, i := range []int{1, 0} {
		v := &view{camera: c, index: i, done: make(chan struct{})}
		c.lenses[i].views = []*view{v}
		if err := v.AddTrack(speaker, speaker.Codecs[0], core.NewReceiver(nil, speaker.Codecs[0])); err != nil {
			t.Fatal(err)
		}
		views = append(views, v)
		t.Cleanup(func() { _ = v.Stop() })
	}

	send := func(i int) {
		views[i].Senders[0].Handler(&core.Packet{Payload: bytes.Repeat([]byte{byte(i + 1)}, 320)})
	}
	if wire.starts != 0 {
		t.Fatal("preload acquired the speaker")
	}
	send(0)
	send(1)
	if wire.starts != 1 || len(wire.packets) != 1 {
		t.Fatal("competing view used the physical speaker")
	}
	_ = views[0].Stop()
	send(1)
	if wire.starts != 2 || wire.stops != 1 || len(wire.packets) != 2 {
		t.Fatal("remaining view did not reacquire the released speaker")
	}
}

func TestOpusLatePacket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			toc        byte
			ticks      uint32
			idle, wait time.Duration
		}{
			{0x50, 1920, 67, 0},   // continuous 40 ms frame arrived late
			{0x50, 1920, 100, 20}, // pause
			{0x50, 3840, 67, 20},  // clock gap
			{0x78, 960, 67, 20},   // 20 ms
			{0x78, 1920, 67, 20},  // missing 20 ms packet
			{0x79, 1920, 67, 20},  // two 20 ms frames
		} {
			start := time.Now()
			sp := speaker{owner: &view{}, last: start, due: start}
			time.Sleep(tc.idle * time.Millisecond)
			p := &core.Packet{Payload: []byte{tc.toc}}
			p.Timestamp = tc.ticks
			if wait := max(time.Until(sp.deadline(p)), 0); wait != tc.wait*time.Millisecond {
				t.Errorf("TOC %#x, step %d, idle %d ms: wait %v", tc.toc, tc.ticks, tc.idle, wait)
			}
		}
	})
}

func TestSpeakerRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		sp := speaker{owner: &view{}, due: start, last: start}
		time.Sleep(100 * time.Millisecond) // RTP continues during a read stall
		for i := 1; i <= 350; i++ {
			p := &core.Packet{Payload: []byte{0x78}}
			p.Timestamp = uint32(i) * 960
			wait := time.Until(sp.deadline(p))
			if wait < 19*time.Millisecond || wait > 20*time.Millisecond {
				t.Fatalf("packet %d: unexpected recovery interval %v", i, wait)
			}
			time.Sleep(wait)
			sp.last = time.Now()
		}
		if elapsed := time.Since(start); elapsed != 7*time.Second {
			t.Fatal("retained delay", elapsed-7*time.Second)
		}
	})
}

func TestViewOpusPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &speakerWire{closed: make(chan struct{})}
		client := &Client{Conn: wire, key: make([]byte, 32), model: "xiaomi.camera.082ac1"}
		c := &camera{client: client, pool: new(Cameras), done: make(chan struct{})}
		v := &view{camera: c, done: make(chan struct{})}
		c.lenses[0].views = []*view{v}
		defer v.Stop()
		codec := &core.Codec{Name: core.CodecOpus, ClockRate: 48000}
		mic := core.NewReceiver(nil, codec)
		if err := v.AddTrack(nil, codec, mic); err != nil {
			t.Fatal(err)
		}
		// Back-to-back input must retain both 20 and 40 ms RTP intervals.
		start := time.Now()
		for i, ts := range []uint32{0, 960, 2880} {
			p := &core.Packet{Payload: []byte{1}}
			p.Version, p.Timestamp = 2, ts
			v.Senders[0].Handler(p)
			if wire.sequence != uint32(i) {
				t.Fatalf("MISS sequence %d, want %d", wire.sequence, i)
			}
			want := time.Duration(20+ts/48) * time.Millisecond
			if got := time.Since(start); got != want || len(wire.packets) != i+1 {
				t.Fatalf("packet %d at %v, want %v", i, got, want)
			}
		}
	})
}

func TestSpeakerOpus(t *testing.T) {
	c := &camera{client: &Client{model: "xiaomi.camera.082ac1"}}
	v := &view{camera: c}
	mic := core.NewReceiver(nil, &core.Codec{Name: core.CodecOpus})
	defer mic.Close()
	finish, other := opus.Offer(mic.Codec), opus.Offer(mic.Codec.Clone())
	if err := v.AddTrack(nil, nil, mic); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if fmtp, ptime := finish(); fmtp == "" || ptime != "40" {
		t.Fatal(fmtp, ptime)
	}
	if fmtp, _ := other(); fmtp != "" {
		t.Fatal("another offer")
	}
}
