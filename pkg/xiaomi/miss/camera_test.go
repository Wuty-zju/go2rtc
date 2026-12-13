package miss

import (
	"net"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

func TestLensExpansionRewind(t *testing.T) {
	// On 082ac1 the first lens replayed 656 ms after the second VideoStart.
	// A queued forward keyframe can still precede that replay.
	l := lens{last: 3652, recovered: true}
	for _, frame := range []struct {
		ms        uint64
		key, want bool
	}{
		{3702, true, true},
		{2996, true, false},
		{3752, false, false},
		{3702, true, false},
		{4052, true, true},
		{4102, false, true},
	} {
		if got := l.accept(frame.ms, frame.key); got != frame.want {
			t.Fatalf("timestamp %d: accepted %v, want %v", frame.ms, got, frame.want)
		}
		if frame.want {
			l.last = frame.ms
		}
	}
}

type lensTestConn struct {
	Conn
	writes, closes int
}

func (*lensTestConn) Protocol() string            { return "cs2+tcp" }
func (*lensTestConn) Version() string             { return "test" }
func (*lensTestConn) RemoteAddr() net.Addr        { return &net.TCPAddr{} }
func (*lensTestConn) SetDeadline(time.Time) error { return nil }
func (c *lensTestConn) WriteCommand(uint32, []byte) error {
	c.writes++
	return nil
}
func (c *lensTestConn) Close() error {
	c.closes++
	return nil
}

func TestSharedLensLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Start with an authenticated transport. Both URLs go through the normal dial path.
		var cameras Cameras
		wire := &lensTestConn{}
		id := cameraID{account: "user", host: "camera", did: "1", audio: "0"}
		c := &camera{pool: &cameras, id: id, client: &Client{Conn: wire, key: make([]byte, 32)}, done: make(chan struct{})}
		cameras.active.Store(id, c)

		var audioTS uint32
		frame := Packet{CodecID: codecH265}
		for _, nalu := range []byte{32, 33, 34, 19} { // VPS, SPS, PPS, IDR
			frame.Payload = append(frame.Payload, 0, 0, 1, nalu<<1, 1, 0x80)
		}
		picture := func(lens uint32) {
			c.mu.Lock()
			defer c.mu.Unlock()
			frame.Flags = lens << 24
			frame.Timestamp++
			c.receive(&frame, &audioTS)
		}
		open := func(query string, lens uint32) (core.Producer, *core.Receiver) {
			t.Helper()
			u, err := url.Parse("xiaomi://user@camera?did=1&vendor=cs2&model=xiaomi.camera.082ac1&audio=0" + query)
			if err != nil {
				t.Fatal(err)
			}
			// Deliver the camera's response when Dial waits for the media description.
			time.AfterFunc(time.Millisecond, func() { picture(lens) })
			p, err := cameras.Dial(u)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Stop() })
			m := p.GetMedias()[0]
			track, err := p.GetTrack(m, m.Codecs[0])
			if err != nil {
				t.Fatal(err)
			}
			go p.Start()
			synctest.Wait()
			return p, track
		}

		primary, original := open("", 0)
		picture(0)
		secondary, track := open("&channel=2", 1)
		viewer := func() *core.Sender { return core.NewSender(nil, track.Codec).WithParent(track) }
		first := viewer()
		picture(0) // the original recovers while the secondary is waiting for its first picture
		if original.Packets != 2 {
			t.Fatalf("original lens delivered %d pictures, want 2", original.Packets)
		}
		picture(1)
		for range 2 {
			time.Sleep(6 * time.Second)
			picture(1)
		}
		if track.Packets != 3 {
			t.Fatalf("second lens delivered %d pictures, want 3", track.Packets)
		}
		if err := primary.Stop(); err != nil {
			t.Fatal(err)
		}
		if wire.writes != 2 || wire.closes != 0 {
			t.Fatalf("first stop: %d commands, %d closes; want 2 and 0", wire.writes, wire.closes)
		}

		// Only a gap in subscriptions requires a fresh keyframe. Both
		// replacements use the cached track, with no intervening cleanup.
		key := frame.Payload
		frame.Payload = []byte{0, 0, 1, 2, 1, 0x80}
		next := viewer()
		first.Close()
		picture(1)
		if next.Packets != 1 || track.Packets != 4 {
			t.Fatal("overlapping viewers lost the surviving lens")
		}
		next.Close()

		reopened := viewer()
		defer reopened.Close()
		picture(1)
		if reopened.Packets != 0 {
			t.Fatal("reopened track started with a delta frame")
		}
		frame.Payload = key
		picture(1)
		if reopened.Packets != 1 {
			t.Fatal("missing keyframe after rejoin")
		}
		if err := secondary.Stop(); err != nil {
			t.Fatal(err)
		}
		if _, active := cameras.active.Load(id); wire.closes != 1 || active {
			t.Fatalf("last stop: %d closes, camera registered: %v", wire.closes, active)
		}
	})
}
