package miss

import (
	"net"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

func TestLensExpansionRewind(t *testing.T) {
	// On 082ac1 the first lens replayed 656 ms after the second VideoStart.
	// A queued forward keyframe can still precede that replay.
	l := lens{guarded: true, last: 3652}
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
		if got := l.accept(frame.ms, frame.key, time.Time{}); got != frame.want {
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
			u, err := url.Parse("xiaomi://user@camera?did=1&model=xiaomi.camera.082ac1&audio=0" + query)
			require.NoError(t, err)
			// Deliver the camera's response when Dial waits for the media description.
			time.AfterFunc(time.Millisecond, func() { picture(lens) })
			p, err := cameras.Dial(u)
			require.NoError(t, err)
			t.Cleanup(func() { _ = p.Stop() })
			m := p.GetMedias()[0]
			track, err := p.GetTrack(m, m.Codecs[0])
			require.NoError(t, err)
			go p.Start()
			synctest.Wait()
			return p, track
		}

		primary, original := open("", 0)
		picture(0)
		secondary, track := open("&channel=2", 1)
		picture(0) // the original recovers while the secondary is waiting for its first picture
		require.Equal(t, 2, original.Packets)
		picture(1)
		for range 2 {
			time.Sleep(6 * time.Second)
			picture(1)
		}
		require.Equal(t, 3, track.Packets)
		require.NoError(t, primary.Stop())
		require.Equal(t, 2, wire.writes, "only the two start commands should have been sent")
		require.Zero(t, wire.closes)
		picture(1)
		require.Equal(t, 4, track.Packets)
		require.NoError(t, secondary.Stop())
		require.Equal(t, 1, wire.closes)
		_, active := cameras.active.Load(id)
		require.False(t, active)
	})
}
