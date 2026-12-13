package miss

import (
	"encoding/binary"
	"encoding/json"
	"maps"
	"net/url"
	"strconv"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/xiaomi/crypto"
)

type startCommand struct {
	Conn
	payload []byte
}

func (w *startCommand) WriteCommand(_ uint32, b []byte) error { w.payload = b; return nil }

func TestDialErrorReturnsNilProducer(t *testing.T) {
	p, err := Dial("%")
	if err == nil || p != nil {
		t.Fatalf("Dial returned %T, %v, want nil producer and error", p, err)
	}
	u, _ := url.Parse("xiaomi://test@camera?model=xiaomi.camera.082ac1&did=1&device_public=invalid")
	var cameras Cameras
	p, err = cameras.Dial(u)
	if err == nil || p != nil {
		t.Fatalf("Dial returned %T, %v, want nil producer and error", p, err)
	}
}

func TestDualLensStartMedia(t *testing.T) {
	for _, audio := range []int{0, 1} {
		wire := new(startCommand)
		client := &Client{Conn: wire, key: make([]byte, 32)}
		if err := client.startVideo("3", "2", strconv.Itoa(audio)); err != nil {
			t.Fatal(err)
		}
		data, err := crypto.Decode(wire.payload, client.key)
		if err != nil {
			t.Fatal(err)
		}
		if got := binary.BigEndian.Uint32(data); got != cmdVideoStart {
			t.Fatalf("start command %x, want %x", got, cmdVideoStart)
		}
		var body map[string]int
		if err := json.Unmarshal(data[4:], &body); err != nil {
			t.Fatal(err)
		}
		want := map[string]int{"videoquality": 3, "videoquality2": 2, "enableaudio": audio}
		if !maps.Equal(body, want) {
			t.Fatalf("start options %v, want %v", body, want)
		}
	}
}
