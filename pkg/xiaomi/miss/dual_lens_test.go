package miss

import (
	"encoding/binary"
	"encoding/json"
	"net/url"
	"strconv"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/xiaomi/crypto"
	"github.com/stretchr/testify/require"
)

type startCommand struct {
	Conn
	payload []byte
}

func (w *startCommand) WriteCommand(_ uint32, b []byte) error { w.payload = b; return nil }

func TestDialErrorReturnsNilProducer(t *testing.T) {
	p, err := Dial("%")
	require.Error(t, err)
	require.Nil(t, p)
	u, _ := url.Parse("xiaomi://test@camera?model=xiaomi.camera.082ac1&did=1&device_public=invalid")
	var cameras Cameras
	p, err = cameras.Dial(u)
	require.Error(t, err)
	require.Nil(t, p)
}

func TestDualLensStartMedia(t *testing.T) {
	for _, audio := range []int{0, 1} {
		wire := new(startCommand)
		client := &Client{Conn: wire, key: make([]byte, 32)}
		require.NoError(t, client.startBoth("3", "2", strconv.Itoa(audio)))
		data, err := crypto.Decode(wire.payload, client.key)
		require.NoError(t, err)
		require.Equal(t, uint32(cmdVideoStart), binary.BigEndian.Uint32(data))
		var body map[string]int
		require.NoError(t, json.Unmarshal(data[4:], &body))
		require.Equal(t, map[string]int{"videoquality": 3, "videoquality2": 2, "enableaudio": audio}, body)
	}
}
