package cs2

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestFullControlQueueKeepsMedia(t *testing.T) {
	c, conn := newTestConn(t, true)
	command := []byte{0, 0, 0, 4, 1, 0, 0, 0}
	writeConn(t, conn, drwFrame(0, 0, bytes.Repeat(command, cap(c.channels[0].popBuf)+1)))
	if reply := readConn(t, conn, 4); !bytes.Equal(reply, []byte{magic, msgPing, 0, 0}) {
		t.Fatalf("unexpected ping reply: %x", reply)
	}

	media := make([]byte, 4+hdrSize+1)
	binary.BigEndian.PutUint32(media, hdrSize+1)
	media[len(media)-1] = 42
	writeConn(t, conn, drwFrame(2, 0, media))
	_, payload, err := c.ReadPacket()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload, []byte{42}) {
		t.Fatalf("unexpected media payload: %x", payload)
	}
}
