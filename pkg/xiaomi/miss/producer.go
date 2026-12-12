package miss

import (
	"fmt"
	"net/url"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h264/annexb"
	"github.com/AlexxIT/go2rtc/pkg/h265"
	"github.com/pion/rtp"
)

type Producer struct {
	core.Connection
	client *Client
}

func Dial(rawURL string) (core.Producer, error) {
	client, err := NewClient(rawURL)
	if err != nil {
		return nil, err
	}

	u, _ := url.Parse(rawURL)
	return dial(client, u.Query())
}

func dial(client *Client, query url.Values) (core.Producer, error) {
	err := client.StartMedia(query.Get("channel"), query.Get("subtype"), query.Get("audio"))
	if err != nil {
		_ = client.Close()
		return nil, err
	}

	medias, err := probe(client, query.Get("audio") != "0")
	if err != nil {
		_ = client.Close()
		return nil, err
	}

	conn := client.connection()
	conn.Medias = medias
	conn.Transport = client
	return &Producer{Connection: conn, client: client}, nil
}

func (c *Client) connection() core.Connection {
	return core.Connection{
		ID:         core.NewID(),
		FormatName: "xiaomi/miss",
		Protocol:   c.Protocol(),
		RemoteAddr: c.RemoteAddr().String(),
		UserAgent:  c.Version(),
	}
}

func probe(client *Client, audio bool) ([]*core.Media, error) {
	_ = client.SetDeadline(time.Now().Add(15 * time.Second))

	var vcodec, acodec *core.Codec

	for {
		pkt, err := client.ReadPacket()
		if err != nil {
			if vcodec != nil {
				err = fmt.Errorf("no audio")
			} else if acodec != nil {
				err = fmt.Errorf("no video")
			}
			return nil, fmt.Errorf("xiaomi: probe: %w", err)
		}

		switch pkt.CodecID {
		case codecH264, codecH265:
			if vcodec == nil {
				vcodec = pkt.videoCodec(annexb.EncodeToAVCC(pkt.Payload))
			}
		default:
			if acodec == nil {
				acodec = pkt.audioCodec()
			}
		}

		if vcodec != nil && (acodec != nil || !audio) {
			break
		}
	}

	_ = client.SetDeadline(time.Time{})

	return mediaTracks(vcodec, acodec), nil
}

func mediaTracks(vcodec, acodec *core.Codec) []*core.Media {
	medias := []*core.Media{
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{vcodec},
		},
	}

	if acodec != nil {
		medias = append(medias, &core.Media{
			Kind:      core.KindAudio,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{acodec},
		})

		medias = append(medias, &core.Media{
			Kind:      core.KindAudio,
			Direction: core.DirectionSendonly,
			Codecs:    []*core.Codec{acodec.Clone()},
		})
	}

	return medias
}

const timestamp40ms = 48000 * 0.040

func (p *Producer) Start() error {
	var audioTS uint32

	for {
		_ = p.client.SetDeadline(time.Now().Add(10 * time.Second))
		pkt, err := p.client.ReadPacket()
		if err != nil {
			// Free the camera slot now: streams stops this producer only after
			// the reconnect succeeds, and the reconnect may need that slot.
			_ = p.client.Close()
			return err
		}

		p.Recv += len(pkt.Payload)

		name, pkt2 := pkt.rtp(&audioTS)
		if name != "" {
			writeRTP(p.Receivers, name, &pkt2)
		}
	}
}

func writeRTP(tracks []*core.Receiver, name string, pkt *core.Packet) bool {
	for _, r := range tracks {
		if r.Codec.Name == name {
			r.Input(new(*pkt)) // consumers may rewrite their RTP header
			return true
		}
	}
	return false
}

func (p *Packet) videoCodec(avcc []byte) *core.Codec {
	switch p.CodecID {
	case codecH264:
		if h264.NALUType(avcc) == h264.NALUTypeSPS {
			return h264.AVCCToCodec(avcc)
		}
	case codecH265:
		if h265.NALUType(avcc) == h265.NALUTypeVPS {
			return h265.AVCCToCodec(avcc)
		}
	}
	return nil
}

func (p *Packet) audioCodec() *core.Codec {
	switch p.CodecID {
	case codecPCMA:
		return &core.Codec{Name: core.CodecPCMA, ClockRate: p.SampleRate()}
	case codecOPUS:
		return &core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}
	}
	return nil
}

func (p *Packet) rtp(audioTS *uint32) (string, core.Packet) {
	h := rtp.Header{SequenceNumber: uint16(p.Sequence)}
	switch p.CodecID {
	case codecH264, codecH265:
		h.Timestamp = TimeToRTP(p.Timestamp, 90000)
		name := core.CodecH265
		if p.CodecID == codecH264 {
			name = core.CodecH264
		}
		return name, core.Packet{Header: h, Payload: annexb.EncodeToAVCC(p.Payload)}
	case codecPCMA, codecOPUS:
		h.Version, h.Marker, h.Timestamp = 2, true, *audioTS
		name := core.CodecPCMA
		if p.CodecID == codecOPUS {
			name = core.CodecOpus
			*audioTS += timestamp40ms
		} else {
			*audioTS += uint32(len(p.Payload))
		}
		return name, core.Packet{Header: h, Payload: p.Payload}
	}
	return "", core.Packet{}
}

func (p *Producer) Stop() error {
	_ = p.client.StopMedia()
	return p.Connection.Stop()
}

// TimeToRTP convert time in milliseconds to RTP time
func TimeToRTP(timeMS, clockRate uint64) uint32 {
	return uint32(timeMS * clockRate / 1000)
}
