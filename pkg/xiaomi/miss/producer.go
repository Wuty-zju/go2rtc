package miss

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h264/annexb"
	"github.com/AlexxIT/go2rtc/pkg/h265"
	"github.com/pion/rtp"
)

type Producer struct {
	core.Connection
	client       *Client
	tracks       sync.Mutex
	stopped      atomic.Bool
	opus20       bool
	speakerMu    sync.Mutex
	speaker      *core.Sender
	speakerTime  time.Time
	speakerTimer *time.Timer
}

func Dial(rawURL string) (core.Producer, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	return dial(u.Host, u.Query())
}

func dial(host string, query url.Values) (core.Producer, error) {
	if query.Get("channel") == "all" {
		return nil, fmt.Errorf("xiaomi: use two sources and channel=2 for the second lens")
	}
	if err := ValidatePtime(query); err != nil {
		return nil, err
	}
	client, err := newClient(host, query)
	if err != nil {
		return nil, err
	}

	audio, ptime := query.Get("audio"), query.Has("ptime")
	var conn core.Connection
	if err = client.StartMedia(query.Get("channel"), query.Get("subtype"), audio); err == nil {
		conn, err = probe(client, audio != "0", ptime)
	}
	if err != nil {
		_ = client.Close()
		return nil, err
	}

	conn.Transport = client
	return &Producer{Connection: conn, client: client, opus20: ptime}, nil
}

func probe(client *Client, audio, ptime bool) (core.Connection, error) {
	_ = client.SetDeadline(time.Now().Add(15 * time.Second))

	var vcodec, acodec *core.Codec
	for vcodec == nil || audio && acodec == nil {
		pkt, err := client.ReadPacket()
		if err != nil {
			if vcodec != nil {
				err = fmt.Errorf("no audio")
			} else if acodec != nil {
				err = fmt.Errorf("no video")
			}
			return core.Connection{}, fmt.Errorf("xiaomi: probe: %w", err)
		}

		switch pkt.CodecID {
		case codecH264, codecH265:
			if vcodec == nil {
				vcodec = pkt.videoCodec(annexb.EncodeToAVCC(pkt.Payload))
			}
		default:
			if acodec == nil {
				acodec = pkt.audioCodec()
				if ptime && acodec != nil && !pkt.supportsOpus20() {
					return core.Connection{}, fmt.Errorf("xiaomi: ptime requires Opus audio with 20 ms frames")
				}
			}
		}
	}

	_ = client.SetDeadline(time.Time{})

	return client.connection(vcodec, acodec), nil
}

func (c *Client) connection(vcodec, acodec *core.Codec) core.Connection {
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

	return core.Connection{
		ID:         core.NewID(),
		FormatName: "xiaomi/miss",
		Protocol:   c.Protocol(),
		RemoteAddr: c.RemoteAddr().String(),
		UserAgent:  c.Version(),
		Medias:     medias,
	}
}

func (p *Producer) GetTrack(m *core.Media, codec *core.Codec) (*core.Receiver, error) {
	p.tracks.Lock()
	defer p.tracks.Unlock()
	return p.Connection.GetTrack(m, codec)
}

func (p *Producer) GetSenderSources() []*core.Node {
	p.tracks.Lock()
	defer p.tracks.Unlock()
	return p.Connection.GetSenderSources()
}

func (p *Producer) MarshalJSON() ([]byte, error) {
	p.tracks.Lock()
	defer p.tracks.Unlock()
	return json.Marshal(&p.Connection)
}

const timestamp40ms = 48000 * 0.040

func (p *Producer) Start() error {
	var audioTS uint32
	for _, m := range p.Medias {
		if m.Kind == core.KindAudio && m.Direction == core.DirectionRecvonly {
			audioTS = TimeToRTP(uint64(time.Now().UnixMilli()), uint64(m.Codecs[0].ClockRate))
			break
		}
	}
	clock := opus20Clock{timestamp: audioTS}
	native082 := p.client.model == "xiaomi.camera.082ac1" && p.client.Protocol() == "cs2+tcp"

	for {
		_ = p.client.SetDeadline(time.Now().Add(10 * time.Second))
		pkt, err := p.client.ReadPacket()
		if err != nil {
			// Free the camera slot now: streams stops this producer only after
			// the reconnect succeeds, and the reconnect may need that slot.
			_ = p.client.Close()
			return err
		}

		name, out := pkt.rtp(&audioTS)
		var batch opusBatch
		repack := name == core.CodecOpus && p.opus20
		if repack {
			batch = clock.split(pkt)
		} else if native082 && name == core.CodecOpus && opus40ms(pkt.Payload) {
			out.Timestamp = pkt.Sequence * timestamp40ms
		}
		p.tracks.Lock()
		p.Recv += len(pkt.Payload)

		if repack {
			for i := range batch.frames {
				frame := batch.frame(out, i)
				writeRTP(p.Receivers, name, &frame)
			}
		} else if name != "" {
			writeRTP(p.Receivers, name, &out)
		}
		p.tracks.Unlock()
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
	if p.stopped.Swap(true) {
		return nil
	}
	if p.speakerMu.TryLock() {
		_ = p.client.SetDeadline(time.Now().Add(time.Second))
		_ = p.client.StopMedia()
		p.speakerMu.Unlock()
	}
	// Interrupt any pending speaker write before joining its worker.
	err := p.client.Close()
	p.speakerMu.Lock()
	if p.speakerTimer != nil {
		p.speakerTimer.Stop()
	}
	p.speakerMu.Unlock()
	p.tracks.Lock()
	p.Transport = nil
	_ = p.Connection.Stop()
	senders := p.Senders
	p.tracks.Unlock()
	for _, sender := range senders {
		sender.Wait()
	}
	return err
}

// TimeToRTP convert time in milliseconds to RTP time
func TimeToRTP(timeMS, clockRate uint64) uint32 {
	return uint32(timeMS * clockRate / 1000)
}
