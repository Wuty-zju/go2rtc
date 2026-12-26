package miss

import (
	"encoding/json"
	"fmt"
	"io"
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
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	query := u.Query()
	share := query.Get("model") == model082ac1 && query.Get("vendor") == "cs2"
	client, err := newClient(u, query, share)
	if err != nil {
		return nil, err
	}

	if s := client.sub; s != nil {
		s.mux.mu.Lock()
		if s.mux.lenses == nil {
			s.mux.lenses = &dualLens{}
		}
		s.video = &lensPlayback{}
		s.mux.mu.Unlock()
	}

	err = client.StartMedia(query.Get("channel"), query.Get("subtype"), query.Get("audio"))
	if err != nil {
		_ = client.Close()
		return nil, err
	}

	medias, err := probe(client, query.Get("audio") != "0")
	if err != nil {
		_ = client.Close()
		return nil, err
	}

	return &Producer{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "xiaomi/miss",
			Protocol:   client.Protocol(),
			RemoteAddr: client.RemoteAddr().String(),
			UserAgent:  client.Version(),
			Medias:     medias,
			Transport:  client,
		},
		client: client,
	}, nil
}

func probe(client *Client, audio bool) ([]*core.Media, error) {
	_ = client.SetDeadline(time.Now().Add(15 * time.Second))
	var vcodec, acodec *core.Codec
	sub := client.lensSubscription()
	for {
		if sub != nil {
			vcodec, acodec = sub.probeCodecs()
		}
		if vcodec != nil && (!audio || acodec != nil) {
			break
		}

		pkt, err := client.ReadPacket()
		if err != nil {
			if vcodec != nil {
				err = fmt.Errorf("no audio")
			} else if acodec != nil {
				err = fmt.Errorf("no video")
			}
			return nil, fmt.Errorf("xiaomi: probe: %w", err)
		}
		if sub != nil {
			continue // the shared reader has already inspected this packet
		}
		if vcodec == nil {
			vcodec = pkt.videoCodec()
		}
		if acodec == nil {
			acodec = pkt.audioCodec()
		}
	}
	_ = client.SetDeadline(time.Time{})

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

	return medias, nil
}

func (p *Packet) videoCodec() *core.Codec {
	switch p.CodecID {
	case codecH264:
		buf := annexb.EncodeToAVCC(p.Payload)
		if len(buf) >= 8 && h264.NALUType(buf) == h264.NALUTypeSPS {
			return h264.AVCCToCodec(buf)
		}
	case codecH265:
		buf := annexb.EncodeToAVCC(p.Payload)
		if len(buf) > 4 && h265.NALUType(buf) == h265.NALUTypeVPS {
			return h265.AVCCToCodec(buf)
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

func (p *Producer) GetTrack(m *core.Media, codec *core.Codec) (*core.Receiver, error) {
	if s := p.client.lensSubscription(); s != nil {
		s.video.tracks.Lock()
		defer s.video.tracks.Unlock()
		if s.isClosed() {
			return nil, io.EOF
		}
		r, err := p.Connection.GetTrack(m, codec)
		if err == nil && codec.IsVideo() {
			s.mux.mu.Lock()
			s.video.receiver = r
			if !s.video.managed {
				s.awaitPicture()
			}
			s.mux.mu.Unlock()
		}
		return r, err
	}
	return p.Connection.GetTrack(m, codec)
}

func (p *Producer) StopUnusedTracks() {
	if s := p.client.lensSubscription(); s != nil {
		s.mux.mu.Lock()
		s.video.managed = true
		s.updateVideoDemand()
		s.mux.mu.Unlock()
	}
}

func (p *Producer) MarshalJSON() ([]byte, error) {
	if s := p.client.lensSubscription(); s != nil {
		s.video.tracks.Lock()
		defer s.video.tracks.Unlock()
	}
	return json.Marshal(&p.Connection)
}

const timestamp40ms = 48000 * 0.040

func (p *Producer) Start() error {
	var audioTS uint32
	sub := p.client.lensSubscription()
	if sub != nil {
		sub.mux.mu.Lock()
		sub.video.state = lensRunning
		if sub.video.managed {
			sub.updateVideoDemand()
		} else if sub.video.receiver != nil {
			sub.awaitPicture()
		}
		sub.mux.finishRecovery(sub.channel ^ 1)
		sub.mux.mu.Unlock()
	}

	for {
		if sub == nil {
			_ = p.client.SetDeadline(time.Now().Add(10 * time.Second))
		}
		pkt, err := p.client.ReadPacket()
		if err != nil {
			// Free the camera slot now: streams stops this producer only after
			// the reconnect succeeds, and the reconnect may need that slot.
			_ = p.client.Close()
			return err
		}

		// TODO: rewrite this
		var name string
		var pkt2 *core.Packet

		switch pkt.CodecID {
		case codecH264, codecH265:
			pkt2 = &core.Packet{
				Header: rtp.Header{
					SequenceNumber: uint16(pkt.Sequence),
					Timestamp:      TimeToRTP(pkt.Timestamp, 90000),
				},
				Payload: annexb.EncodeToAVCC(pkt.Payload),
			}
			if pkt.CodecID == codecH264 {
				name = core.CodecH264
			} else {
				name = core.CodecH265
			}
		case codecPCMA:
			name = core.CodecPCMA
			pkt2 = &core.Packet{
				Header: rtp.Header{
					Version:        2,
					Marker:         true,
					SequenceNumber: uint16(pkt.Sequence),
					Timestamp:      audioTS,
				},
				Payload: pkt.Payload,
			}
			audioTS += uint32(len(pkt.Payload))
		case codecOPUS:
			name = core.CodecOpus
			pkt2 = &core.Packet{
				Header: rtp.Header{
					Version:        2,
					Marker:         true,
					SequenceNumber: uint16(pkt.Sequence),
					Timestamp:      audioTS,
				},
				Payload: pkt.Payload,
			}
			// known cameras sends packets with 40ms long
			audioTS += timestamp40ms
		}

		p.deliver(sub, name, pkt, pkt2)
	}
}

func (p *Producer) deliver(s *muxClient, name string, src *Packet, pkt *core.Packet) {
	if s != nil {
		s.video.tracks.Lock()
		defer s.video.tracks.Unlock()
		if s.isClosed() {
			return
		}
	}
	p.Recv += len(src.Payload)
	for _, recv := range p.Receivers {
		if recv.Codec.Name == name {
			if s != nil && recv.Codec.IsVideo() && !s.acceptPicture(src, pkt.Payload) {
				return
			}
			recv.WriteRTP(pkt)
			break
		}
	}
}

func (p *Producer) Stop() error {
	if s := p.client.lensSubscription(); s != nil {
		_ = s.close()
		s.video.tracks.Lock()
		defer s.video.tracks.Unlock()
	}
	_ = p.client.StopMedia()
	return p.Connection.Stop()
}

// TimeToRTP convert time in milliseconds to RTP time
func TimeToRTP(timeMS, clockRate uint64) uint32 {
	return uint32(timeMS * clockRate / 1000)
}
