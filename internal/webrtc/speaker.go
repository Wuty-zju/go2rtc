package webrtc

import (
	"slices"
	"strconv"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/opus"
	"github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/pion/sdp/v3"
)

type speakerOffer struct {
	mid, pt, fmtp, ptime string
}

func (s *speakerOffer) match(stream *streams.Stream, conn *webrtc.Conn) error {
	for _, m := range conn.Medias {
		if m.Kind != core.KindAudio || m.Direction != core.DirectionRecvonly {
			continue
		}
		for _, codec := range m.Codecs {
			if codec.Name != core.CodecOpus {
				continue
			}
			finish := opus.Offer(codec)
			defer func() {
				if fmtp, ptime := finish(); fmtp != "" {
					*s = speakerOffer{m.ID, strconv.Itoa(int(codec.PayloadType)), fmtp, ptime}
				}
			}()
		}
	}
	return stream.AddConsumer(conn)
}

// The native page uses a separate mic. Leave playback and sendrecv alone.
func (s speakerOffer) answer(answer string) string {
	var sd sdp.SessionDescription
	if s.mid == "" || sd.UnmarshalString(answer) != nil {
		return answer
	}
	for _, md := range sd.MediaDescriptions {
		id, _ := md.Attribute("mid")
		_, recv := md.Attribute(core.DirectionRecvonly)
		m := md.MediaName
		if id != s.mid || !recv || m.Media != core.KindAudio || m.Port.Value == 0 || len(m.Formats) != 1 || m.Formats[0] != s.pt {
			continue
		}
		md.Attributes = slices.DeleteFunc(md.Attributes, func(a sdp.Attribute) bool {
			return a.Key == "ptime" || a.Key == "maxptime" || a.Key == "fmtp"
		})
		md.WithValueAttribute("fmtp", s.pt+" "+s.fmtp)
		md.WithValueAttribute("ptime", s.ptime)
		md.WithValueAttribute("maxptime", s.ptime)
		if b, err := sd.Marshal(); err == nil {
			return string(b)
		}
	}
	return answer
}
