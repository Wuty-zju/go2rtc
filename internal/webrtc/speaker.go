package webrtc

import (
	"slices"
	"strconv"

	"github.com/AlexxIT/go2rtc/internal/xiaomi"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/sdp/v3"
)

// The native page uses a separate microphone transceiver. Never constrain
// the playback direction or a shared sendrecv m-line.
func speakerAnswer(answer string, tracks []*core.Receiver) string {
	for _, track := range tracks {
		if track.Codec.Name != core.CodecOpus {
			continue
		}
		if fmtp, ptime := xiaomi.SpeakerOpus(track); fmtp != "" {
			return preferOpus(answer, track.Media.ID, strconv.Itoa(int(track.Codec.PayloadType)), fmtp, ptime)
		}
	}
	return answer
}

func preferOpus(answer, mid, pt, fmtp, ptime string) string {
	var sd sdp.SessionDescription
	if mid == "" || sd.UnmarshalString(answer) != nil {
		return answer
	}
	for _, md := range sd.MediaDescriptions {
		id, _ := md.Attribute("mid")
		_, recv := md.Attribute(core.DirectionRecvonly)
		m := md.MediaName
		if id != mid || !recv || m.Media != core.KindAudio || m.Port.Value == 0 || len(m.Formats) != 1 || m.Formats[0] != pt {
			continue
		}
		md.Attributes = slices.DeleteFunc(md.Attributes, func(a sdp.Attribute) bool {
			return a.Key == "ptime" || a.Key == "maxptime" || a.Key == "fmtp"
		})
		md.WithValueAttribute("fmtp", pt+" "+fmtp)
		md.WithValueAttribute("ptime", ptime)
		md.WithValueAttribute("maxptime", ptime)
		if b, err := sd.Marshal(); err == nil {
			return string(b)
		}
	}
	return answer
}
