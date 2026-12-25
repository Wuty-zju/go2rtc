package webrtc

import (
	"strings"
	"testing"
)

func TestSpeakerAnswer(t *testing.T) {
	const mic = "m=audio 9 UDP/TLS/RTP/SAVPF 109\r\na=mid:mic\r\na=recvonly\r\na=rtpmap:109 opus/48000/2\r\n"
	const playback = "m=audio 9 UDP/TLS/RTP/SAVPF 109\r\na=mid:out\r\na=sendonly\r\na=rtpmap:109 opus/48000/2\r\na=fmtp:109 useinbandfec=1\r\n"
	const answer = "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n" + mic + playback
	speaker := speakerOffer{"mic", "109", "stereo=0", "40"}
	got := speaker.answer(answer)
	if !strings.HasSuffix(got, mic+"a=fmtp:109 stereo=0\r\na=ptime:40\r\na=maxptime:40\r\n"+playback) {
		t.Fatal(got)
	}
	for _, s := range []string{strings.Replace(answer, "recvonly", "sendrecv", 1), strings.Replace(answer, "mid:mic", "mid:1", 1), strings.Replace(answer, " 109\r", " 111\r", 1)} {
		if speaker.answer(s) != s {
			t.Fatal("changed another track")
		}
	}
}
