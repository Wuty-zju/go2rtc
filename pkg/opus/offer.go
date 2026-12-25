package opus

import (
	"sync"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// The matcher passes the offer's original codec pointer through GetTrack
// to AddTrack. Only keep it until that call to AddConsumer returns.
var pending sync.Map // *core.Codec => preference

type preference struct {
	sender      *core.Sender
	fmtp, ptime string
}

func Offer(codec *core.Codec) func() (fmtp, ptime string) {
	pending.Store(codec, preference{})
	return func() (string, string) {
		v, _ := pending.LoadAndDelete(codec)
		p, _ := v.(preference)
		if p.sender != nil && p.sender.HasParent() {
			return p.fmtp, p.ptime
		}
		return "", ""
	}
}

func Prefer(sender *core.Sender, fmtp, ptime string) {
	pending.CompareAndSwap(sender.Codec, preference{}, preference{sender, fmtp, ptime})
}
