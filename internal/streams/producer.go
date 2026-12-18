package streams

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/transcode"
)

type state byte

const (
	stateNone state = iota
	stateMedias
	stateTracks
	stateStart
	stateReconnect
	stateExternal
	stateInternal
)

type Producer struct {
	core.Listener

	url      string
	template string

	conn           core.Producer
	receivers      []*core.Receiver
	receiverMedias []*core.Media
	senders        []*backchannel

	state    state
	mu       sync.Mutex
	workerID int

	// infoMu protects url and conn for readers that must not wait for
	// Dial or reconnect. Connection writes also hold mu.
	infoMu sync.Mutex
}

// Each successful attachment has its own registration, even if two
// consumers supply the same receiver.
type backchannel struct {
	*core.Receiver
	producer *Producer
}

func (b *backchannel) remove() {
	p := b.producer
	p.mu.Lock()
	defer p.mu.Unlock()
	if i := slices.Index(p.senders, b); i >= 0 {
		p.senders = slices.Delete(p.senders, i, i+1)
	}
}

const SourceTemplate = "{input}"

var errReconnecting = errors.New("producer reconnecting")

func (p *Producer) started() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state == stateStart
}

func NewProducer(source string) *Producer {
	if strings.Contains(source, SourceTemplate) {
		return &Producer{template: source}
	}

	return &Producer{url: source}
}

func (p *Producer) source() string {
	p.infoMu.Lock()
	defer p.infoMu.Unlock()
	return p.url
}

func (p *Producer) connection() core.Producer {
	p.infoMu.Lock()
	defer p.infoMu.Unlock()
	return p.conn
}

func (p *Producer) internalConnection() core.Producer {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == stateInternal {
		return p.conn
	}
	return nil
}

// setConnection is called with p.mu held.
func (p *Producer) setConnection(conn core.Producer) {
	p.infoMu.Lock()
	p.conn = conn
	p.infoMu.Unlock()
}

func (p *Producer) SetSource(s string) {
	p.infoMu.Lock()
	defer p.infoMu.Unlock()
	if p.template == "" {
		p.url = s
	} else {
		p.url = strings.Replace(p.template, SourceTemplate, s, 1)
	}
}

func (p *Producer) Dial() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Let new consumers try other producers instead of waiting for reconnect.
	if p.state == stateReconnect {
		return errReconnecting
	}

	if p.state == stateNone {
		conn, err := GetProducer(p.source())
		if err != nil {
			return err
		}

		p.setConnection(conn)
		p.state = stateMedias
	}

	return nil
}

func (p *Producer) GetMedias() []*core.Media {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conn == nil || p.state == stateReconnect {
		return nil
	}

	return p.conn.GetMedias()
}

func (p *Producer) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateReconnect {
		return nil, errReconnecting
	}

	if p.state == stateNone {
		return nil, errors.New("get track from none state")
	}

	for _, track := range p.receivers {
		if track.Codec == codec {
			return track, nil
		}
	}

	track, err := p.conn.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}

	p.receivers = append(p.receivers, track)
	p.receiverMedias = append(p.receiverMedias, media)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return track, nil
}

func (p *Producer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	_, err := p.addTrack(media, codec, track)
	return err
}

func (p *Producer) addTrack(media *core.Media, codec *core.Codec, track *core.Receiver) (*backchannel, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateReconnect {
		return nil, errReconnecting
	}

	if p.state == stateNone {
		return nil, errors.New("add track from none state")
	}

	if err := p.conn.(core.Consumer).AddTrack(media, codec, track); err != nil {
		return nil, err
	}

	b := &backchannel{Receiver: track, producer: p}
	p.senders = append(p.senders, b)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return b, nil
}

func (p *Producer) MarshalJSON() ([]byte, error) {
	p.infoMu.Lock()
	conn, source := p.conn, p.url
	p.infoMu.Unlock()

	// Do not hold the producer lock while calling another marshaler.
	if conn != nil {
		b, err := json.Marshal(conn)
		if err != nil || b[0] != '{' || bytes.Contains(b, []byte(`"url":`)) {
			return b, err
		}

		// go2rtc-client 0.4.0, used by Home Assistant, requires a "url" field
		// for every producer in the /api/streams response. A missing field
		// causes deserialization of the entire streams list to fail, preventing
		// Home Assistant from opening even unrelated camera streams.
		// https://github.com/home-assistant-libs/python-go2rtc-client/blob/0.4.0/go2rtc_client/models.py
		b = b[:len(b)-1]
		if len(b) > 1 {
			b = append(b, ',')
		}
		u, _ := json.Marshal(source)
		b = append(b, `"url":`...)
		b = append(b, u...)
		return append(b, '}'), nil
	}
	info := map[string]string{"url": source}
	return json.Marshal(info)
}

// internals

func (p *Producer) start() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state != stateTracks {
		return
	}

	log.Debug().Msgf("[streams] start producer url=%s", p.source())

	p.state = stateStart
	p.workerID++

	go p.worker(p.conn, p.workerID)
}

func (p *Producer) worker(conn core.Producer, workerID int) {
	// TODO: fix reconnect logic https://github.com/AlexxIT/go2rtc/pull/2728
	started := time.Now()
	err := conn.Start()

	p.mu.Lock()
	if p.workerID != workerID {
		p.mu.Unlock()
		return
	}
	p.state = stateReconnect
	p.mu.Unlock()

	if err != nil {
		log.Warn().Err(err).Str("url", p.source()).Caller().Send()
	}

	// Prevent a busy reconnect loop when Start returns immediately.
	// Do not delay reconnecting a previously running producer.
	if delay := time.Second - time.Since(started); delay > 0 {
		time.Sleep(delay)
	}

	p.reconnect(workerID, 0)
}

func (p *Producer) reconnect(workerID, retry int) {
	p.mu.Lock()

	source := p.source()
	if p.workerID != workerID {
		p.mu.Unlock()
		log.Trace().Msgf("[streams] stop reconnect url=%s", source)
		return
	}

	// Keep the old tracks, but allow negotiation and cleanup to proceed
	// while opening the replacement (which may itself consume this stream).
	p.state = stateReconnect
	p.mu.Unlock()

	log.Debug().Msgf("[streams] retry=%d to url=%s", retry, source)
	conn, err := GetProducer(source)

	// The last consumer may have left while the producer lock was released.
	p.mu.Lock()
	if p.workerID != workerID {
		p.mu.Unlock()
		if conn != nil {
			_ = conn.Stop()
		}
		return
	}
	defer p.mu.Unlock()

	if err != nil {
		log.Debug().Msgf("[streams] producer=%s", err)

		timeout := time.Minute
		if retry < 5 {
			timeout = time.Second
		} else if retry < 10 {
			timeout = time.Second * 5
		} else if retry < 20 {
			timeout = time.Second * 10
		}

		time.AfterFunc(timeout, func() {
			p.reconnect(workerID, retry+1)
		})
		return
	}

	medias := conn.GetMedias()
	used := make([]bool, len(p.receivers))
	targets := make(map[*core.Receiver]bool)
	type mediaID struct{ kind, id string }
	stable := make(map[mediaID]bool)
	for _, media := range medias {
		if media.Direction == core.DirectionRecvonly && media.ID != "" {
			stable[mediaID{media.Kind, media.ID}] = true
		}
	}

	// Reserve stable identities even when obtaining one of their tracks fails.
	for pass := 0; pass < 2; pass++ {
		for _, media := range medias {
			if media.Direction != core.DirectionRecvonly {
				continue
			}
			for i, receiver := range p.receivers {
				previous := p.receiverMedias[i]
				if used[i] || previous.Kind != media.Kind {
					continue
				}
				if pass == 0 {
					if media.ID == "" || previous.ID != media.ID {
						continue
					}
				} else if stable[mediaID{previous.Kind, previous.ID}] {
					continue
				}
				codec := media.MatchCodec(receiver.Codec)
				if codec == nil {
					continue
				}
				track, err := conn.GetTrack(media, codec)
				if err != nil || targets[track] {
					continue
				}
				receiver.Replace(track)
				p.receivers[i] = track
				p.receiverMedias[i] = media
				used[i], targets[track] = true, true
			}
		}
	}

	// Keep unavailable tracks attached to the stream, not the connection we stop.
	// A later reconnect can restore them without losing their consumers or IDs.
	for i, receiver := range p.receivers {
		if !used[i] {
			track := core.NewReceiver(p.receiverMedias[i], receiver.Codec)
			receiver.Replace(track)
			p.receivers[i] = track
		}
	}

	p.senders = p.activeSenders()
	for _, media := range medias {
		if media.Direction == core.DirectionSendonly {
			for _, sender := range p.senders {
				// The saved receiver still describes the input format. Select
				// an output codec again using the new connection's media.
				codec := transcode.MatchCodec(media, sender.Codec)
				if codec == nil {
					continue
				}

				_ = conn.(core.Consumer).AddTrack(media, codec, sender.Receiver)
			}
		}
	}

	// stop previous connection after moving tracks (fix ghost exec/ffmpeg)
	_ = p.conn.Stop()

	// Publish the replacement only after restoring the old tracks.
	p.setConnection(conn)
	p.state = stateStart

	go p.worker(conn, workerID)
}

// activeSenders must be called with p.mu held. A source may have subscribers
// belonging to other destinations, so its global child count is insufficient.
func (p *Producer) activeSenders() []*backchannel {
	if len(p.senders) == 0 {
		return nil
	}
	var active []*backchannel
	if conn, ok := p.conn.(interface{ GetSenderSources() []*core.Node }); ok {
		sources := conn.GetSenderSources()
		for _, receiver := range p.senders {
			for _, source := range sources {
				if source == &receiver.Node {
					active = append(active, receiver)
					break
				}
			}
		}
	} else {
		for _, receiver := range p.senders {
			if len(receiver.Senders()) > 0 {
				active = append(active, receiver)
			}
		}
	}
	return active
}

// stopUnused checks subscriptions under the same lock as reconnect.
func (p *Producer) stopUnused() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stopUnusedLocked()
}

// Caller holds p.mu.
func (p *Producer) stopUnusedLocked() {
	// TODO: Replace this workaround with proper track lifecycle management.
	// Currently used to release unused RTSP backchannel sessions.
	if conn, ok := p.conn.(interface{ StopUnusedTracks() }); ok {
		conn.StopUnusedTracks()
	}

	for _, track := range p.receivers {
		if len(track.Senders()) > 0 {
			return
		}
	}

	// An active backchannel alone is enough to keep the producer running.
	if len(p.activeSenders()) > 0 {
		return
	}

	switch p.state {
	case stateExternal:
		log.Trace().Msgf("[streams] skip stop external producer")
		return
	case stateNone:
		log.Trace().Msgf("[streams] skip stop none producer")
		return
	case stateStart, stateReconnect:
		// Invalidate both the running worker and any pending reconnect.
		p.workerID++
	}

	log.Debug().Msgf("[streams] stop producer url=%s", p.source())

	for _, receiver := range p.receivers {
		receiver.Close()
	}
	if p.conn != nil {
		_ = p.conn.Stop()
		p.setConnection(nil)
	}

	p.state = stateNone
	p.receivers = nil
	p.receiverMedias = nil
	p.senders = nil
}
