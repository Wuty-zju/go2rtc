package streams

import (
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type Stream struct {
	producers []*Producer
	consumers []*streamConsumer
	mu        sync.Mutex
	pending   atomic.Int32
}

type streamConsumer struct {
	core.Consumer
	// A producer may already have stopped or discarded the registration on
	// reconnect while this consumer remains subscribed to other tracks.
	backchannels []weak.Pointer[backchannel]
	mu           sync.Mutex // serialize late media negotiation with removal of this consumer
	removed      bool
}

func (c *streamConsumer) MarshalJSON() ([]byte, error) {
	return json.Marshal(c.Consumer)
}

func NewStream(source any) *Stream {
	switch source := source.(type) {
	case string:
		return &Stream{
			producers: []*Producer{NewProducer(source)},
		}
	case []string:
		s := new(Stream)
		for _, str := range source {
			s.producers = append(s.producers, NewProducer(str))
		}
		return s
	case []any:
		s := new(Stream)
		for _, src := range source {
			str, ok := src.(string)
			if !ok {
				log.Error().Msgf("[stream] NewStream: Expected string, got %v", src)
				continue
			}
			s.producers = append(s.producers, NewProducer(str))
		}
		return s
	case map[string]any:
		return NewStream(source["url"])
	case nil:
		return new(Stream)
	default:
		panic(core.Caller())
	}
}

// getProducers returns a stable slice without holding the stream lock during
// producer operations, which may themselves acquire locks or perform I/O.
func (s *Stream) getProducers() []*Producer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.producers)
}

func (s *Stream) snapshot() ([]*Producer, []*streamConsumer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.producers), slices.Clone(s.consumers)
}

func (s *Stream) Sources() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	sources := make([]string, 0, len(s.producers))
	for _, prod := range s.producers {
		sources = append(sources, prod.source())
	}
	return sources
}

func (s *Stream) SetSource(source string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, prod := range s.producers {
		prod.SetSource(source)
	}
}

func (s *Stream) RemoveConsumer(cons core.Consumer) {
	s.removeConsumer(cons, true)
	s.stopProducers()
}

func (s *Stream) AddProducer(prod core.Producer) {
	producer := &Producer{conn: prod, state: stateExternal, url: "external"}
	s.mu.Lock()
	s.producers = append(s.producers, producer)
	s.mu.Unlock()
}

func (s *Stream) RemoveProducer(prod core.Producer) {
	s.mu.Lock()
	for i, producer := range s.producers {
		if producer.connection() == prod {
			s.producers = append(s.producers[:i], s.producers[i+1:]...)
			break
		}
	}
	s.mu.Unlock()
}

func (s *Stream) stopProducers() {
	if s.pending.Load() > 0 {
		log.Trace().Msg("[streams] skip stop pending producer")
		return
	}

	// Never hold the stream lock while waiting for a producer lock. A
	// producer may be attaching its own input consumer during Dial.
	for _, producer := range s.getProducers() {
		producer.mu.Lock()
		if s.pending.Load() == 0 {
			producer.stopUnusedLocked()
		}
		producer.mu.Unlock()
	}
}

func (s *Stream) MarshalJSON() ([]byte, error) {
	producers, consumers := s.snapshot()
	var info = struct {
		Producers []*Producer       `json:"producers"`
		Consumers []*streamConsumer `json:"consumers"`
	}{
		Producers: producers,
		Consumers: consumers,
	}
	return json.Marshal(info)
}
