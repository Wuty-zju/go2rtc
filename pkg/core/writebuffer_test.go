package core

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestWriteBufferCloseUnblocksWriteTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wb := NewWriteBuffer(nil)
		returned := make(chan struct{})
		go func() {
			_, _ = wb.WriteTo(&OnceBuffer{})
			close(returned)
		}()

		synctest.Wait()
		select {
		case <-returned:
			t.Fatal("WriteTo returned before Close")
		default:
		}

		if err := wb.Close(); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()
		select {
		case <-returned:
		default:
			t.Fatal("WriteTo did not unblock after Close")
		}
	})
}

func TestWriteBufferCloseBeforeWriteTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wb := NewWriteBuffer(nil)
		if _, err := wb.Write([]byte("init")); err != nil {
			t.Fatal(err)
		}
		if err := wb.Close(); err != nil {
			t.Fatal(err)
		}

		var dst bytes.Buffer
		returned := make(chan error, 1)
		go func() {
			_, err := wb.WriteTo(&dst)
			returned <- err
		}()

		synctest.Wait()
		select {
		case err := <-returned:
			if !errors.Is(err, io.ErrClosedPipe) || dst.Len() != 0 {
				t.Fatalf("closed stream returned %v and flushed %d bytes", err, dst.Len())
			}
		default:
			t.Fatal("WriteTo blocked after Close")
		}
	})
}

// recyclableWriter emulates a net/http response writer: after the handler
// returns (i.e. WriteTo unblocks), net/http puts the response bufio.Writer
// back into a pool. Any Write after that moment reproduces the production
// panics (nil deref / slice bounds out of range inside bufio).
type recyclableWriter struct {
	first    sync.Once
	ready    chan struct{}
	recycled atomic.Bool
	violated atomic.Bool
}

func (w *recyclableWriter) Write(p []byte) (int, error) {
	w.first.Do(func() { close(w.ready) })
	if w.recycled.Load() {
		w.violated.Store(true)
	}
	return len(p), nil
}

func TestWriteBufferCloseBlocksLateWrites(t *testing.T) {
	wb := NewWriteBuffer(nil)
	rw := &recyclableWriter{ready: make(chan struct{})}

	// init segment is buffered before WriteTo, Reset will copy it into rw
	_, _ = wb.Write([]byte("init"))

	handlerDone := make(chan struct{})
	go func() {
		_, _ = wb.WriteTo(rw) // handlerMP4: blocks until Close
		rw.recycled.Store(true)
		close(handlerDone)
	}()
	<-rw.ready // WriteTo has been called, Writer is switched to rw

	// track sender goroutines keep pushing frames
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100000; j++ {
				if _, err := wb.Write([]byte("frame")); err != nil {
					return
				}
			}
		}()
	}

	_ = wb.Close() // client disconnected -> cons.Stop() -> Transport.Close()
	<-handlerDone
	wg.Wait()

	if rw.violated.Load() {
		t.Fatal("Write after handler return: production panic scenario reproduced")
	}
	if _, err := wb.Write([]byte("late")); err == nil {
		t.Fatal("Write after Close must return error")
	}
}
