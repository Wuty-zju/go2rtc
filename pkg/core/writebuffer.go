package core

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
)

// WriteBuffer buffers frames until Reset attaches the destination.
// WriteTo waits for the first write error, cancellation or Close.
type WriteBuffer struct {
	io.Writer
	mu     sync.Mutex
	err    error
	waiter Waiter
}

func NewWriteBuffer(wr io.Writer) *WriteBuffer {
	if wr == nil {
		wr = bytes.NewBuffer(nil)
	}
	return &WriteBuffer{Writer: wr}
}

func (w *WriteBuffer) Write(p []byte) (n int, err error) {
	w.mu.Lock()
	if w.err != nil {
		err = w.err
	} else if n, err = w.Writer.Write(p); err != nil {
		w.finish(err)
	} else if f, ok := w.Writer.(http.Flusher); ok {
		f.Flush()
	}
	w.mu.Unlock()
	return
}

func (w *WriteBuffer) WriteTo(wr io.Writer) (int64, error) {
	w.Reset(wr)
	return 0, w.waiter.Wait()
}

// WriteToContext also releases a reader waiting for its first frame on cancel.
func (w *WriteBuffer) WriteToContext(ctx context.Context, wr io.Writer) (int64, error) {
	cancel := func() {
		w.mu.Lock()
		w.finish(ctx.Err())
		w.mu.Unlock()
	}
	if ctx.Err() != nil {
		cancel()
	} else {
		stop := context.AfterFunc(ctx, cancel)
		defer stop()
	}
	return w.WriteTo(wr)
}

// Called under mu. The first error also blocks late writers after a disconnect.
func (w *WriteBuffer) finish(err error) {
	if w.err == nil {
		w.err = err
		w.waiter.Done(err)
	}
}

func (w *WriteBuffer) Close() error {
	w.mu.Lock()
	closer, _ := w.Writer.(io.Closer)
	w.finish(io.ErrClosedPipe)
	w.mu.Unlock()

	if closer != nil {
		return closer.Close()
	}
	return nil
}

func (w *WriteBuffer) Reset(wr io.Writer) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return
	}
	if buf, ok := w.Writer.(*bytes.Buffer); ok && buf.Len() != 0 {
		if _, err := io.Copy(wr, buf); err != nil {
			w.finish(err)
		}
	}
	w.Writer = wr
}

// OnceBuffer will catch only first message
type OnceBuffer struct {
	buf []byte
}

func (o *OnceBuffer) Write(p []byte) (n int, err error) {
	if o.buf == nil {
		o.buf = p
	}
	return 0, io.EOF
}

func (o *OnceBuffer) WriteTo(w io.Writer) (n int64, err error) {
	return io.Copy(w, bytes.NewReader(o.buf))
}

func (o *OnceBuffer) Buffer() []byte {
	return o.buf
}

func (o *OnceBuffer) Len() int {
	return len(o.buf)
}
