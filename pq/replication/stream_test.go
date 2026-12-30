package replication

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ad3n/go-pq-cdc/config"
	"github.com/ad3n/go-pq-cdc/internal/metric"
	"github.com/ad3n/go-pq-cdc/logger"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

type (
	receiveErrorConn struct{}

	standbyCaptureConn struct {
		fe     *pgproto3.Frontend
		closed bool
	}

	startupConn struct {
		fe        *pgproto3.Frontend
		connected bool
	}

	countingWriter struct{ n int }
)

func TestStreamCloseBeforeOpenDoesNotBlock(t *testing.T) {
	stream := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {})

	requireCloseReturns(t, stream, "Close blocked before Open started the sink")
}

func TestStreamCloseIsIdempotentBeforeOpen(t *testing.T) {
	stream := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {})
	requireCloseReturns(t, stream, "first Close blocked")
	requireCloseReturns(t, stream, "second Close blocked")
}

func TestStreamCloseAfterOpenFailureDoesNotBlock(t *testing.T) {
	stream := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {})

	if err := stream.Open(context.Background()); err == nil {
		t.Fatal("expected Open to fail without a connected postgres connection")
	}

	requireCloseReturns(t, stream, "Close blocked after Open failed before starting the sink")
}

func TestStreamCloseIsOrderedWithRejectedOpen(t *testing.T) {
	var socket countingWriter
	conn := &startupConn{fe: pgproto3.NewFrontend(strings.NewReader(""), &socket)}

	_ = conn.Connect(context.Background())

	s := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)
	s.conn = conn
	s.UpdateConfirmedXLogPos(1)

	openErr := make(chan error, 1)
	go func() { openErr <- s.Open(context.Background()) }()

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := <-openErr; err == nil {
		t.Fatal("Open must fail: the server rejected START_REPLICATION, or Close closed the connection first")
	}

	if !conn.IsClosed() {
		t.Fatal("Close must close the replication connection whichever ran first")
	}
}

func TestStreamSinkExitStopsProcessor(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))

	stream := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)
	stream.conn = receiveErrorConn{}

	stream.closed.Store(true)
	stream.processStarted.Store(true)

	go stream.process(context.Background())

	done := make(chan struct{})
	go func() {
		defer close(done)

		stream.sink(context.Background())
	}()

	select {
	case <-stream.processEnd:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("processor did not stop after sink exited")
	}

	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("sink did not finish")
	}
}

func TestStreamCloseFlushesFinalConfirmedLSN(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))

	var written bytes.Buffer
	conn := &standbyCaptureConn{
		fe: pgproto3.NewFrontend(strings.NewReader(""), &written),
	}

	stream := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)
	stream.conn = conn
	stream.UpdateXLogPos(200)
	stream.UpdateConfirmedXLogPos(150)

	stream.Close(context.Background())

	if written.Len() == 0 {
		t.Fatal("expected final standby status update to be written")
	}

	if !bytes.Contains(written.Bytes(), []byte{StandbyStatusUpdateByteID}) {
		t.Fatal("expected standby status update payload")
	}

	if !conn.closed {
		t.Fatal("expected connection to be closed")
	}
}

func requireCloseReturns(t *testing.T, stream Streamer, msg string) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		stream.Close(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal(msg)
	}
}

func (receiveErrorConn) Connect(context.Context) error {
	return nil
}

func (receiveErrorConn) IsClosed() bool {
	return false
}

func (receiveErrorConn) Close(context.Context) error {
	return nil
}

func (receiveErrorConn) ReceiveMessage(context.Context) (pgproto3.BackendMessage, error) {
	return nil, errors.New("receive failed")
}

func (receiveErrorConn) Frontend() *pgproto3.Frontend {
	return nil
}

func (receiveErrorConn) Exec(context.Context, string) *pgconn.MultiResultReader {
	return nil
}

func (c *standbyCaptureConn) Connect(context.Context) error {
	return nil
}

func (c *standbyCaptureConn) IsClosed() bool {
	return c.closed
}

func (c *standbyCaptureConn) Close(context.Context) error {
	c.closed = true
	return nil
}

func (c *standbyCaptureConn) ReceiveMessage(context.Context) (pgproto3.BackendMessage, error) {
	return nil, errors.New("receive failed")
}

func (c *standbyCaptureConn) Frontend() *pgproto3.Frontend {
	return c.fe
}

func (c *standbyCaptureConn) Exec(context.Context, string) *pgconn.MultiResultReader {
	return nil
}

func TestFetchSnapshotLSNStopsOnCancellation(t *testing.T) {
	logger.InitLogger(slog.Default())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := &stream{config: config.Config{}}
	done := make(chan error, 1)
	go func() { _, err := s.fetchSnapshotLSN(ctx); done <- err }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
			t.Fatalf("expected cancellation, got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("snapshot LSN retry ignored cancellation")
	}
}

func (c *startupConn) Connect(context.Context) error {
	c.connected = true
	return nil
}

func (c *startupConn) IsClosed() bool {
	return !c.connected
}

func (c *startupConn) Close(context.Context) error {
	c.connected = false
	return nil
}

func (c *startupConn) ReceiveMessage(context.Context) (pgproto3.BackendMessage, error) {
	return &pgproto3.ErrorResponse{Severity: "ERROR", Code: "42704", Message: "replication slot does not exist"}, nil
}

func (c *startupConn) Frontend() *pgproto3.Frontend {
	return c.fe
}

func (c *startupConn) Exec(context.Context, string) *pgconn.MultiResultReader {
	return nil
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += len(p)
	return len(p), nil
}

func TestTransactionEndMarker(t *testing.T) {
	for _, streamed := range []bool{false, true} {
		out := make(chan *Message, 3)
		b := messageBuffer{ctx: t.Context(), outCh: out}
		var tx streamTxBuffer
		if streamed {
			tx.startTx(1)
		}
		for i := range 3 {
			msg := &Message{message: i, xid: 1, commitLSN: 88}
			if streamed {
				tx.append(msg, 1)
			} else {
				b.buffer(msg)
			}
		}
		if streamed {
			tx.flushTx(1, b.send, 88, 99)
		} else {
			b.flushWithLSN(99)
		}
		if len(out) != 3 {
			t.Fatal("lost transaction messages")
		}
		for i := range 3 {
			msg := <-out
			if msg.message != i || msg.more != (i != 2) || msg.commitLSN != 88 || (msg.walStart == 99) != (i == 2) {
				t.Fatal("incorrect commit marker")
			}
		}
	}
}

func TestStreamAbortDiscardsChanges(t *testing.T) {
	var tx streamTxBuffer
	tx.startTx(1)
	tx.append(&Message{xid: 1}, 1)
	tx.abortTx(1, 1)
	tx.flushTx(1, func(*Message) bool { t.Fatal("aborted change delivered"); return false }, 88, 99)
}

func TestEmbeddedStreamAcknowledgesOnlyTransactionEnd(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	var callbacks []*ListenerContext
	streamer, done := NewEmbeddedStream("", config.Config{}, metric.NewMetric("test_slot"), func(ctx *ListenerContext) {
		callbacks = append(callbacks, ctx)
	})
	s := streamer.(*stream)
	if done != s.sinkEnd {
		t.Fatal("wrong stream completion channel")
	}

	s.messageCH <- &Message{message: 1, walStart: 40, more: true}
	s.messageCH <- &Message{message: 2, walStart: 99}
	close(s.messageCH)
	if err := s.processLoop(t.Context()); err != nil {
		t.Fatal(err)
	}

	if len(callbacks) != 2 || !callbacks[0].More || callbacks[1].More || s.acked.Load() != 1 {
		t.Fatal("expected automatic progress for the intermediate message only")
	}

	if err := callbacks[0].Ack(); err != nil || s.LoadConfirmedXLogPos() != 0 || s.acked.Load() != 1 {
		t.Fatal("intermediate acknowledgement advanced the transaction")
	}

	if err := callbacks[1].Ack(); err != nil || s.LoadConfirmedXLogPos() != 99 || s.acked.Load() != 2 {
		t.Fatal("missing transaction acknowledgement")
	}

	if s.handleXLogData([]byte{1}, &messageBuffer{}, &streamTxBuffer{}) {
		t.Fatal("stream continued after malformed WAL")
	}
}
