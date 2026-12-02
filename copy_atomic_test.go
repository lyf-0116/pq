package pq

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq/internal/pqtest"
	"github.com/lib/pq/internal/proto"
)

// openCopyPoisonFixConn opens a raw driver connection for tests that need to
// drive copyin directly (the database/sql conversion layer rejects values
// that appendEncodedText cannot handle before they reach copyin.Exec).
func openCopyPoisonFixConn(t *testing.T) *conn {
	t.Helper()
	c, err := Open(pqtest.DSN(""))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	cn := c.(*conn)
	t.Cleanup(func() { _ = cn.Close() })
	return cn
}

func copyPoisonFixCount(t *testing.T, cn *conn, query string) int64 {
	t.Helper()
	rs, err := cn.simpleQuery(query)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer rs.Close()

	var values [1]driver.Value
	if err := rs.Next(values[:]); err != nil {
		t.Fatalf("Next %q: %v", query, err)
	}
	n, ok := values[0].(int64)
	if !ok {
		t.Fatalf("count query %q returned %T, want int64", query, values[0])
	}
	return n
}

// streamCopyPoisonFixRows writes n wide rows so the COPY buffer flushes several times
// before the caller triggers an encoding failure.
func streamCopyPoisonFixRows(t *testing.T, ci *copyin, n, width int) {
	t.Helper()
	pad := strings.Repeat("x", width)
	for i := range n {
		if _, err := ci.Exec([]driver.Value{int64(i), pad}); err != nil {
			t.Fatalf("stream row %d: %v", i, err)
		}
	}
}

// TestCopyInPoisonFixAtomicAbort covers the core fix: a row that cannot
// be encoded must not corrupt the accumulated buffer, the COPY is poisoned,
// Close aborts with CopyFail and drains to ReadyForQuery, the original error
// is returned (never driver.ErrBadConn), and the transaction lands in the
// failed state where Commit rolls back and returns ErrInFailedTransaction.
func TestCopyInPoisonFixAtomicAbort(t *testing.T) {
	cn := openCopyPoisonFixConn(t)
	ctx := context.Background()

	if _, err := cn.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := cn.ExecContext(ctx, `create temp table tbl (a int, b text)`, nil); err != nil {
		t.Fatal(err)
	}
	st, err := cn.PrepareContext(ctx, `copy tbl (a, b) from stdin`)
	if err != nil {
		t.Fatal(err)
	}
	ci := st.(*copyin)

	const n, width = 300, 400
	streamCopyPoisonFixRows(t, ci, n, width)

	bufLen := len(ci.buffer)
	if bufLen <= 5 {
		t.Fatalf("expected unflushed data in buffer, got len=%d", bufLen)
	}
	if ci.buffer[0] != byte(proto.CopyDataRequest) {
		t.Fatalf("CopyData header lost before failure: first byte %q", ci.buffer[0])
	}

	// The unencodable value is the second column of the row, after a valid
	// first value has been encoded into the scratch buffer. Calling the
	// driver method directly reproduces a value that appendEncodedText does
	// not understand (database/sql rejects such types during conversion).
	_, execErr := ci.Exec([]driver.Value{int64(42), make(chan int)})
	if execErr == nil {
		t.Fatal("expected encoding error")
	}
	if errors.Is(execErr, driver.ErrBadConn) {
		t.Fatalf("encoding error must not be reported as ErrBadConn: %v", execErr)
	}
	if !strings.Contains(execErr.Error(), "unknown type for chan int") {
		t.Fatalf("unexpected encoding error: %v", execErr)
	}

	// The failed row is encoded into a scratch buffer first, so ci.buffer
	// keeps the CopyData header and every previously accumulated row.
	if len(ci.buffer) != bufLen || ci.buffer == nil {
		t.Fatalf("buffer not atomic after failed encode: len=%d (want %d), nil=%v",
			len(ci.buffer), bufLen, ci.buffer == nil)
	}
	if ci.buffer[0] != byte(proto.CopyDataRequest) {
		t.Fatalf("CopyData header corrupted after failed encode: first byte %q", ci.buffer[0])
	}

	// A poisoned stream rejects further writes with the original cause.
	if _, err := ci.Exec([]driver.Value{int64(2), "after"}); !errors.Is(err, execErr) {
		t.Fatalf("Exec after poison error = %v, want %v", err, execErr)
	}
	if _, err := ci.CopyData(ctx, "2\tafter\n"); err == nil || !strings.Contains(err.Error(), "unknown type") {
		t.Fatalf("CopyData after poison error = %v, want encoding error", err)
	}

	// Close sends CopyFail (not CopyDone), waits for ReadyForQuery, and
	// returns the original client-side error.
	closeErr := ci.Close()
	if !errors.Is(closeErr, execErr) {
		t.Fatalf("Close error = %v, want original encoding error %v", closeErr, execErr)
	}
	if errors.Is(closeErr, driver.ErrBadConn) {
		t.Fatalf("Close must not return ErrBadConn: %v", closeErr)
	}
	if err := ci.Close(); err != nil {
		t.Fatalf("second Close must be idempotent: %v", err)
	}

	// The connection is still synchronized and was not recycled as bad.
	if err := cn.err.get(); err != nil {
		t.Fatalf("connection marked bad after client-side encode failure: %v", err)
	}
	if cn.txnStatus != txnStatusInFailedTransaction {
		t.Fatalf("transaction status = %q, want %q", cn.txnStatus, txnStatusInFailedTransaction)
	}

	// Commit observes the failed transaction, rolls it back, and reports
	// ErrInFailedTransaction (conn.go Commit path).
	if err := cn.Commit(); !errors.Is(err, ErrInFailedTransaction) {
		t.Fatalf("Commit after poisoned COPY = %v, want ErrInFailedTransaction", err)
	}
	if cn.txnStatus != txnStatusIdle {
		t.Fatalf("transaction status after Commit = %q, want idle", cn.txnStatus)
	}
	if err := cn.err.get(); err != nil {
		t.Fatalf("connection marked bad after failed-transaction Commit: %v", err)
	}

	// The connection remains usable after the rollback.
	if got := copyPoisonFixCount(t, cn, `select 1`); got != 1 {
		t.Fatalf("connection reuse query returned %d, want 1", got)
	}
}

// TestCopyInPoisonFixRetryNoDuplicate verifies the end-to-end hazard
// from the bug report: the rows flushed before the bad value must not stay in
// the table, and retrying the whole batch in a fresh transaction inserts each
// row exactly once.
func TestCopyInPoisonFixRetryNoDuplicate(t *testing.T) {
	cn := openCopyPoisonFixConn(t)
	ctx := context.Background()
	table := fmt.Sprintf("pq_copy_poison_retry_%d", time.Now().UnixNano())

	if _, err := cn.ExecContext(ctx, fmt.Sprintf(`create table %s (a int, b text)`, table), nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = cn.ExecContext(context.Background(), fmt.Sprintf(`drop table if exists %s`, table), nil)
	})

	const n, width = 300, 400

	beginCopy := func() *copyin {
		t.Helper()
		if _, err := cn.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatal(err)
		}
		st, err := cn.PrepareContext(ctx, fmt.Sprintf(`copy %s (a, b) from stdin`, table))
		if err != nil {
			t.Fatal(err)
		}
		return st.(*copyin)
	}

	// First attempt streams part of the batch (with several flushes) and
	// then fails on an unencodable value.
	ci1 := beginCopy()
	streamCopyPoisonFixRows(t, ci1, n, width)
	if _, err := ci1.Exec([]driver.Value{int(1), "bad"}); err == nil {
		t.Fatal("expected encoding error")
	}
	closeErr := ci1.Close()
	if closeErr == nil || !strings.Contains(closeErr.Error(), "unknown type") {
		t.Fatalf("first Close = %v, want encoding error", closeErr)
	}

	// Committing the poisoned transaction rolls back the already streamed
	// rows instead of committing a partial batch.
	if err := cn.Commit(); !errors.Is(err, ErrInFailedTransaction) {
		t.Fatalf("first Commit = %v, want ErrInFailedTransaction", err)
	}
	if got := copyPoisonFixCount(t, cn, `select count(*) from `+table); got != 0 {
		t.Fatalf("count after poisoned attempt = %d, want 0 (flushed rows survived)", got)
	}

	// Retry the complete batch on the same connection in a new transaction.
	ci2 := beginCopy()
	streamCopyPoisonFixRows(t, ci2, n, width)
	res, err := ci2.Exec(nil) // Exec(nil) syncs and closes the COPY.
	if err != nil {
		t.Fatalf("sync Exec: %v", err)
	}
	rowsAffected, err := res.RowsAffected()
	if err != nil || rowsAffected != n {
		t.Fatalf("RowsAffected = %d, %v; want %d", rowsAffected, err, n)
	}
	if err := cn.Commit(); err != nil {
		t.Fatalf("retry Commit: %v", err)
	}

	if got := copyPoisonFixCount(t, cn, `select count(*) from `+table); got != n {
		t.Fatalf("count after retry = %d, want %d (retry duplicated rows)", got, n)
	}
}

// TestCopyInPoisonFixRollbackReuse checks the usual database/sql error
// cleanup path: Rollback after a poisoned COPY succeeds (the CopyFail drain
// left the transaction in the failed state), and the same connection can run
// a healthy COPY in a new transaction afterwards.
func TestCopyInPoisonFixRollbackReuse(t *testing.T) {
	cn := openCopyPoisonFixConn(t)
	ctx := context.Background()

	if _, err := cn.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := cn.ExecContext(ctx, `create temp table tbl (a int, b text)`, nil); err != nil {
		t.Fatal(err)
	}
	st, err := cn.PrepareContext(ctx, `copy tbl (a, b) from stdin`)
	if err != nil {
		t.Fatal(err)
	}
	ci := st.(*copyin)
	if _, err := ci.Exec([]driver.Value{int64(1), "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ci.Exec([]driver.Value{int64(2), struct{}{}}); err == nil ||
		!strings.Contains(err.Error(), "unknown type for struct {}") {
		t.Fatalf("failing Exec error = %v", err)
	}
	if err := ci.Close(); err == nil || !strings.Contains(err.Error(), "unknown type") {
		t.Fatalf("Close after poison = %v, want encoding error", err)
	}
	if cn.txnStatus != txnStatusInFailedTransaction {
		t.Fatalf("txn status = %q, want %q", cn.txnStatus, txnStatusInFailedTransaction)
	}
	if err := cn.Rollback(); err != nil {
		t.Fatalf("Rollback after poisoned COPY: %v", err)
	}
	if cn.txnStatus != txnStatusIdle {
		t.Fatalf("txn status after Rollback = %q, want idle", cn.txnStatus)
	}
	if err := cn.err.get(); err != nil {
		t.Fatalf("connection marked bad after Rollback: %v", err)
	}

	if _, err := cn.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := cn.ExecContext(ctx, `create temp table tbl2 (a int)`, nil); err != nil {
		t.Fatal(err)
	}
	st2, err := cn.PrepareContext(ctx, `copy tbl2 (a) from stdin`)
	if err != nil {
		t.Fatal(err)
	}
	ci2 := st2.(*copyin)
	for i := range 10 {
		if _, err := ci2.Exec([]driver.Value{int64(i)}); err != nil {
			t.Fatalf("healthy row %d: %v", i, err)
		}
	}
	res, err := ci2.Exec(nil)
	if err != nil {
		t.Fatalf("healthy sync Exec: %v", err)
	}
	if ra, err := res.RowsAffected(); err != nil || ra != 10 {
		t.Fatalf("healthy RowsAffected = %d, %v; want 10", ra, err)
	}
	if err := cn.Commit(); err != nil {
		t.Fatalf("healthy Commit: %v", err)
	}
	if got := copyPoisonFixCount(t, cn, `select count(*) from tbl2`); got != 10 {
		t.Fatalf("reused connection COPY count = %d, want 10", got)
	}
}
