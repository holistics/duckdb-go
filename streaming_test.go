package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// failsPartWay fails at a row well past the first chunk, so a streaming result returns
// without error and the failure surfaces while fetching.
const failsPartWay = `SELECT CASE WHEN i = 600000 THEN error('boom') ELSE i END FROM range(1000000) t(i)`

// endless would never finish if it were run to the end before returning.
const endless = `SELECT i FROM range(1000000000000) t(i)`

// goesQuiet returns its first million rows at once, then does unbounded work without producing
// another: no later row passes its filter. (The optimizer can't prove that up front, as it does
// for i * 2 = 1.) A streaming query's execution runs until DuckDB's stream buffer
// (streaming_buffer_size) is full, so the first rows fill it and get QueryContext past execution;
// once they are read, the next fetch is what blocks. Run it on a connection set up by
// quietBuffer: DuckDB 2.0's default buffer holds more than the first million rows.
const goesQuiet = `SELECT i FROM range(1000000000000) t(i) WHERE i < 1000000 OR i::VARCHAR = 'x'`

// quietBuffer sets a stream buffer the first million rows of goesQuiet fill.
func quietBuffer(execer driver.ExecerContext) error {
	_, err := execer.ExecContext(context.Background(), `SET streaming_buffer_size = '1MB'`, nil)
	return err
}

var streaming = WithStreamingResults(context.Background())

// requireUsable checks the connection still runs queries after a stream ended early.
func requireUsable(t *testing.T, conn *sql.Conn) {
	t.Helper()
	var v int
	require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT 42`).Scan(&v))
	require.Equal(t, 42, v)
}

func TestStreamingReadsEveryRow(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	rows, err := db.QueryContext(streaming, `SELECT i FROM range(1000000) t(i)`)
	require.NoError(t, err)
	defer closeRowsWrapper(t, rows)
	var n, sum, v int64
	for rows.Next() {
		require.NoError(t, rows.Scan(&v))
		n++
		sum += v
	}
	require.NoError(t, rows.Err())
	require.Equal(t, int64(1000000), n)
	require.Equal(t, int64(499999500000), sum)
}

func TestStreamingMatchesMaterialized(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	read := func(ctx context.Context) [][]any {
		// database/sql can't scan time_ns, timestamp_tz_ns or a struct with unnamed fields
		// (tuple), streamed or not.
		rows, err := db.QueryContext(ctx, `SELECT * EXCLUDE (time_ns, timestamp_tz_ns, tuple) FROM test_all_types()`)
		require.NoError(t, err)
		defer closeRowsWrapper(t, rows)
		cols, err := rows.Columns()
		require.NoError(t, err)
		var out [][]any
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			require.NoError(t, rows.Scan(ptrs...))
			out = append(out, vals)
		}
		require.NoError(t, rows.Err())
		return out
	}
	want := read(context.Background())
	require.NotEmpty(t, want)
	// Compared as printed: test_all_types has NaN in its float arrays, which DeepEqual never
	// takes as equal.
	require.Equal(t, fmt.Sprintf("%#v", want), fmt.Sprintf("%#v", read(streaming)))
}

// The query runs as it is read: reading the start of an endless result returns, and closing
// it early frees the connection.
func TestStreamingDoesNotRunAhead(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	ctx, cancel := context.WithTimeout(streaming, 30*time.Second)
	defer cancel()
	rows, err := conn.QueryContext(ctx, endless)
	require.NoError(t, err)
	var v int64
	for range 10000 {
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&v))
	}
	require.Equal(t, int64(9999), v)
	require.NoError(t, rows.Close())
	require.NoError(t, ctx.Err())

	requireUsable(t, conn)
}

func TestStreamingReportsAFailurePartWay(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	rows, err := conn.QueryContext(streaming, failsPartWay)
	require.NoError(t, err)
	var n, v int64
	for rows.Next() {
		require.NoError(t, rows.Scan(&v))
		n++
	}
	require.ErrorContains(t, rows.Err(), "boom")
	require.Less(t, n, int64(600000))
	require.NoError(t, rows.Close())

	requireUsable(t, conn)
}

func TestWithoutStreamingNothingChanges(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.QueryContext(context.Background(), failsPartWay)
	require.ErrorContains(t, err, "boom")
}

func TestStreamingCancelBetweenFetches(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	ctx, cancel := context.WithCancel(streaming)
	rows, err := conn.QueryContext(ctx, endless)
	require.NoError(t, err)
	require.True(t, rows.Next())
	cancel()
	for rows.Next() { //nolint:revive // drain the rows already fetched
	}
	require.ErrorIs(t, rows.Err(), context.Canceled)
	_ = rows.Close()

	requireUsable(t, conn)
}

// A single fetch can do unbounded work, so cancelling must interrupt it, not wait for it.
func TestStreamingCancelInterruptsAFetch(t *testing.T) {
	db := sql.OpenDB(newConnectorWrapper(t, ``, quietBuffer))
	defer closeDbWrapper(t, db)
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	ctx, cancel := context.WithTimeout(streaming, 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	rows, err := conn.QueryContext(ctx, goesQuiet)
	require.NoError(t, err)
	var n int
	for rows.Next() {
		n++
	}
	// Rows came through before the fetch blocked. Not all of them: the query never finishes,
	// and rows still inside DuckDB's parallel pipelines when it is interrupted are dropped.
	require.Positive(t, n)
	require.ErrorIs(t, rows.Err(), context.DeadlineExceeded)
	require.Less(t, time.Since(start), 10*time.Second)
	_ = rows.Close()

	requireUsable(t, conn)
}

func TestStreamingDoesNotApplyToExec(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)

	_, err := db.ExecContext(streaming, `CREATE TABLE t AS SELECT 1 AS i`)
	require.NoError(t, err)
	res, err := db.ExecContext(streaming, `INSERT INTO t SELECT i FROM range(1234) t(i)`)
	require.NoError(t, err)
	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1234), n)
}

// Another statement on the stream's connection is refused while the stream is open (DuckDB 2.0;
// before, it invalidated the stream). The stream reads on, and once it's closed the connection
// runs queries again.
func TestStreamingRefusesAnotherStatement(t *testing.T) {
	db := openDbWrapper(t, ``)
	defer closeDbWrapper(t, db)
	conn := openConnWrapper(t, db, context.Background())
	defer closeConnWrapper(t, conn)

	rows, err := conn.QueryContext(streaming, endless)
	require.NoError(t, err)
	require.True(t, rows.Next())

	_, err = conn.ExecContext(context.Background(), `SELECT 1`)
	require.ErrorContains(t, err, "open result")

	require.True(t, rows.Next())
	require.NoError(t, rows.Close())
	requireUsable(t, conn)
}
