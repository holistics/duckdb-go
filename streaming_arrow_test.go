//go:build duckdb_arrow

package duckdb

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/stretchr/testify/require"
)

func newStreamingArrow(t *testing.T) *Arrow {
	t.Helper()
	c := newConnectorWrapper(t, ``, quietBuffer)
	t.Cleanup(func() { closeConnectorWrapper(t, c) })
	conn := openDriverConnWrapper(t, c)
	t.Cleanup(func() { closeDriverConnWrapper(t, &conn) })
	ar, err := NewArrowFromConn(conn)
	require.NoError(t, err)
	return ar
}

// requireArrowUsable checks the connection still runs queries after a stream ended early.
func requireArrowUsable(t *testing.T, ar *Arrow) {
	t.Helper()
	rdr, err := ar.QueryContext(context.Background(), `SELECT 42 AS v`)
	require.NoError(t, err)
	defer rdr.Release()
	require.True(t, rdr.Next())
	require.Equal(t, int32(42), rdr.RecordBatch().Column(0).(*array.Int32).Value(0))
	require.NoError(t, rdr.Err())
}

func readArrow(t *testing.T, ar *Arrow, ctx context.Context, query string) (*arrow.Schema, []arrow.RecordBatch) {
	t.Helper()
	rdr, err := ar.QueryContext(ctx, query)
	require.NoError(t, err)
	defer rdr.Release()
	var recs []arrow.RecordBatch
	for rdr.Next() {
		rec := rdr.RecordBatch()
		rec.Retain()
		recs = append(recs, rec)
	}
	require.NoError(t, rdr.Err())
	return rdr.Schema(), recs
}

func TestStreamingArrowReadsEveryRow(t *testing.T) {
	ar := newStreamingArrow(t)

	_, recs := readArrow(t, ar, streaming, `SELECT i FROM range(1000000) t(i)`)
	var n, sum int64
	for _, rec := range recs {
		col := rec.Column(0).(*array.Int64)
		for i := range col.Len() {
			sum += col.Value(i)
		}
		n += rec.NumRows()
		rec.Release()
	}
	require.Positive(t, n) // see TestStreamingCancelInterruptsAFetch
	require.Equal(t, int64(499999500000), sum)
}

// Streaming changes when rows are produced, not what they are: same schema, same batches.
func TestStreamingArrowMatchesMaterialized(t *testing.T) {
	ar := newStreamingArrow(t)

	for _, query := range []string{
		`SELECT * FROM test_all_types()`,
		`SELECT i, i::VARCHAR AS s, [i, i + 1] AS l, {'a': i} AS st FROM range(10000) t(i)`,
	} {
		wantSchema, want := readArrow(t, ar, context.Background(), query)
		gotSchema, got := readArrow(t, ar, streaming, query)
		require.True(t, wantSchema.Equal(gotSchema), "%s\nwant %s\ngot %s", query, wantSchema, gotSchema)
		wantTable := array.NewTableFromRecords(wantSchema, want)
		gotTable := array.NewTableFromRecords(gotSchema, got)
		require.Equal(t, wantTable.NumRows(), gotTable.NumRows(), query)
		for i := range int(wantTable.NumCols()) {
			// Exact, except that NaN equals NaN (test_all_types has NaN in its float arrays).
			require.True(t, array.ChunkedApproxEqual(wantTable.Column(i).Data(), gotTable.Column(i).Data(),
				array.WithNaNsEqual(true), array.WithAbsTolerance(0)),
				"%s: column %s", query, wantSchema.Field(i).Name)
		}
		wantTable.Release()
		gotTable.Release()
		for _, rec := range append(want, got...) {
			rec.Release()
		}
	}
}

func TestStreamingArrowDoesNotRunAhead(t *testing.T) {
	ar := newStreamingArrow(t)

	ctx, cancel := context.WithTimeout(streaming, 30*time.Second)
	defer cancel()
	rdr, err := ar.QueryContext(ctx, endless)
	require.NoError(t, err)
	for range 5 {
		require.True(t, rdr.Next())
	}
	rdr.Release()
	require.NoError(t, ctx.Err())

	requireArrowUsable(t, ar)
}

// duckdb-go#227 misses this: the Arrow reader took a nil chunk as the end of the result, so a
// streamed read that failed part-way through would return a truncated result without error.
func TestStreamingArrowReportsAFailurePartWay(t *testing.T) {
	ar := newStreamingArrow(t)

	rdr, err := ar.QueryContext(streaming, failsPartWay)
	require.NoError(t, err)
	var n int64
	for rdr.Next() {
		n += rdr.RecordBatch().NumRows()
	}
	require.ErrorContains(t, rdr.Err(), "boom")
	require.Less(t, n, int64(600000))
	rdr.Release()

	requireArrowUsable(t, ar)
}

func TestStreamingArrowCancelBetweenFetches(t *testing.T) {
	ar := newStreamingArrow(t)

	ctx, cancel := context.WithCancel(streaming)
	rdr, err := ar.QueryContext(ctx, endless)
	require.NoError(t, err)
	require.True(t, rdr.Next())
	cancel()
	require.False(t, rdr.Next())
	require.ErrorIs(t, rdr.Err(), context.Canceled)
	rdr.Release()

	requireArrowUsable(t, ar)
}

func TestStreamingArrowCancelInterruptsAFetch(t *testing.T) {
	ar := newStreamingArrow(t)

	ctx, cancel := context.WithTimeout(streaming, 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	rdr, err := ar.QueryContext(ctx, goesQuiet)
	require.NoError(t, err)
	var n int64
	for rdr.Next() {
		n += rdr.RecordBatch().NumRows()
	}
	require.Positive(t, n) // see TestStreamingCancelInterruptsAFetch
	require.ErrorIs(t, rdr.Err(), context.DeadlineExceeded)
	require.Less(t, time.Since(start), 10*time.Second)
	rdr.Release()

	requireArrowUsable(t, ar)
}
