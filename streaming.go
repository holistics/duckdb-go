package duckdb

import (
	"context"
	"errors"

	"github.com/duckdb/duckdb-go/v2/mapping"
)

type streamingResultsKey struct{}

// WithStreamingResults returns a context under which a query returns a streaming result:
// DuckDB produces the rows as they are fetched, instead of running the query to the end and
// holding the whole result before the first row is returned. Memory is then bounded by the
// chunk being read, not by the result's size. It applies to QueryContext, QueryBound and
// Arrow.QueryContext. Exec never streams, because it reads the changed-row count from a
// complete result.
//
// The query runs as it is read, so:
//   - a query that fails part-way through reports its error from Next (and Rows.Err, or the
//     Arrow reader's Err), not from QueryContext;
//   - cancelling the context interrupts a fetch in progress;
//   - while the rows are open, the connection that produced them must not run another
//     statement. Doing so invalidates the stream, and the next fetch reports an error.
//
// Without this context value, nothing changes.
func WithStreamingResults(ctx context.Context) context.Context {
	return context.WithValue(ctx, streamingResultsKey{}, true)
}

func streamingResults(ctx context.Context) bool {
	on, _ := ctx.Value(streamingResultsKey{}).(bool)
	return on
}

func (r *rows) withStreaming(ctx context.Context, streaming bool) *rows {
	r.streaming = streaming
	if streaming {
		r.ctx = ctx
	}
	return r
}

// fetchChunk fetches the result's next chunk. A nil chunk is the end of the result.
//
// A materialized result only reads chunks that already exist. A streaming result runs the query
// as it is fetched, so its fetch is interrupted when ctx is cancelled, and a nil chunk is checked
// for an error: a failure part-way through must not read as the end of the rows.
func (r *rows) fetchChunk(ctx context.Context) (mapping.DataChunk, error) {
	if !r.streaming {
		return mapping.FetchChunk(r.res), nil
	}
	if r.stmt == nil || r.stmt.conn == nil || r.stmt.conn.closed {
		return mapping.DataChunk{}, errClosedCon
	}
	if err := ctx.Err(); err != nil {
		return mapping.DataChunk{}, err
	}

	// runWithCtxInterrupt can't be used here: the query's context is marked as already having an
	// interrupter, from the execution that returned these rows.
	done := make(chan struct{})
	bgDone := make(chan struct{})
	go interrupterRoutine(ctx, r.stmt.conn.conn, done, bgDone)
	chunk := mapping.FetchChunk(r.res)
	close(done)
	// Wait, so that a late interrupt can't hit the connection's next statement.
	<-bgDone

	if chunk.Ptr == nil {
		if msg := mapping.ResultError(&r.res); msg != "" {
			return mapping.DataChunk{}, errors.Join(ctx.Err(), getDuckDBError(msg))
		}
	}
	return chunk, nil
}
