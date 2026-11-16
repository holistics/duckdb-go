# Holistics fork

duckdb-go with opt-in streaming results, for canal-lake's reads: a release tag
plus two commits: the change ("Add opt-in streaming query results") and this note. Branches are named
`streaming-<upstream tag>`, tags `<upstream tag>-streaming.<n>`.

`WithStreamingResults(ctx)` makes a query stream (`streaming.go`). Without it,
every path is stock. Compared with duckdb/duckdb-go#227, it also reports a
failure part-way through an Arrow read, and interrupts a fetch when the context
is cancelled.

The reasoning, the risks and how each is handled are in canal's
`docs/todos/query-lake-streaming.md` ("The fork").

## Upgrading

    git fetch upstream --tags
    git switch -c streaming-<new tag> <new tag>
    git cherry-pick <old tag>..streaming-<old tag>
    go test -tags=duckdb_arrow -run Streaming -race .
    go test -tags=duckdb_arrow ./...

then tag `<new tag>-streaming.1`, push, and move canal's `replace` to it.

Drop the fork when duckdb-go streams on its own: #227 merged, or C API v2.
