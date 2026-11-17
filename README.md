# sheep-recall

Fast, local, shared memory for coding agents. Extracted from Dunking Sheep.

A standalone Rust service, CLI and stdio MCP server for historical session memory.
It preserves DS's SQLite schema, redaction/chunking, parsers, FTS5 ranking, per-session
result cap, context assembly, cache and ingestion worker. No DS daemon, task system,
terminal manager, inbox, GitHub client or agent credentials are required.

## Build and run

Linux/macOS (Unix paths and signal handling), Rust stable:

```sh
cargo build --release --locked
./target/release/sheep-recall --db ./memory.db ingest ./session.jsonl --harness codex
./target/release/sheep-recall --db ./memory.db context 'previous retry failure'
./target/release/sheep-recall --db ./memory.db search 'lease recovery' --project demo
```

Default storage: `$XDG_DATA_HOME/sheep-recall/memory.db`, or
`~/.local/share/sheep-recall/memory.db`. `SHEEP_RECALL_DB` overrides it.
Local CLI ingest/discover waits for the queue; HTTP ingest returns a durable receipt.
Queries do not start ingestion. Discovery is opt-in.

## Shared service

Create a private environment file containing `SHEEP_RECALL_TOKEN` with at least 32
random characters. Do not commit the token. Load it into the service/client environment.

```sh
sheep-recall serve --discover-home "$HOME"
sheep-recall --server http://127.0.0.1:7433 search 'previous retry failure'
sheep-recall --server http://127.0.0.1:7433 mcp
```

HTTP binds only to loopback. All API requests require bearer authentication; there
is no cookie authentication or permissive CORS. Remote access requires an authenticated
TLS proxy. The token grants both reads and source ingestion: give it only to trusted
agents. Source paths refer to the server host. A systemd user service template is in
`packaging/`; installation/production migration is deliberately not automatic.

Only one service/local command owns a database at a time. Use `--server` for concurrent
clients. The service retains the original read pool and serialized writer. Shutdown
stops discovery and joins ingestion before closing the writer.

Discovery checks standard Claude, Codex, Pi and OpenCode paths every 30 seconds,
including SQLite WAL changes; unchanged sources are skipped within a service run.
A restart rescans sources (chunk deduplication remains active). Explicit ingest supports
nonstandard provider homes. T3-specific log coverage must be verified per provider;
this project does not assume all T3 sessions appear in the standard folders.

## API v1

`POST /v1/<operation>` with a JSON object and `Authorization: Bearer <token>`.
CLI output is JSON. MCP exposes the same operations as `memory_<operation>`.

| Operation | Parameters |
|---|---|
| search / recall | query; optional project, harness, since (epoch seconds), limit (1–200) |
| context | query; optional sessions (1–50) |
| status | none |
| projects | optional limit, offset |
| sessions | optional project, harness, limit, offset |
| session | session_id; optional limit, offset (chunk row offset) |
| passage | chunk_id; optional around (0–20) |
| ingest | path; optional harness, project |

Search is ranked top-k, not paginated; sessions and projects provide browsing pagination.
Results include source session metadata and `sheep-recall:chunk:<id>` citations. These
IDs survive backup/export/import of the same corpus; they are not globally unique
between independent databases. Passage returns nearby stored chunks, not a generated
summary. Search scores are ranking values, not confidence percentages.

MCP uses stdio JSON-RPC, protocol 2024-11-05, with initialize, ping, tools/list and
tools/call. Configure each provider to launch the command above with the server URL
and token environment. Use a shared server instead of launching multiple local owners.
Keep the instruction to consult memory before debugging or retrying. Mandatory standing
rules remain explicit instructions: this service is not DS's separate context ledger.

## Migration and portability

Never point the standalone writer at a live DS store. The default production path is
explicitly refused; other DS custom paths must also be copied, never shared.

```sh
sheep-recall --db /path/to/DS/memory.db backup ./baseline.db
sheep-recall --db ./baseline.db search 'known historical fix'
sheep-recall --db ./baseline.db export ./memory.jsonl
sheep-recall --db ./restored.db import ./memory.jsonl
```

Backup uses SQLite's online backup API, including committed WAL data. Export takes a
consistent read transaction and streams versioned JSONL for sessions, chunks, sources,
ingest_queue and memory_events. Import requires a new destination and preserves IDs,
metadata and queue state; FTS is rebuilt by schema triggers. Archive files contain
historical content and local source paths: keep them private. Import only trusted archives.

For eventual cutover: pause DS ingestion, take a final backup, verify counts/queries,
start sheep-recall as the sole writer, switch callers, and verify new-source ingestion.
Do not disable DS memory until that succeeds. Rollback must include new data captured
after the switch. No installed DS service is changed by this repository.

## Extraction boundaries and validation

`ORIGIN` pins the source revision. Existing memory and database tests are retained,
including the golden ranking corpus, harness parsing, redaction, parallel reads,
queue/recovery, and cache behavior. New tests cover the standalone API, ownership,
archive round trips and MCP. Run `cargo test --locked`.

DS-only runtime/reaper attachment and its nonstandard NaN/Infinity wire-format tests
are excluded. Public HTTP/MCP use standard JSON; nonfinite throttle status becomes
null. Two Python differential throttle tests depended on the old DS Python package
and were not carried over; Rust throttle/recovery tests remain. No Python runtime is
required. Backfill's DS untyped argument adapter is replaced by typed CLI arguments.

Dependencies: rusqlite provides the existing FTS5 engine; Tokio provides the retained
writer actor and HTTP runtime; Axum/Reqwest provide standard server/client transport;
Clap provides CLI parsing; fs2 enforces process ownership. If HTTP is unavailable,
the local CLI and stdio MCP remain usable. No embedding model or cloud service is needed.

### Extraction validation (2026-11-17)

Local checks passed: 83 retained engine/database tests and 6 standalone integration
checks; Clippy with warnings denied. A consistent production-corpus copy contained
327 sessions, 263,724 chunks and 491 sources. Five queries (`lease recovery`, `retry`,
`memory`, `inbox delivery`, `Poolrad save states`) returned the same 47 ordered chunk
IDs and passage texts as DS. Individual standalone debug-CLI calls took 57–253 ms
on this host; this small warm-filesystem sample is not a latency SLA or a controlled
performance comparison. Production ingestion and the installed DS service were not
modified. Production cutover and T3 provider integration remain separate work.
