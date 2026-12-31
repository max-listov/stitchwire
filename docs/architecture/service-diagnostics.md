
# Unary service call diagnostics

Door version 7 accepts an optional `traceId` and journal recovery status; the SDK requires runtime Door 7,
with no fallback to the old strict schema. Runtime peers admit compatible wire protocol versions
(`N` / `N-1` rolling window) while reporting their installed release versions on `/health` and `doctor`.
Owner ingress JSON does not change: `id` remains the unique transport request ID.

## Correlation and phases

The SDK creates a UUID before validation/admission/dispatch or accepts a given caller UUID.
`traceId` is not authority and not a pending key: identical traceIds do not merge requests.
Every dispatch gets a new `requestId`; correlation also takes caller/target into account.

`invokeService(input, {onTrace})` reports `start` before waiting and `result` when the
outcome is received. `createServiceFetch(client, {...binding, onTrace})` reports start before reading the body
and result when a unary call ends: with the outcome received, or without diagnostics when the body is refused
or the client throws, so every start has its result. The observer is expected to be synchronous;
any synchronous throw or rejected promise from `onTrace` is isolated by the SDK so telemetry never
overwrites confirmed delivery or refusal verdicts and emits at most one `result` per call. A stream
has a separate lifecycle.

The SDK passes `x-stitchwire-trace-id` to the Unix Door, then Wire passes it to the owner HTTP.
It is only a correlation header, not credentials. The door writes `door-entry` before body parsing
and admission, `door-parsed` after parsing, `door-result` after the call, `door-terminal`
on completion/cancellation. All door offsets count from raw entry. Before parsing,
target/service/operation are unknown, and the fields are absent. An invalid header or a header/body
traceId mismatch is refused; without either identifier the Door generates its own UUID.
A caller with an explicitly set body traceId passes the same header, as the SDK does.

The result contains the traceId; a received outcome may contain `diagnostics` with traceId,
requestId and at most 16 target phases: receipt, descriptor start/end, admission,
endpoint start/end, HTTP start/headers, body start/end, terminal.
`WireServiceError` provides diagnostics and cancellationOrigin;
`WireClientError.metadata` provides traceId, the available local timing and the observed local origin.
The fetch adapter hands out the correlation response header and target phases through onTrace,
without adding metadata to the domain response JSON.

Target offsets are monotonic, from executor entry. An unfinished start/end pair indicates
an unfinished phase; absence of a measurement is not zero. Clocks of different processes
are not subtracted. HTTP duration includes owner scheduling and I/O, but does not prove
an internal queue or a CPU cause in the owner.

## Cancellation and the bounds of knowledge

The SDK distinguishes caller abort/deadline at the moment it fires. A Unix headers timeout
is not called a caller deadline: the transport cause remains in error.cause.
The Unix Door observes door-disconnect, but not the JavaScript cause in another process.
Caller lane, broker and executor name their own deadlines; disconnect and
agent/broker shutdown have separate origins. Caller cancel accepts only
caller-side causes at the authenticated boundary. The first abort is kept; cleanup
does not override it.

An origin does not replace delivery certainty: after dispatch, cancellation does not prove that the
owner stopped or that a write did not happen. No retry is added. Agent and executor shutdown
stops admission, cancels and waits for active unary calls and local loopback service streams;
the terminal unary trace is written before the service audit closes (service streams, both
brokered and loopback, stay outside the unary service-audit lifecycle).

After an external abort, late target phases cannot be delivered to a caller that is gone.
The consumer keeps local facts and the traceId; remote facts are available in the received outcome
or the operator journal. There is no diagnostic RPC, polling, retained request registry or
promise to recover lost history. If an outer wrapper loses the cause,
the consumer keeps onTrace itself.

## Services built with an earlier client

A service ingress of `@stitchwire/client` 0.41.0 or earlier answers a request that carries
`callerProcess` with HTTP 400 `service envelope is not a version 1 ingress`, before its handler runs.
The agent then repeats the request once without `callerProcess`, for a `write` operation too, and
leaves it out for that socket until the service opens its socket again. An updated service receives
`callerProcess` from its first request on.

Any other `invalid-request` answer of a service is a failure with its reason in the service audit of
the node. `status.services.ingressRefusals` lists the services in either state. `doctor` calls the
first state `ok`, because the calls are served, and the second one `fail`.

`stitchwire doctor --services [--config <node.json>] [--json]` asks every local service the same
question before an upgrade: `OK` accepts `callerProcess`, `WARN` needs the fallback, `UNKNOWN` could not be
asked. The probe names an operation that no service declares, so no handler runs, and it reads the
configuration itself, so the running agent may be an earlier version.

Check: `service-ingress-compat.test.ts`.

## Bounded journal

The agent writes `${agentSocket}.service-audit.jsonl` separately from publication history:
8 MiB per file, two rolled generations kept compressed, 2048 pending frames and a shared byte
ceiling of the diagnostic journal. `status.serviceAudit` shows drops/write failures and counts both
queued journal frames and buffered in-flight trace phases in `queued` (and all logical phases of any
refused batch in `dropped`). Only fixed identifiers, bounded OS `callerProgram` names (never full
paths), phases, durations, outcome code and `cancellationOrigin` are projected; payload, arbitrary
headers and `AbortSignal.reason` are not written.

To avoid losing phase records during concurrent call bursts and to prevent repetitive polling from
churning hundreds of megabytes per day, the agent pairs its lossless per-trace batcher with a
bounded per-minute summary aggregator (`WindowedSummaryAccumulator`):

- Multi-phase traces are written as `service-phase-batch` records (up to 32 phases per frame, with
  single-phase traces written as individual `service-phase` records); `serviceTraceRecords` expands
  both forms into flat per-phase records while preserving every phase's exact timestamp, elapsed
  offset, outcome, `cancellationOrigin`, `callerProgram`, and field absence before body parsing.
- Target phases share `(node, traceId, requestId, target, service, operation, callerProgram)` on the
  batch header, while caller phases retain per-phase route fields only on phases where those fields
  are known. Caller batches are keyed by the door's per-invocation identity (or per-dispatch
  `requestId` when `serviceTrace` is invoked directly), never by the caller-supplied `traceId`, so
  sequential or concurrent calls sharing one `traceId` are never merged or dropped. A trace batch
  waits for its terminal phase (`terminal`, `door-terminal`, or non-door `lane-result`/`door-result`),
  flushes on a 35 000 ms unreferenced sweep for abandoned traces (above `SERVICE_MAX_TIMEOUT_MS` so
  slow calls do not fragment mid-flight), and drops trailing post-terminal echoes
  (`lane-result`/`door-result` after `door-terminal` for that same invocation) so disconnects are
  counted once.
- On completion, each trace updates a bounded per-minute summary bucket keyed by
  `(side, target, service, operation, callerProgram, outcome, cancellationOrigin)` (max 256 distinct
  keys per window; excess keys fold into one `overflow: true` row so totals never lose counts).
  Latency quantiles (`p50Ms`, `p90Ms`, exact `maxMs`) are tracked with a fixed 312-byte log-linear
  `LatencyHistogram` without retaining individual samples.
- Full `service-phase-batch` frames are written for: the first occurrence of each failure key per
  minute (with `permanence` from `classifyWireFailure`), every slow call (`>= 1000 ms`), and the
  first plus every 50th fast successful call per key. Remaining completions fold into one
  `service-summary` frame per key per minute (emitted only when `count > fullCount`, plus on
  `audit.flush()`/`audit.close()`). `serviceTraceCounts` reconciles exact call totals across full
  frames and summaries (`full + sum(count - fullCount)`).
- `${agentSocket}.publication-audit.jsonl` applies the same bounded per-minute summarization
  (`publication-summary`, sampling 1st + every 100th fast `accepted` publication, first failure/abort
  per minute, and slow `>= 1000 ms` calls; intermediate `pending` phases are never treated as
  failures; `publicationTraceCounts` separates `door-response-ready` publication totals from trailing
  `lane-result` broker acknowledgements).
- Under tight rotation ceilings, a batch that would exceed the active file or event byte limit is
  split into smaller frames or individual phase records rather than refused. Tiny queue ceilings
  (`queueLimit <= 2`) bypass batching and summarization so per-record refusal bounds remain directly
  observable.
- When the agent's stdout/stderr is attached to `${dirname(agentSocket)}/agent.log` (such as under
  macOS launchd), `startAgent` runs StitchKit's `keepServiceLogShort` (`maxBytes: 8 MiB`,
  `keepBytes: 2 MiB`, mode `0600`) so `agent.log` stays bounded and continues appending in place;
  interactive terminals and systemd journald streams are untouched.
The broker service audit contains traceId, requestId and its own terminal observation.

### Size on the disk

Every audit journal keeps its active file as plain JSONL and its rolled generations as gzip,
`<path>.<n>.gz`, about an eighth of the text they hold. The broker's journal is bounded by
`auditRotate`: `maxBytes` of the active file (default 32 MiB) and `keep` rolled generations
(default 15), so 512 MiB of history takes under 100 MiB. A config that states its own
`auditRotate` keeps it.

A generation is compressed after the rotation that closed it, beside the writer; for that moment it
stands on the disk twice. A directory written by an earlier release opens as it is, and its plain
generations are compressed in place. A generation that cannot be compressed stays plain and
readable, is tried again after the next rotation and is counted in `journal.compressionFailures`;
doctor shows it as the warning `audit.compression`, not as a write failure.
`journal.totalBytes` is what the journal takes on the disk now. A broker or agent of an earlier
release writes neither field, and the client reads them as absent.

Read the files with `listDiagnosticJournalFiles` and `readDiagnosticJournal` of
`stitchkit/application/diagnostic-journal`; both take either form. By hand, `zcat` prints a
generation.

### Journal recovery and reading

StitchKit owns startup recovery and the bounded `readDiagnosticJournal`. Corrupted bytes
are kept; the reader returns valid frames and separate anomalies with file/offset/line,
reason and skippedBytes. I/O errors and unsafe paths throw instead of becoming
a successful empty read. Wire does not repair JSONL with its own parser or trim.

The optional `AuditStatus.recovery` is a bounded startup observation: filesChecked,
anomalies, skippedBytes, first/last anomaly and the files set aside (`quarantined`,
`quarantinedUnlisted`). A clean journal does not contain this field. Startup checks only the last
line of each file (`startupScan: 'tails'`): a corrupted line in the middle of a file is not searched
for on open, otherwise every restart would parse the whole history. The end of a compressed
generation is reached by unpacking it, without parsing its rows.
Doctor shows recovery as a warning separately from dropped/writeFailures. It is not a current
counter of write failures and not a promise to recover damaged facts. The observation may
repeat after a restart while a retained corrupted generation stays on disk.

A corrupted active tail is isolated into a rolled generation, so the broker config requires
`auditRotate.keep` of at least 1: with `keep=0` there is nowhere to isolate the tail. The value is
rejected when the configuration loads, not during recovery.

A file the journal cannot leave in place (a single corrupted slot, not a regular file,
unreadable) does not stop the broker: it is renamed to `<file>.quarantined-<epoch>` next to the
journal (`onStartupRefusal: 'quarantine'`), not deleted, and listed in
`recovery.quarantined` until the operator removes it. Doctor shows this as a separate check
`audit.quarantined` (warn). A broker that lost all decisions to preserve one corrupted
file is worse than a broker that started and named the file it set aside.
The ordinary configured retention stays in effect on further rotation; recovery does not
promise indefinite retention of evidence.

### Service audit compaction

Broker audit schemas own the disk DTO; TypeScript types are inferred from these schemas.
The service audit schema reuses the canonical failure codes/delivery classes and adds
only the existing audit success states `admitted`/`received` and delivery `delivered`.
These are transport observations, not business results of the owner operation. AuditStatus uses
the shared door schema, not a separate hand-written DTO writer.

Broker success facts use `service-batch`: shared `from`, `to`, `service`, `operation`, optional
`callerProgram` (bounded OS program name derived from protocol-2 `callerProcess` without full
filesystem paths, omitted for protocol-1 peers and paired devices; distinct programs on the same
machine are batched separately), a `calls` dictionary with `id`, optional `traceId` and
`requestBytes`, and up to 64 `rows`.
Each row contains the `call` index, the exact `ts`, the writer-owned `ordinal`, phase, outcome,
duration, responseBytes, delivery and transportCause. `serviceAuditRecords` expands
the current contract without guessing the operation effect. `ordinal` orders service facts
within a journal epoch independently of physical grouping; the epoch comes from the envelope.
It is required on a written individual `service` and on every batch row.

Unsuccessful transport outcomes and cancellation remain individual `service` records (retaining
optional `callerProgram` on broker- and target-side refusals alike); broker `stream-open` records
also carry optional `callerProgram` on both accepted and refused stream opens.
a single fact and a batch that does not fit the file/event ceiling are also written
individually. These are two forms of the current contract, not a reading of an old format.
The broker has no owner descriptor with the operation's effect: a grant or a `*.read` name
is not used as proof of the absence of a side effect. Successful writes
are not lost and are not collapsed into one counter: each keeps an individual fact.

Buffer: at most 128 route groups, 1024 logical rows and 1 MiB of conservatively counted
input data. Flush on a full batch/buffer, 1000 ms after the first row and on explicit
flush/close. Records of other kinds do not flush the batch: on a live broker, event publications
arrive between almost every two service facts. So a batch may land in the journal later than
neighbouring records; the order of service facts is given by `ordinal` and `ts`, not by the position
in the file. The timer depends on the event loop:
a stall may delay the flush; fsync and crash durability are not promised. An abnormal exit
may lose the unwritten interval. `queued` includes pending journal frames and
buffered service rows; `dropped` counts all logical rows of a refused batch.

The broker collects callback delays of 250 ms and more into ten-second monotonic windows:
count, max delayMs, windowMs, first/last observation timestamps.
A quiet tick flushes the closed window; managed shutdown flushes the last non-empty aggregate.
Memory is O(1), empty windows are not written; health keeps a separate five-minute window.
Count means measured late callbacks, not an established cause of a host incident.
On abnormal termination the last aggregate may be lost; drops matter for
any conclusion drawn from the absence of a record.
