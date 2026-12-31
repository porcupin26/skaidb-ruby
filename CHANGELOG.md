# Changelog

All notable changes to the skaidb Ruby driver. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [1.7.0] - 2026-12-31

- `not_applied` means the server says it is safe to try again.
  `under_replicated` means at least one replica accepted the write but
  too few answered. Repeating a counter update can count it twice.
  `partial_write` means earlier rows or batch entries may stand.

- `QueryError#server_code` distinguishes uncertain and partial writes, refused reads and constraint failures without changing the server message.

## [1.6.0] - 2026-12-07

### Added
- **`SET SEARCH WAIT` is session state the connection keeps, and
  `conn.set_search_wait(on)` sends it.** With `SET SEARCH WAIT ON` the
  connection's `INSERT`, `UPDATE` and `DELETE` outside a transaction answer
  only once their rows are searchable; a write whose wait fell short raises
  `QueryError` (`… search wait not met: the write is applied, …`). The
  connection notes the last `SET SEARCH WAIT ON` the server accepted, sent
  with `exec`, `query`, `exec_params` without parameters or `stream`;
  `SET SEARCH WAIT OFF` and `SET SEARCH WAIT DEFAULT` clear the note, and a
  refused one changes nothing. A re-dial sends it again after the database,
  the `SET CONSISTENCY` and the `SET SCAN BUDGET`, before the statement; a
  new session that refuses it fails the statement. `set_search_wait(true)`
  sends `SET SEARCH WAIT ON` and `set_search_wait(false)`
  `SET SEARCH WAIT DEFAULT`: the method and the statement are one setting.
  A pool puts a borrower's back with `SET SEARCH WAIT DEFAULT` (after
  `SET SCAN BUDGET DEFAULT`, before `SET CONSISTENCY DEFAULT`), only when
  one is in force. The search wait has no effect inside a transaction; turn
  it on only once every member of the cluster runs a skaidb release that
  knows `SET SEARCH WAIT`, since a re-dial to a member of an earlier
  release has it, and every statement after it, refused.

## [1.5.2] - 2026-11-16

### Fixed
- **A connection the server closed while it sat idle costs no statement.**
  A member restart, a failover or an idle timeout closes idle connections,
  and the first statement on each of them raised `ConnectionError` — once
  per idle connection, after every restart; only the statement after it
  re-dialled. The driver now looks at the socket before it writes a request
  (one peek that does not wait, no round trip): an idle connection has
  nothing to read, so an end-of-file, a reset or bytes nobody asked for
  mean it is gone, and the statement runs on a new connection with the
  session restored on it. A pool does not hand out an idle connection that
  was lost. Under TLS the TCP socket is looked at, and bytes the TLS layer
  has already decrypted count too. A connection lost *under* a statement —
  request written, no reply — still raises `ConnectionError`, since the
  statement may have run.
- **A pool hands every borrower its own session state.** A pooled
  connection kept what its last borrower had done to the session: a `USE`
  (on a pool without `database:`), a `SET CONSISTENCY`, a `SET SCAN BUDGET`,
  a transaction left open. The next borrower read another database's
  tables, was refused for someone else's scan budget, or had its writes
  swallowed by a transaction it knew nothing of. A connection now reaches
  each borrower in the pool's database (`database:`, or `default` when the
  pool names none) with no transaction open and neither setting: what a
  borrower changed is put back when the connection is returned (`ROLLBACK`,
  `USE`, `SET SCAN BUDGET DEFAULT`, `SET CONSISTENCY DEFAULT`, only the
  ones needed), and a connection that cannot be put back is closed.
- **`SET CONSISTENCY` and `SET SCAN BUDGET` survive a re-dial.** Both are
  state of the server's session, and a re-dialled connection came back
  without them: a scan the application had limited ran unlimited, a read
  asked for at `ALL` ran at the request's own level. The last one of each
  the server accepted is now sent again on every dial, after the database
  and before the statement; `… DEFAULT` clears it. A setting the new
  session refuses fails the statement instead of letting it run without.
- **A transaction written by hand is a transaction to the driver too.**
  Only `transaction` kept a lost connection from being replaced. After
  `exec("BEGIN")` a lost connection was re-dialled, and the rest of the
  statements — and the `COMMIT` — ran on a new session, each committed on
  its own. A `BEGIN` the server accepted is now followed until `COMMIT` or
  `ROLLBACK` ends it: while it is open a lost connection is not replaced,
  every statement raises `ConnectionError`, `ROLLBACK` succeeds without
  being sent and `COMMIT` raises (`COMMIT was not sent and nothing was
  committed`). A connection lost under the `COMMIT` itself says that the
  outcome is not known, from `transaction` as well.
- **A `USE` gets a connection out of a database that is gone.** When the
  session's database had been dropped and the connection was lost, every
  statement failed at the re-dial's `USE` — and so did a `USE` of another
  database, because the old one was entered first. A `USE` is now sent to
  the new session without that.
- **`transaction` cut short between two statements leaves no transaction
  open.** A `Timeout` or an `Interrupt` landing just after the opening
  statement's reply, or with the block done and `COMMIT` not yet written,
  left the transaction open on a connection that went on being used. The
  socket is now closed unless the server has answered a `ROLLBACK` or the
  `COMMIT`.
- **A reply that cannot be read drops the connection.** An unknown
  response tag or a message shorter than its own fields say raised
  `ConnectionError` and left the connection usable, with whatever followed
  on the socket for the next statement to read as its reply.
- A stream cut short between its header frame and its first row (a
  `Timeout`, an `Interrupt`) left the rest of the stream on a connection
  that looked idle. It is now marked broken.
- A dial that moved on from an endpoint whose handshake failed to one that
  answered left the connection marked broken: `usable?` was false on a
  healthy socket, the next statement dialled again, and a pool threw the
  connection away and dialled once more.
- A connect that failed after its handshake (a `database:` the server
  refuses, a connect cut short) left its socket open until the collector
  closed it. It is closed at once.
- Under `ruby -w` on Ruby 2.7, a dial whose first endpoint refused the
  connection printed `instance variable @sock not initialized`.

### Changed
- On a pool without a `database:` option a borrower's `USE` no longer
  carries over to later borrowers: the connection goes back to `default`
  when it is returned. Send `USE` after each checkout, or give the
  database a pool of its own (`database:`).
- A pool puts a connection back in its own state when the connection is
  returned, not when it is next handed out; a borrower that left a
  transaction open has it rolled back there.
- The statement that finds its connection closed by a restart no longer
  raises `ConnectionError`: code that caught it and ran the statement again
  keeps working, and no longer needs to.
- After a connection is lost inside a hand-written `BEGIN` … `COMMIT`, every
  statement raises `ConnectionError` until `ROLLBACK` or `COMMIT` ends the
  transaction; they used to run on a new session.

### Added
- `Connection#lost_while_idle?` — the look at the socket on its own.
- `examples/transaction.rb`; the opt-in live test covers transactions and
  session state.

## [1.5.1] - 2026-11-16

### Fixed
- **A connection marked broken closes its socket at once.** A connection
  whose transport failed, or that was left in the middle of a reply
  (`Timeout.timeout`, an `Interrupt`, `Thread#kill`), kept its socket open
  until its next statement re-dialled or it was closed. The server keeps a
  session for as long as its socket is open, so a statement that timed out
  inside a transaction left that transaction open on the server until the
  application came back to the connection. The socket is now closed when
  the connection is marked broken.
- **A stream the `transaction` block leaves open no longer leaves a
  transaction to join.** A block that returned or raised with an Enumerator
  from `stream` advanced by `next` and not read to its end left `COMMIT` and
  `ROLLBACK` unable to be sent (`COMMIT` raised `ThreadError`), and the
  transaction open; once the Enumerator was read to its end, every later
  statement on the connection ran inside that transaction and was lost
  with it. The helper now closes the socket — the server drops the
  transaction — and ends the stream, so the next statement re-dials; a
  block that ran to its end gets `ConnectionError`, one that was leaving
  with an exception, `break` or `throw` leaves with that.
- **The session database survives a re-dial when it was entered with a
  `USE` statement.** Only `database:` was re-entered; after `USE app` sent
  with `exec`, a re-dialled connection was in the default database, and its
  statements ran against that database's tables of the same names. The
  connection now follows the last `USE [DATABASE] <name>` the server
  accepted — written with a `--` comment or without — and re-enters it on
  every dial before anything else is sent; if the server refuses, the
  statement raises that error instead of running elsewhere. A pool with
  `database:` puts a connection a borrower moved with `USE` back in that
  database before it hands it out again.
- **Any number of distinct parameterised statements on one connection.**
  The server holds 256 prepared statements per connection, and the driver
  never closed one: from the 257th distinct statement on, the prepare was
  refused and `exec_params` silently sent the statement as text with
  client-side literals — a `Time` stored as a number, bytes as a hex
  string — or failed for an Array or Hash parameter. The cache now closes
  its least recently used statement on the server before it would pass 240,
  and a prepare refused with `too many prepared statements` raises
  `QueryError` instead of falling back.
- **An id from `prepare_server` never runs another statement.** An id held
  across a re-dial was sent to the new socket, where the server did not
  know it or, worse, had given the number to a different statement since.
  An id now carries the socket that issued it: `exec_prepared` prepares the
  statement again on the current socket when the connection has re-dialled
  (re-dialling first if it is broken, where it used to raise `connection is
  broken; prepare the statement again`), and raises `QueryError` for an id
  another connection issued. Ids are larger numbers than before; statements
  handed out by `prepare_server` are never closed by the driver's cache.
- **A stream Enumerator dropped half-read no longer crashes the process.**
  `conn.stream(sql).next` runs the stream in the Enumerator's Fiber, inside
  the connection's lock. Dropped there, the Fiber was collected still
  owning the lock, and Ruby (3.3.8 measured) crashed when the lock was
  freed after it: a segfault or an abort at a later garbage collection or
  at exit, or a spin at exit. The driver now keeps the lock of a stream in
  flight alive until the stream ends. The connection of a stream left that
  way is still lost — read the Enumerator to its end to keep it.
- **`Timeout.timeout` around a stream times out.** A stream cut short while
  it waited for a frame (a `Timeout`, an `Interrupt`, `Thread#kill`) went on
  to drain the rest of the result before the exception could propagate —
  for as long as the server took, or for ever — and could read on from the
  middle of a frame. It now marks the connection broken and raises at once.
- A drain cut short the same way (a stream whose block breaks out, under a
  timeout) left the rest of the stream on a connection that was not marked
  broken: the next statements read the leftover chunks, and after them each
  statement got the reply of an earlier one. The connection is now marked
  broken.
- A re-dial cut short the same way left a half-made connection whose next
  statement read the handshake's or `Hello`'s reply as its own. It is now
  marked broken and dialled again.
- A re-dial that fails because no member is reachable no longer closes the
  connection for good: the next statement dials again, as documented.

## [1.5.0] - 2026-11-15

### Added
- **`Skaidb::TransactionConflict`**, a `QueryError` raised for a server
  error whose message starts with `transaction conflict:` — what a
  standalone server (≥ 0.346) answers a `COMMIT` with when another writer
  changed a row the transaction writes after its `BEGIN`. Nothing was
  applied, the transaction is over and the connection stays usable; the
  message is the server's, unchanged. Every call that runs a statement
  raises it (`exec`, `exec_params`, `exec_prepared`, `exec_batch`,
  `stream`), and `rescue Skaidb::QueryError` catches it as before. It is a
  statement error: it does not count against a pool member's health, close
  the connection or cause a re-dial.
- **`conn.transaction(attempts: 3, begin: "BEGIN") { |conn| … }`** sends
  `begin`, runs the block, sends `COMMIT` and returns the block's value. A
  `COMMIT` refused with `TransactionConflict` runs the whole transaction
  again from `begin` — up to `attempts` runs in all, with no pause between
  them — so the block must be safe to run more than once; the conflict of
  the last attempt is raised. A refused `begin` is raised without running
  the block or sending anything else. A block that does not run to its end
  (an exception, `break`, `throw`) is rolled back and never retried, and
  what the `ROLLBACK` answers never replaces the block's exception. Any
  other `COMMIT` error is raised with no retry and no `ROLLBACK`. `begin:`
  is the opening statement, sent as given (`BEGIN ATOMIC` or
  `BEGIN ATOMIC PARTITION (col = lit)` on a cluster). `attempts` below 1,
  or no block, raises `ArgumentError` before anything is sent.
- Inside `transaction` a connection that loses its transport does not
  re-dial: the `ConnectionError` is not retried, no `ROLLBACK` is sent to a
  new session, and a statement the block still runs after rescuing the
  failure raises `ConnectionError` instead of being committed on its own
  there. The first statement after `transaction` returns re-dials as always.
- **`pool.transaction(attempts: 3, begin: "BEGIN", affinity: nil) { |conn| … }`**:
  the same helper on one checked-out connection, held for every attempt and
  returned afterwards.

### Fixed
- A statement cut short between its request and its reply by something
  other than a transport error — `Timeout.timeout`, an `Interrupt`,
  `Thread#kill` — left the reply on the socket with `usable?` still `true`,
  and the next statement on that connection read it as its own: a
  `SELECT 1` returned the rows of the statement that had timed out. The
  connection is now marked broken at that point, so `usable?` is `false`, a
  pool closes it on check-in and the next statement re-dials. `exec`,
  `exec_params`, `exec_batch` and the first frame of a `stream` are covered.
  `transaction` relies on it: a block cut short that way is not followed by
  a `ROLLBACK` that would wait for the outstanding reply.
- A broken connection is re-dialled by whichever statement comes next. A
  parameterised statement the connection had already prepared
  (`exec_params`, `exec_batch`) took its id from the cache before that
  check and sent it down the old socket, so a connection that ran only
  such statements raised `ConnectionError` on every call after a transport
  failure and never recovered. The cache is now read after the re-dial,
  which empties it. `exec_prepared` with an id from before the failure
  raises `ConnectionError` (`connection is broken; prepare the statement
  again`).

## [1.4.1] - 2026-10-31

### Fixed
- One slow round trip at the start can no longer get a healthy member
  ejected for latency. A member's first round trip set its average
  outright, so a statement that stalled in the client — a CPU-bound
  application holding the thread while it starts — put seconds into it;
  ten round trips later the member was compared with the others, and the
  average had barely decayed: ejected (`latency 4153.7 ms vs median
  0.2 ms`) while it answered in milliseconds. The fastest of a member's
  first three round trips now seeds its average (a round trip is only ever
  lengthened), and later ones move it as before; until then the member
  counts as not measured, and `pool.members` reports its `latency_ms` as
  `nil`.
- A latency ejection's `logger` warning names the slowest of the member's
  last 10 round trips alongside its average and the median, which tells a
  slow member from one slow statement.

## [1.4.0] - 2026-10-29

### Fixed
- A streamed `CALL` whose procedure body `EMIT`s result sets returns them.
  The server answers such a call with every set in one `ResultSets` frame
  (tag 8) even to a stream request, and `conn.stream`, with or without
  parameters, raised `QueryError` (`unexpected response tag 8 to stream
  request`) and lost the sets. The frame is now decoded by the code `exec`
  uses: the block receives the rows `exec`'s `Result` would yield (the
  call's final result, the LAST set) and `stream` returns that same `:rows`
  `Result`, every set in order under `result_sets`. Nothing is left in
  flight, so the connection stays usable — the block may even run
  statements on it.

## [1.3.0] - 2026-10-29

### Added
- **Parameterised streaming**: `conn.stream(sql, params)` binds `$1`, `$2`,
  … exactly as `exec_params(sql, params)` does — typed, with the same values
  (Arrays, Hashes, `Time`, `BigDecimal`, `Skaidb::Uuid`, …) and the same
  placeholder checks — over `OP_QUERY_STREAM_PARAMS` (server ≥ 0.330), so a
  range-bounded export no longer needs its values written into the SQL. It
  takes `consistency:`, a block or the Enumerator form like any stream.
  Without parameters (`nil` or `[]`) the request is the original
  `OP_QUERY_STREAM`, byte for byte, so it works against every server; a
  parameterised stream against an older server raises `QueryError`
  (`server does not support parameterised streaming (skaidb >= 0.330): …`)
  and leaves the connection usable. `params` that are not an Array raise
  `ArgumentError`.
- The vendored conformance suite's `stream_params` case (a streamed
  statement with bound parameters) runs through `stream(sql, params)`.

## [1.2.0] - 2026-10-25

### Added
- **Pool load balancing across members** (the rules every skaidb driver
  shares, PROTOCOL.md §6.1): `load_balancing: :round_robin` /
  `:least_latency` (power of two choices on the round-trip average ×
  checked-out connections, re-measuring a member not used in the last 2 s;
  `:random` stays the default), `idle_order: :fifo`, health ejection
  (consecutive transport failures, or a latency average far above the other
  members') with a background probe that re-admits the member,
  `discover: true` (members from `SHOW ENDPOINTS`, server ≥ 0.327: joiners
  added, leavers dropped, resyncing/unreachable members skipped and
  re-checked every 5 s), and `read_your_writes: <seconds>` with
  `checkout(affinity: key)` / `with(affinity: key)` — reads follow the member
  that took the key's last write. `pool.members` reports each member's
  state, latency and connections; `logger:` is told of ejections and
  re-admissions. Options take Symbols or Strings.
- `Connection#endpoint`: the `"host:port"` of the member a connection reached.

### Changed
- A pooled connection that re-dials does so in the pool's order (usable
  members first, the one it lost last) instead of shuffling the seeds.
- `Skaidb::Pool.new` checks its `Skaidb.connect` keywords when it is created
  instead of at the first checkout, and a connection checked in to a pool
  that did not create it is closed instead of kept.

## [1.1.0] - 2026-09-26

### Added
- Certificate login (wire mechanism EXTERNAL): `auth_mechanism: :certificate`
  with `tls_client_cert:` / `tls_client_key:` (PEM files). AuthStart carries
  the optional user, an empty client nonce and mechanism byte 2; the
  outcome's signature is not verified, since TLS authenticated the server.
  `user:` is optional under it and, when given, must equal the certificate's
  Common Name. `Skaidb::AuthMechanism` resolves the option.
- `tls_client_cert:` / `tls_client_key:` also present a client certificate
  under SCRAM, for servers that verify client certificates; either turns TLS
  on, and they must be given together.
- The shared wire-protocol conformance suite: `conformance/vectors.json` and
  its contract, vendored byte-identical, run by `test/conformance_test.rb`
  (values, SCRAM, auth outcomes, every case through the public API; nothing
  skipped). CI fails when the vendored vectors differ from
  https://skaidb.org/conformance/vectors.json.
- `Result#kind` (`:rows`, `:mutation`, `:ddl`, `:stream`): a DDL
  acknowledgement was indistinguishable from "0 rows affected".
- `Skaidb.salted_password` and `Skaidb.auth_message`, the SCRAM pieces the
  handshake uses, so they can be checked against the reference vectors.

### Changed
- `Connection#stream` with a block returns a `Result` instead of `nil`. Found
  by the conformance suite: a stream with no rows had no way to report its
  column names, and a non-row statement sent over the streaming opcode
  dropped its affected-row count. A row stream now returns `kind: :stream`
  with the column names in `fields`; a non-row statement returns its
  `:mutation` (with `cmd_tuples`) or `:ddl` Result.
- `Skaidb.connect`'s `user:` defaults to `nil`, which still means
  `"anonymous"` under SCRAM and an empty user under certificate login.

## [1.0.3] - 2026-09-20

Release automation: published from GitHub Actions. No code change.

### Changed
- The gemspec no longer sets `rubygems_mfa_required`: rubygems.org refused
  the 1.0.2 push with "Rubygem requires owners to enable MFA" because the
  account behind the CI key has no MFA yet. Put it back once MFA ("UI and
  gem signin") is enabled on that account.
- `publish.yml` turns a refused push into an actionable error (MFA to
  enable, or a key without the push scope) instead of a bare exit code.

## [1.0.2] - 2026-09-20

Tagged but never published: rubygems.org refused the push (see 1.0.3), so
there is no gem and no GitHub Release for this tag. Superseded by 1.0.3.

### Changed
- A `v*` tag pushed to GitHub publishes that version by itself
  (`.github/workflows/publish.yml`, GitHub-hosted runner): tests, the
  tag-equals-`Skaidb::VERSION` check, `gem build`, `gem push` to RubyGems.org
  with the `RUBYGEMS_API_KEY` repository secret, then the GitHub Release with
  the `.gem` attached. Without the secret the push is skipped with a notice;
  a version rubygems.org already lists is skipped too, so re-running a tag's
  workflow is safe.

## [1.0.1] - 2026-09-20

Published to RubyGems.org as [`skaidb`](https://rubygems.org/gems/skaidb).
Install instructions only; no code change.

### Changed
- Install: `gem install skaidb`, or `gem "skaidb", "~> 1.0"` in a Gemfile.
  The README, `docs/getting-started.md` and the release notes no longer
  point at the GitHub release asset or the git tag as the install channel;
  the built `.gem` stays attached to every GitHub release.

## [1.0.0] - 2026-09-20

First release as a standalone repository
(`github.com/porcupin26/skaidb-ruby`), carrying its full history over from
the skaidb monorepo. The version series restarts at 1.0.0. This is also the
first release verified end to end against a live skaidb server (connect,
DDL, typed inserts of every value type, bound `SELECT`, `UPDATE` counts,
batches, a 2 500-row stream, error handling, and the `drivers` table showing
`ruby / 1.0.0`).

### Added
- `Skaidb::Uuid`: a value wrapper so a UUID can be bound with the Uuid type
  tag (`Skaidb::Uuid.new(str)`, `.random`, `.from_bytes`); results still
  decode to the canonical String, and a `Uuid` compares equal to it.
- Typed binding of `BigDecimal` (Decimal, exact 128-bit mantissa + scale)
  and of binary Strings (`Encoding::BINARY` → Bytes) on the prepared path.
  Before, a `BigDecimal` parameter raised `cannot bind value of type
  BigDecimal` and raw bytes were sent as a String.
- `Symbol` parameters bind as String.
- Unit tests with an in-process fake server (framing, SCRAM-SHA-256,
  Hello, the value codec for every type, prepare/execute with typed
  parameters, `exec_batch`, streaming chunks including the abandon/drain
  rule, multi-set replies, failover, reconnect, the pool, `subscribe`), a
  Hello-version-equals-package-version check, and a live end-to-end test
  (`test/live/`, opt-in with `SKAIDB_LIVE=1`, skipped otherwise).
- CI on Ruby 3.1, 3.2, 3.3 and 3.4; a publish workflow on `v*` tags that
  gates on tag == version, attaches the built gem to a GitHub Release and
  pushes to RubyGems.org only when `RUBYGEMS_API_KEY` is configured.
- Documentation: README plus `docs/` (getting started, API reference,
  types, TLS, streaming, pooling) and runnable `examples/`.
- `LICENSE` (SSPL-1.0), `CHANGELOG.md`, `Rakefile`, `.gitignore`.

### Fixed
- README: the Examples section claimed every script takes `host port user
  password [database]`; `tls.rb` takes `[ca.crt]` instead of a database and
  `subscribe.rb` takes a further `[stream]`. Each script's arguments are now
  listed.
- `Time` parameters were converted to milliseconds through `Float`
  (`to_f * 1000`), which can be off by one millisecond for some instants;
  the conversion is now exact (`Rational`) and truncates towards negative
  infinity, so a decoded Timestamp equals the bound one.
- An `Integer` outside the signed 64-bit range raised a raw `RangeError`
  from `pack`; it now raises `Skaidb::QueryError` naming the limit.
- When the server refused to prepare a statement and the client-side
  fallback could not render a parameter (an Array or a Hash), the error was
  `cannot bind value of type Array`, hiding the real cause — usually a SQL
  mistake such as a reserved word used as a column name. The server's reason
  for the refusal is now appended to that error.
- A bare `?` in a statement that has parameters was sent to the server as
  a placeholder and failed late with `statement expects N parameters, got
  0`; it is now rejected before anything is sent, with a message saying the
  driver's placeholders are `$1, $2, …`.
- The frame read buffer is created as a binary String, so appending socket
  bytes can never trigger an encoding conversion.
- On the prepared path (`exec_params`, `exec_batch`) a parameter that no
  `$N` placeholder referenced was dropped silently: `exec_params("… WHERE
  id = $1", [1, "extra"])` ran, and a batch row one value too long was
  truncated to the placeholders and applied. Both now raise `QueryError`
  (`more parameters (N) than placeholders ($M)`) before anything is sent,
  as the text path always did.
- Documentation: a Document result's `Hash` keys arrive in the order the
  server sends them (it stores documents with keys sorted at every level),
  not in binding order as the type tables claimed; the Install section says
  that Bundler compiles `bigdecimal` from RubyGems.org, which needs the Ruby
  headers and a C toolchain.

### Changed
- The version is defined once, as `Skaidb::VERSION` in `lib/skaidb.rb`; the
  gemspec reads it and the Hello frame carries it, and CI asserts both.
- Gem metadata: homepage, source, changelog, documentation and bug-tracker
  URLs point at this repository; license `SSPL-1.0`; `LICENSE` and
  `CHANGELOG.md` ship in the gem; `bigdecimal` is declared as a dependency
  because it is a bundled gem since Ruby 3.4.
- The example moved to `examples/basic.rb`.

[1.7.0]: https://github.com/porcupin26/skaidb-ruby/compare/v1.6.0...v1.7.0
[1.6.0]: https://github.com/porcupin26/skaidb-ruby/compare/v1.5.2...v1.6.0
[1.5.2]: https://github.com/porcupin26/skaidb-ruby/compare/v1.5.1...v1.5.2
[1.5.1]: https://github.com/porcupin26/skaidb-ruby/compare/v1.5.0...v1.5.1
[1.5.0]: https://github.com/porcupin26/skaidb-ruby/compare/v1.4.1...v1.5.0
[1.4.1]: https://github.com/porcupin26/skaidb-ruby/compare/v1.4.0...v1.4.1
[1.4.0]: https://github.com/porcupin26/skaidb-ruby/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/porcupin26/skaidb-ruby/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/porcupin26/skaidb-ruby/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/porcupin26/skaidb-ruby/compare/v1.0.3...v1.1.0
[1.0.3]: https://github.com/porcupin26/skaidb-ruby/compare/v1.0.2...v1.0.3
[1.0.2]: https://github.com/porcupin26/skaidb-ruby/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/porcupin26/skaidb-ruby/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/porcupin26/skaidb-ruby/releases/tag/v1.0.0
