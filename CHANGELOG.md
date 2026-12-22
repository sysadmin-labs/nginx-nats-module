# Changelog

## v0.1.3 (2026-12-22)

### Fixed

- **`disconnected` runs once the connection is gone, and `connected` may
  be NULL.**  The clients were told of a lost connection while `nd->nc`
  still pointed at it, READY.  A publish from the callback was written to
  the socket just closed, the failed send closed the connection again
  from inside the first close, and both closes went on to reconnect; the
  worker died on what the inner one had reset.  The callbacks now run
  after the state is cleared, where a publish gets `NGX_ERROR`.  A client
  that left `connected` NULL took the worker down on its first connect,
  where `disconnected` had always been checked; both are now optional.
  `ci/testmod` publishes from its `disconnected` callback and registers a
  second client with neither callback.

- **A connection that closes inside a callback is left alone afterwards.**
  A client's code runs inside the module: the connected callback, a
  message handler, and every publish flushes at once.  A send that fails
  there closes the connection, and the reconnect that follows at once
  resets the read buffer and the pool the connection lives in.  The read
  loop then carried on with `pos` past `end`, so that the length of what
  was left wrapped, and with a connection that was freed; the ping
  handler set its timer again on that memory, where the next connection's
  ping timer stood with a handler of NULL.  Every close now counts a
  generation, and each of these places compares it after the call and
  stops when it moved.  A publish or subscribe whose flush ended the
  connection returns `NGX_ERROR` instead of `NGX_OK`.  `ci/pubsub.sh` cuts
  the socket from inside a message handler, from inside the connected
  callback, and before the ping timer's send; with the checks taken out,
  ASan reports each of the three.

- **The `ping` directive is obeyed.**  The ping handler returned at once
  unless the timer was still marked as set, a guard against a shutdown
  path nginx no longer has; but nginx clears that mark before it calls a
  timer's handler, so the guard always held.  The `PING` sent with
  `CONNECT` was the only one: measured with `ping 200ms`, the server
  logged one in three seconds.  Now one goes out every interval, and it
  uses the room kept free for the `PONG`.

- **A message goes into the write buffer whole or not at all.**
  `ngx_nats_publish` added the header, the payload and the closing CR LF
  one after the other and returned at the first that did not fit.  The
  header stayed behind, the server read the next message as the rest of
  the payload, and nothing after it arrived.  The room for the whole
  message is now reserved before a byte of it is written, and so it is for
  `SUB` and `UNSUB`: subscribe used to register the subscription before
  its line was written, unsubscribe to drop it before its `UNSUB` was.

- **A full write buffer is reported as such.**  A message that would take
  the buffer past its limit of 256 MB gets `NGX_BUSY`, which says "later",
  where it used to get the `NGX_ERROR` that also means "not connected", and
  a crit line in the log.  The last kilobyte of the limit is kept for the
  keepalive, the `PONG` that answers the server's `PING` and the module's
  own `PING`: with callers allowed up to the last byte, one met a full
  buffer, logged "attempt to increase NATS buffer size to more than
  maximum" and was never sent.  Measured by stopping the server and
  publishing 60000 bytes at a time: about 4500 messages are taken, the
  next one gets `NGX_BUSY`, and once the server reads again the message
  published after them arrives.  Filled up with empty messages, the
  buffer has 1031 bytes left, read in the same call; without the room it
  had 10.

- **The write buffer keeps its pending bytes when it grows.**
  `ngx_nats_buf_ensure` copied what was pending to the start of the larger
  block and left `pos` and `end` where they were.  On the read side `pos`
  is always 0 there, so nothing showed; the write buffer has `pos` above 0
  after a partial send, and grown in that state it sent the tail of its
  data followed by memory nobody wrote.  Valgrind reported it as
  uninitialised bytes passed to `send()` while the server was not reading.

- **A subject cannot carry a protocol line of its own.**  A subject or
  reply subject went onto the line as it was.  With a CR LF in it, a
  publish to `t.forged 2\r\nhi\r\nPUB t.out` delivered `hi` on
  `t.forged`, a message the caller never published, and a space turned a
  subject into a subject and a reply subject, or a subscription into a
  queue subscription.  An empty subject, or one with a space or a control
  character, is refused with `NGX_DECLINED`.

- **Subscribe refuses a subject over 512 bytes**, as publish always did.
  `ngx_snprintf` cut the `SUB` line at the size of its buffer, CR LF
  included, and the server read the next message as part of it.

- **A payload over the server's `max_payload` is refused** with
  `NGX_DECLINED` instead of sent.  The server answers one with `-ERR` and
  closes the connection, which took every subscription with it.

- **An empty payload goes out empty.**  `ngx_nats_add_message` takes a
  size of 0 to mean "up to the NUL", so publishing 0 bytes put
  `strlen(data)` bytes on the wire behind a header that announced none.

- **A subscription identifier is not used twice.**  The counter went back
  to 0 with every connection, so the first subscription on the next one
  got the identifier of the first one on the last.  A caller unsubscribing
  an identifier from before the reconnect ended a subscription it had never
  made; now the identifier is unknown and unsubscribe returns
  `NGX_DECLINED`.

### Added

- **`ci/pubsub.sh` exchanges messages through the interface.**  The module
  has no consumer of its own, so `ci/testmod` is one, built only for this
  by `CI_TEST_MODULE=1 ci/build.sh` and not part of the module: an HTTP
  module whose locations call publish, subscribe and unsubscribe and answer
  with what they returned.  The other end is `ci/natsclient.py`, the NATS
  protocol over a plain socket with nothing to install.  Checked are a
  unique payload in both directions, a reply subject, an empty payload, a
  subscription with a maximum, silence after unsubscribe, the subscription
  made again on the second server after the first one went away, an
  identifier from the previous connection, the full write buffer, and the
  refusals above; what must not arrive is checked behind a marker sent over
  the same connection, not after a pause.  The NATS workflow runs it
  against a built-in and a loadable build, the sanitizer workflow under
  ASan and UBSan, the valgrind workflow under valgrind, without the
  full-buffer part there.  Each fix above, taken back on its own, makes
  its own check fail.

- **The README states what delivery means**: at most once, nothing kept
  across a reconnect, subscriptions to be made again from `connected`, and
  every return value of publish, subscribe and unsubscribe.

## v0.1.2 (2026-12-13)

This release went out without its section here; it is written down after
the fact, from the release notes and the two commits it carried.

- **A server that announces no `version` no longer takes the worker down.**
  INFO carries no mandatory field, so the pointer to the version stayed
  NULL, and the connect line printed it with `%V`: signal 11 on every
  connect to such a server.

- **The version a server announces can no longer forge a log line.**  It
  went into the log unfiltered on every successful connect, so a server
  could put a line break and a line of nginx' own shape into it.  The error
  text beside it has been filtered since v0.1.1; the version was missed.

- **A refused connect is reported once per reason.**  The module retries
  for as long as nginx runs, and wrote the reason out on every attempt: two
  lines every two seconds at the default interval, around 86000 a day.
  Each new reason is reported once now, and a connection that comes up
  resets it.

- **The MSG length parser no longer wraps.**  It multiplied the digits from
  the wire into a signed accumulator without a bound, so a long enough run
  wrapped into a negative length, the wrapped sum passed the buffer check,
  and the next read reached outside the buffer.  It is bounded the way
  `ngx_atoi()` is, and a run longer than an `ngx_int_t` holds is refused.

- **`ci/refused.sh` asks for one refusal, not four**, which had written the
  flood into the test itself.  It reads the server's own log to show the
  module kept trying, and drives two servers that complete the handshake:
  one announcing no version, one whose version carries a forged line.

## v0.1.1 (2026-12-12)

- **A refused connect is reported once, and with the right reason.**  Every
  error path in `_nats_process_buffer_msg` closes the connection itself and
  then returned `NGX_ERROR`, on which `ngx_nats_read_from_nats` closed a
  second time with `BAD_PROTOCOL`.  A wrong password was therefore reported
  correctly and then once more as `sent something that is not the NATS
  protocol`, which is a wrong diagnosis, and the second call worked on a
  connection that was already gone.  Those paths return `NGX_ABORT` now,
  which the caller takes as "closed, with the reason it knew".

  v0.1.0 listed this as "a refused connect is silent", with
  `ngx_nats_close_connection` never reached.  That was wrong: the path is
  reached, and both lines were in the log.  The trace that said otherwise
  wrote through `nd->log` and was read back with a grep that did not match
  what the lines really say.

- **The text the server sends can no longer forge a log line.**  The error
  line printed `%V` on the whole read buffer, so everything it still held
  came along, the trailing CRLF included: that is where the broken lines in
  the log came from.  Worse, the text arrives from the network unchanged, so
  a `\n` inside it ended a log line and started one of the server's own
  making -- with its own date, pid and level, indistinguishable from a line
  nginx wrote.  Measured against a server that sends
  `-ERR 'Authorization Violation\n1970/01/01 00:00:00 [notice] 1#0: ...'`:
  before, that second line stood in the log on its own; now the message is
  cut to the body of the message, and anything outside printable ASCII
  becomes a dot.

- **`ci/refused.sh` is new.**  It drives a `nats-server` that wants a
  password with the wrong one and checks that the reason is reported, that
  the text the server sent is reported, and that no attempt is blamed on the
  protocol; then it brings its own server, in perl, that puts a line break
  into its error text, and checks that nothing of it becomes a log line of
  its own and that no empty lines are left behind.  Run against v0.1.0 it
  fails on all three counts.

## v0.1.0 (2026-12-12)

First release from this repository.  The module is the NATS client from
`nats-io/nginx-nats`, whose source files last changed in July 2018; the
only commit after that updates `MAINTAINERS.md`.  The one tag the project
ever carried, `release-236a`, is from 2013 and sits 33 commits behind the
state this release starts from.  None of the 20 forks on GitHub carries a
commit of its own.

What is changed here:

- **The module is built behind the event core, so a static build works at
  all.**  `config` declared `ngx_module_type=CORE`, and `auto/modules`
  builds the module list as `"$CORE_MODULES $EVENT_MODULES"`: both nats
  modules therefore stood before `ngx_event_core_module`, whose own
  `init_process` is where `ngx_event_process_init` builds the connection
  pool and calls `ngx_event_timer_init`.  Connecting from a core module's
  `init_process` found no free connection and reported
  "worker_connections are not enough", at 64, at 128 and at 1024 alike,
  and the module never reached a server; a timer set to defer the attempt
  was dropped when the timer tree was initialised afterwards.  The
  modules are now appended to `EVENT_MODULES`, which puts them behind the
  event core and behind the event method, where `init_process` has both.
  Measured before and after against a running `nats-server`.

  Only the static build was affected.  A loadable module is initialised
  after every static one, so `--add-dynamic-module` worked as it was, and
  that is what the FreeBSD port builds.

- **`getifaddrs(3)` is tested for instead of guessed from the platform.**
  The address the module puts into its inbox names was read only on Linux
  and macOS, behind `#if (NGX_LINUX) || (NGX_DARWIN)`, with the comment
  "extend to other platforms".  `config` now runs a feature test and
  defines `NGX_NATS_HAVE_GETIFADDRS`, which covers the BSDs and Solaris as
  well.  The FreeBSD port carried a patch that added `NGX_FREEBSD` to that
  list; it is no longer needed.

- **No credentials are invented.**  Without a `user` directive the module
  sent the user name `continuum.router`, the product name of the company
  that wrote it in 2012, together with an empty password.  `CONNECT` now
  leaves `user` and `pass` out entirely when no `user` is configured,
  which is what the protocol expects; verified on the wire against a
  server's trace log.

- **The reason a connection was dropped reaches the log.**  The reason
  codes existed from the start but never got printed: one branch of
  `ngx_nats_close_connection` logged at debug level, one logged a
  disconnect, and the third stood empty behind `/* TODO: handle partial
  connect */`.  That branch now names the reason in words.

- **The connection is closed when its cycle ends.**  `ngx_nats_exit`
  cleared a global pointer and nothing else, so the socket outlived the
  cycle: every reload and every worker shutdown made nginx report "open
  socket left in connection", and a build with `--with-debug` aborted the
  worker over it.  It now deletes the reconnect timer and closes the
  connection without reconnecting.  `ci/reload.sh` catches this and went
  from red to green over eight reloads in a row, static and loadable
  build alike.

- **Nothing leaks per cycle any more.**  Valgrind found three blocks:
  the configuration pool, created with `ngx_create_pool` and never
  destroyed, and the two 4 KB buffers, whose data blocks come from
  `ngx_alloc` and whose `ngx_nats_buf_free_buf` nobody ever called.  On a
  server that gets reloaded all three repeat per cycle.  The
  configuration pool is the cycle's own pool now, which is what the line
  the author had commented out right above it said; the buffers hang on
  the pool their header lives in; the connection pool keeps a pool of its
  own, because `ngx_reset_pool` is called on it between connections, and
  hangs on the cycle as well.

  A cleanup handler for the configuration pool was the first attempt and
  crashed the master on the sixth reload, which is why that one is the
  cycle's pool instead.  `ci/reload.sh` catches both the leak and the
  crash.

- **A random-number test harness is gone.**  158 lines reachable only
  through `getenv("APCERA_ROUTER_TEST_RANDOM")`, writing measurements to
  stderr from inside an nginx worker.  The generator itself stays, the
  harness and the environment variable are gone.

- **The sources moved to `src/`** and `config` sits beside them, as in the
  other module ports.  Upstream kept both in `src/`, which made this the
  only module whose `--add-module` path had to end in `src`.

- **`t/` and `ci/nats.sh` are new.**  The suite covers the directives and
  the configuration errors.  The driver runs a server against a real
  `nats-server`, takes the server away and brings it back, and checks the
  connection, the reported server version, the fall-over, the way back
  and that no credentials go out unasked.

Not changed, though it was looked at: `ngx_nats_json.c` carries its own
JSON parser rather than using nginx' own, which has none, so there is
nothing to replace it with.  The typo in `NGX_NATS_MAS_USER_PASS_LEN` is
left alone, because renaming it touches every file that reads it without
changing what it does.
