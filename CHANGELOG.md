# Changelog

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
