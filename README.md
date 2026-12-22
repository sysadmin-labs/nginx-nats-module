# nginx-nats-module

[![Build & Test][build-test-badge]][build-test-link]
[![NATS][nats-badge]][nats-link]
[![FreeBSD][freebsd-badge]][freebsd-link]
[![A/UBSan][sanitizers-badge]][sanitizers-link]
[![Valgrind][valgrind-badge]][valgrind-link]
[![Reload][reload-badge]][reload-link]
[![CodeQL][codeql-badge]][codeql-link]
[![Lint][lint-badge]][lint-link]

[build-test-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/build-test.yml/badge.svg
[build-test-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/build-test.yml
[nats-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/nats.yml/badge.svg
[nats-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/nats.yml
[freebsd-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/freebsd.yml/badge.svg
[freebsd-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/freebsd.yml
[sanitizers-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/sanitizers.yml/badge.svg
[sanitizers-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/sanitizers.yml
[valgrind-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/valgrind.yml/badge.svg
[valgrind-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/valgrind.yml
[reload-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/reload.yml/badge.svg
[reload-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/reload.yml
[codeql-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/codeql.yml/badge.svg
[codeql-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/codeql.yml
[lint-badge]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/lint.yml/badge.svg
[lint-link]: https://github.com/sysadmin-labs/nginx-nats-module/actions/workflows/lint.yml

A NATS client inside nginx: the module holds a connection to one of the
configured NATS servers, keeps it alive, reconnects when it breaks, and
exports a C interface so that other modules can publish and subscribe
through it.

## This module does nothing on its own

It carries no request handler and no variable.  Configured alone it opens
the connection and nothing else happens.  It is useful only together with a
second module that calls the interface described under
[Interface](#interface), and such a module is built into the same nginx
binary or loaded after this one.

## Synopsis

The configuration is a block at the top level, beside `http`, not inside
it.

```nginx
nats {
    server 127.0.0.1:4222;
    server nats2.example.com:4222;

    reconnect 2s;
    ping      30s;

    user      router;
    password  secret;
}

http {
    ...
}
```

## Directives

### server

**syntax:** `server <address>[:<port>]`
**context:** `nats`

A NATS server to connect to.  The port defaults to `4222`.  The directive
may be given more than once; the module walks the list in order and stays
with the first server that answers.  This is failover, not load balancing:
one connection to one server at a time, and every later directive is only
reached when the ones before it are unreachable.

At least one `server` is required.  A `nats` block without one is refused
at startup with `NATS: no servers defined inside nats{...} section`.

### reconnect

**syntax:** `reconnect <time>`
**default:** `1s`
**context:** `nats`

How long to wait after the whole server list has been tried without
success, before starting over at the first entry.

### ping

**syntax:** `ping <time>`
**default:** `20s`
**context:** `nats`

The interval at which `PING` is sent on an idle connection.

### user

**syntax:** `user <name>`
**context:** `nats`

The user name sent in `CONNECT`.  Needed when the NATS server requires
authentication.  Without this directive no credentials are sent at all.
The name applies to every server in the list.

### password

**syntax:** `password <password>`
**context:** `nats`

The password sent in `CONNECT` beside `user`.  Together, name and password
are limited to 512 bytes.

## Interface

A module that wants to use the connection includes `ngx_nats.h` and
registers itself, which gives it callbacks for connect and disconnect and
lets it publish and subscribe:

| Function | What it does |
|---|---|
| `ngx_nats_add_client()` | register a client, before the connection is up |
| `ngx_nats_publish()` | publish a message, optionally as a reply |
| `ngx_nats_subscribe()` | subscribe to a subject, with a message handler |
| `ngx_nats_unsubscribe()` | end a subscription |
| `ngx_nats_create_inbox()` | create a subject to receive one reply on |

`ngx_nats_json.h` carries a JSON parser for message bodies, with
`ngx_nats_json_parse()` as its entry point.

Everything happens inside a worker process: each worker holds a
connection of its own, and a subscription made in each worker receives
each message once per worker.  A client registers from its
`init_process`, which runs after this module's own as long as the client
comes after it in the module list: built in, every HTTP module does;
loaded, its `load_module` line has to follow the one for this module.

### Return values

`ngx_nats_publish()`, `ngx_nats_subscribe()` and `ngx_nats_unsubscribe()`
answer with one of these.  Whatever they refuse, they refuse whole:
nothing of it is written.

| Value | Meaning |
|---|---|
| `NGX_OK` | queued; from `ngx_nats_subscribe()` the identifier instead, a number above 0 |
| `NGX_ERROR` | no connection is ready, the connection ended while the message was sent, or memory ran out |
| `NGX_DECLINED` | refused: a subject or reply subject that is empty, longer than 512 bytes or holds a space or a control character; a payload over the `max_payload` the server announced; an identifier `ngx_nats_unsubscribe()` does not know |
| `NGX_BUSY` | the write buffer would grow past its limit, 256 MB less 1 KB kept for the PONG that answers the server; try again once the server has read |
| `NGX_ABORT` | there is no `nats` block |

### Delivery

What the module promises about a message, and what it does not:

- `NGX_OK` from `ngx_nats_publish()` means the message is complete in the
  module's write buffer or already handed to the socket.  It does not
  mean that the server got it, and core NATS does not confirm a publish.
- Whatever is still in the write buffer when the connection ends is
  thrown away, not sent on the next connection.  A message arrives at
  most once, it can be lost, and nothing here makes it exactly once.
- While no connection is ready a publish returns `NGX_ERROR` and keeps
  nothing for later.
- The server hands a message to the subscriptions it holds at that
  moment.  A message nobody subscribed to, or published while the
  subscriber was between two connections, is gone.
- Every subscription ends with its connection.  The module calls
  `disconnected`, later `connected` on the next connection, and a client
  that wants its subscriptions back makes them again from `connected`.
  Both callbacks are optional.  When `disconnected` runs, the connection
  is already gone: a publish from there returns `NGX_ERROR`.
- An identifier from `ngx_nats_subscribe()` is valid until
  `disconnected`.  Identifiers are not used twice in a worker, so an old
  one is answered with `NGX_DECLINED` and never ends a newer subscription.
- With `max` above 0 a subscription ends by itself after that many
  messages, in the module and on the server.
- The message a handler gets, subject and data, lives for the call only;
  what is needed later has to be copied.
- `NGX_BUSY` is back pressure and not an error of the connection: the
  buffer drains as the server reads, and a later publish can succeed.
  The limit is fixed.

The address the module puts into an inbox name is read from
`getifaddrs(3)`, which `config` tests for.  Where the call is missing the
module runs without it and leaves the address out.

## Building

```console
./configure --add-dynamic-module=/path/to/nginx-nats-module
make
```

`--add-module` instead of `--add-dynamic-module` builds the module into the
binary.  Either way OpenSSL is required; the module uses it for the random
values in its inbox names.

## Testing

The suite needs [Test::Nginx](https://metacpan.org/pod/Test::Nginx) and a
`nats-server` binary on the path:

```console
ci/build.sh 1.31.11 /tmp/nginx-test
TEST_NGINX_BINARY=/tmp/nginx-test/sbin/nginx prove -r t/
```

`ci/nats.sh` goes further than the suite can: it runs a server against a
real `nats-server`, takes that server away and brings it back, and checks
in the log what the module did.

`ci/pubsub.sh` exchanges messages through the interface.  It needs
`ci/testmod`, a small HTTP module that calls publish, subscribe and
unsubscribe and answers with what they returned; it is built only for
this and is not part of the module:

```console
CI_TEST_MODULE=1 ci/build.sh 1.31.11 /tmp/nginx-pubsub
ci/pubsub.sh /tmp/nginx-pubsub/sbin/nginx
```

The other end is `ci/natsclient.py`, which speaks the protocol over a
plain socket and needs nothing beyond python3.

## Licence

Apache License 2.0, see [LICENSE](LICENSE).
