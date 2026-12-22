#!/bin/sh
#
# Drives the publish and subscribe interface as an exchange of messages:
# nginx publishes and a client outside receives, a client outside
# publishes and the callback in nginx receives, an unsubscribed subject
# stays quiet, a subscription is made again on the second server after the
# first one went away, a full write buffer is reported to the caller, and
# what the module cannot put on the wire is refused before it goes out.
#
# The module has no request handler, so ci/testmod supplies one: a small
# HTTP module that calls ngx_nats_publish(), ngx_nats_subscribe() and
# ngx_nats_unsubscribe() and answers with their return codes.  Build with
# it:
#
#     CI_TEST_MODULE=1 ci/build.sh 1.31.11 /tmp/ngx-pubsub [dynamic]
#
# usage: ci/pubsub.sh <nginx binary>
#
# Needs nats-server on the path or in $NATS_SERVER, python3 for the
# client on the other side (ci/natsclient.py, no packages) and curl.
#
#   PUBSUB_LOAD_MODULES  the .so files of a loadable build, the NATS
#                        module first, separated by spaces
#   PUBSUB_PORT          first of five ports: two servers, their two
#                        monitoring ports, nginx
#   PUBSUB_VALGRIND=1    run nginx under valgrind and fail on what it
#                        reports; leaves out the full-buffer part
#   PUBSUB_FLOOD=0       leave out the full-buffer part, which holds up
#                        to 256 MB in the worker
#
# Every assertion waits for the state it expects, with a deadline, instead
# of sleeping a fixed time.  Where an assertion is about something that
# must not arrive, a marker is published behind it over the same
# connection: NATS keeps one publisher's order, so once the marker is
# there, the message before it would have been as well.

set -eu

NGINX=${1:?path to the nginx binary missing}
SRC=$(cd "$(dirname "$0")/.." && pwd)
WORK=${CI_WORK:-$SRC/ci-work}/pubsub
PORT=${PUBSUB_PORT:-18500}
N1=$PORT
N2=$((PORT + 1))
M1=$((PORT + 2))
M2=$((PORT + 3))
HTTP=$((PORT + 4))
NATS=${NATS_SERVER:-nats-server}
CLIENT="python3 $SRC/ci/natsclient.py"

# NGX_DECLINED, NGX_BUSY and NGX_ERROR as the interface returns them
DECLINED=-5
BUSY=-3
ERROR=-1

command -v "$NATS" > /dev/null || {
	echo "ci/pubsub.sh: $NATS is needed, set NATS_SERVER to its path" >&2
	exit 2
}
for tool in python3 curl; do
	command -v $tool > /dev/null || {
		echo "ci/pubsub.sh: $tool is needed" >&2
		exit 2
	}
done

TICKS=150
if [ "${PUBSUB_VALGRIND:-0}" = 1 ]; then
	command -v valgrind > /dev/null || {
		echo "ci/pubsub.sh: PUBSUB_VALGRIND=1 needs valgrind" >&2
		exit 2
	}
	TICKS=900
fi

rm -rf "$WORK"
mkdir -p "$WORK/conf" "$WORK/logs"

LOG=$WORK/logs/error.log
TOK=t$$x$(date +%s)

fail=0
note() {
	echo "  $1" >&2
	fail=1
}

tick() {
	sleep 0.1 2> /dev/null || sleep 1
}

# --- the two servers ------------------------------------------------------

# max_payload is small on purpose: a payload over it has to be refused by
# the module, and the full-buffer check then needs no messages larger than
# that.
nats_conf() {
	cat > "$WORK/conf/nats$1.conf" <<CONF
listen: 127.0.0.1:$2
http: 127.0.0.1:$3
max_payload: 65536
pid_file: "$WORK/nats$1.pid"
log_file: "$WORK/logs/nats$1.log"
CONF
}
nats_conf 1 "$N1" "$M1"
nats_conf 2 "$N2" "$M2"
# The second server logs every protocol line, so that the PINGs the module
# sends can be counted there.  Not the first: it takes the flood below.
echo "trace: true" >> "$WORK/conf/nats2.conf"

start_nats() {
	"$NATS" -c "$WORK/conf/nats$1.conf" &
	n=0
	while [ $n -lt 100 ]; do
		[ -s "$WORK/nats$1.pid" ] && return 0
		n=$((n + 1))
		tick
	done
	echo "ci/pubsub.sh: nats-server $1 did not come up" >&2
	exit 1
}

stop_nats() {
	[ -s "$WORK/nats$1.pid" ] || return 0
	pid=$(cat "$WORK/nats$1.pid")
	kill -CONT "$pid" 2> /dev/null || true
	kill "$pid" 2> /dev/null || true
	n=0
	while [ $n -lt 100 ]; do
		kill -0 "$pid" 2> /dev/null || break
		n=$((n + 1))
		tick
	done
	rm -f "$WORK/nats$1.pid"
}

# --- nginx ----------------------------------------------------------------

ngx_load=
for so in ${PUBSUB_LOAD_MODULES:-}; do
	ngx_load="$ngx_load load_module $so;"
done

ngx_user=
if [ "$(id -u)" = 0 ]; then
	ngx_user="user root $(id -gn);"
fi

cat > "$WORK/conf/nginx.conf" <<CONF
$ngx_load
$ngx_user
daemon off;
master_process on;
worker_processes 1;
error_log $LOG info;
pid $WORK/logs/nginx.pid;
events { worker_connections 64; }

nats {
    server 127.0.0.1:$N1;
    server 127.0.0.1:$N2;
    reconnect 200ms;
    ping 200ms;
}

http {
    access_log off;
    keepalive_timeout 0;
    server {
        listen 127.0.0.1:$HTTP;
        location /pub      { nats_test pub; }
        location /sub      { nats_test sub; }
        location /unsub    { nats_test unsub; }
        location /flood    { nats_test flood; }
        location /state    { nats_test state; }
        location /received { nats_test received; }
        location /buffer   { nats_test buffer; }
        location /cut      { nats_test cut; }
    }
}
CONF

NGINX_PID=
stop_all() {
	# a kill that finds nothing must not end the clean-up half way
	set +e
	if [ -n "$NGINX_PID" ]; then
		kill "$NGINX_PID" 2> /dev/null
	fi
	for f in "$WORK"/ext*.pid; do
		[ -s "$f" ] && kill "$(cat "$f")" 2> /dev/null
	done
	stop_nats 1
	stop_nats 2
	return 0
}
trap stop_all EXIT

start_nginx() {
	if [ "${PUBSUB_VALGRIND:-0}" = 1 ]; then
		valgrind --quiet --leak-check=full --show-leak-kinds=definite,indirect \
			--num-callers=30 --log-file="$WORK/logs/valgrind.%p" \
			"$NGINX" -p "$WORK" -c conf/nginx.conf &
	else
		"$NGINX" -p "$WORK" -c conf/nginx.conf &
	fi
	NGINX_PID=$!
}

# The answer of one location, "rc=<n>", "sid=<n>" or "sent=<n> rc=<n>".
api() {
	curl -sS --max-time 600 "http://127.0.0.1:$HTTP$1"
}

# The number behind "<key>=" in what a location answered.
value_of() {
	printf '%s\n' "$2" | tr ' ' '\n' | sed -n "s/^$1=//p" | head -1
}

expect_rc() {
	what=$1
	want=$2
	got=$3
	if [ "$got" = "$want" ]; then
		echo "  $what: $want"
	else
		note "$what: expected $want, got \"$got\""
	fi
}

await_state() {
	n=0
	while [ $n -lt $TICKS ]; do
		api /state 2> /dev/null | grep -qE "$1" && return 0
		n=$((n + 1))
		tick
	done
	return 1
}

# Wait for a payload in what the callback received on a subject.
await_received() {
	n=0
	while [ $n -lt $TICKS ]; do
		api "/received?subject=$1" 2> /dev/null | grep -q " $2\$" && return 0
		n=$((n + 1))
		tick
	done
	return 1
}

await_file() {
	n=0
	while [ $n -lt $TICKS ]; do
		grep -qE "$2" "$1" 2> /dev/null && return 0
		n=$((n + 1))
		tick
	done
	return 1
}

await_log() {
	await_file "$LOG" "$1"
}

count_log() {
	grep -cE "$1" "$LOG" 2> /dev/null || true
}

# Wait for a line the log holds more of than <count>.
await_more() {
	n=0
	while [ $n -lt $TICKS ]; do
		[ "$(count_log "$1")" -gt "$2" ] && return 0
		n=$((n + 1))
		tick
	done
	return 1
}

# An outside subscriber on a server; its messages land in $WORK/<name>.txt
ext_sub() {
	$CLIENT sub "$1" "$2" "$WORK/$3.txt" &
	echo $! > "$WORK/$3.pid"
	if ! await_file "$WORK/$3.txt" '^READY$'; then
		echo "ci/pubsub.sh: the outside subscriber on $1 never got ready" >&2
		exit 1
	fi
}

disconnects() {
	value_of disconnects "$(api /state | head -1)"
}

# --- the run --------------------------------------------------------------

$CLIENT free "$N1" "$N2" "$M1" "$M2" "$HTTP" || {
	echo "ci/pubsub.sh: a port of $PORT..$HTTP is taken, set PUBSUB_PORT" >&2
	exit 1
}

echo "--- the configuration is read ---"
"$NGINX" -p "$WORK" -c conf/nginx.conf -t

start_nats 1
start_nats 2
start_nginx

if ! await_log "connected to NATS at '127\.0\.0\.1:$N1'" ||
	! await_state '^connected=1 '; then
	note "no connection to the first server"
	grep -v ' closed keepalive ' "$LOG" | tail -20 >&2
	exit 1
fi

ext_sub "$N1" 't.>' ext1

# ci/testmod registers a second client without either callback, so the
# connect above was already a statement about that.

echo "--- the write buffer keeps its pending bytes when it grows ---"
expect_rc "after a partial send and a growth" "rc=0 pending=6 bytes=456789" \
	"$(api /buffer)"

echo "--- nginx publishes, a subscriber outside receives it ---"
expect_rc "publish" 0 "$(value_of rc "$(api "/pub?subject=t.out&data=$TOK-1")")"
if await_file "$WORK/ext1.txt" "^t\.out - $TOK-1\$"; then
	echo "  arrived"
else
	note "the payload never reached the subscriber outside"
fi

expect_rc "publish with a reply subject" 0 \
	"$(value_of rc "$(api "/pub?subject=t.out&reply=t.answer&data=$TOK-2")")"
if await_file "$WORK/ext1.txt" "^t\.out t\.answer $TOK-2\$"; then
	echo "  arrived, with the reply subject"
else
	note "the payload with a reply subject never arrived as sent"
fi

echo "--- an empty payload goes out empty ---"
expect_rc "publish 0 bytes" 0 \
	"$(value_of rc "$(api "/pub?subject=t.out&reply=t.e$TOK&data=")")"
api "/pub?subject=t.out&data=$TOK-2e" > /dev/null
if await_file "$WORK/ext1.txt" " $TOK-2e\$"; then
	if grep -q "^t\.out t\.e$TOK \$" "$WORK/ext1.txt" &&
		! grep -q LEAKED "$WORK/ext1.txt"; then
		echo "  arrived empty"
	else
		grep -n "t\.e$TOK\|LEAKED" "$WORK/ext1.txt" | sed 's/^/  /' >&2
		note "the empty payload did not arrive as an empty one"
	fi
else
	note "the marker behind the empty payload never arrived"
fi

echo "--- a message from outside reaches the callback ---"
# t.old is made first so that it holds the first identifier; the
# identifier is used again after the server change below.
sid_old=$(value_of sid "$(api "/sub?subject=t.old&keep=0")")
sid_in=$(value_of sid "$(api "/sub?subject=t.in")")
case "$sid_old$sid_in" in
*-*|'')
	note "subscribe returned \"$sid_old\" and \"$sid_in\""
	exit 1
	;;
esac
echo "  subscribed, identifiers $sid_old and $sid_in"
$CLIENT subs "$M1" t.in present || note "the server never saw the subscription"
$CLIENT pub "$N1" t.in "$TOK-3"
if await_received t.in "$TOK-3"; then
	got=$(api "/received?subject=t.in" | grep " $TOK-3\$" | cut -d' ' -f2)
	expect_rc "delivered on identifier" "$sid_in" "$got"
else
	note "the callback never got the message"
fi

echo "--- a subscription with a maximum ends after it ---"
sid=$(value_of sid "$(api "/sub?subject=t.max&max=2&keep=0")")
[ "${sid:-0}" -gt 0 ] || note "subscribe returned \"$sid\""
$CLIENT subs "$M1" t.max present || note "the server never saw the subscription"
$CLIENT pub "$N1" t.max "$TOK-4a" t.max "$TOK-4b" t.max "$TOK-4c" t.in "$TOK-4"
if await_received t.in "$TOK-4"; then
	n=$(api "/received?subject=t.max" | grep -c "$TOK-4" || true)
	expect_rc "messages on a subscription with max=2" 2 "$n"
else
	note "the marker behind the three messages never arrived"
fi

echo "--- after unsubscribe nothing arrives ---"
sid_gone=$(value_of sid "$(api "/sub?subject=t.gone")")
$CLIENT subs "$M1" t.gone present || note "the server never saw the subscription"
$CLIENT pub "$N1" t.gone "$TOK-5a"
await_received t.gone "$TOK-5a" || note "nothing arrived while subscribed"
expect_rc "unsubscribe" 0 "$(value_of rc "$(api "/unsub?subject=t.gone")")"
$CLIENT subs "$M1" t.gone absent || note "the server kept the subscription"
$CLIENT pub "$N1" t.gone "$TOK-5b" t.in "$TOK-5c"
if await_received t.in "$TOK-5c"; then
	if api "/received?subject=t.gone" | grep -q "$TOK-5b"; then
		note "a message arrived after unsubscribe"
	else
		echo "  nothing arrived after unsubscribe"
	fi
else
	note "the marker behind the message never arrived"
fi
expect_rc "unsubscribe of an identifier already given up" "$DECLINED" \
	"$(value_of rc "$(api "/unsub?sid=$sid_gone")")"

echo "--- a subject that would end the protocol line is refused ---"
# Taken as it was, this subject carries a second PUB of its own, to a
# subject the caller never named.
expect_rc "publish to a subject with CR LF" "$DECLINED" \
	"$(value_of rc "$(api "/pub?subject=t.forged%202%0D%0Ahi%0D%0APUB%20t.out&data=$TOK-6a")")"
# and this one a reply subject the caller never gave
expect_rc "publish to a subject with a space" "$DECLINED" \
	"$(value_of rc "$(api "/pub?subject=t.out%20t.forged&data=$TOK-6a")")"
api "/pub?subject=t.out&data=$TOK-6b" > /dev/null
if await_file "$WORK/ext1.txt" " $TOK-6b\$"; then
	if grep -qE "t\.forged|$TOK-6a" "$WORK/ext1.txt"; then
		grep -nE "t\.forged|$TOK-6a" "$WORK/ext1.txt" | sed 's/^/  arrived: /' >&2
		note "a message the caller did not publish arrived"
	else
		echo "  nothing went out but the marker"
	fi
else
	note "the marker behind the refused subjects never arrived"
fi
# this one would have been a queue subscription
expect_rc "subscribe to a subject with a space" "$DECLINED" \
	"$(value_of sid "$(api "/sub?subject=t.q%20queue")")"
expect_rc "publish with a reply subject with CR LF" "$DECLINED" \
	"$(value_of rc "$(api "/pub?subject=t.out&reply=t.r%0D%0A&data=$TOK-6c")")"
api "/pub?subject=t.out&data=$TOK-6d" > /dev/null
await_file "$WORK/ext1.txt" " $TOK-6d\$" ||
	note "the marker behind the refused reply subject never arrived"

echo "--- a subject longer than the module takes is refused ---"
long=t.$(printf '%0600d' 0)
expect_rc "subscribe" "$DECLINED" "$(value_of sid "$(api "/sub?subject=$long")")"
expect_rc "publish" "$DECLINED" "$(value_of rc "$(api "/pub?subject=$long&data=x")")"
api "/pub?subject=t.out&data=$TOK-7" > /dev/null
await_file "$WORK/ext1.txt" " $TOK-7\$" ||
	note "the marker behind the long subject never arrived"

echo "--- a payload over the server's max_payload is refused ---"
# The server answers one with -ERR and closes the connection, so the
# module has to say no before it goes out.
expect_rc "publish 70000 bytes to a server taking 65536" "$DECLINED" \
	"$(value_of rc "$(api "/pub?subject=t.out&size=70000")")"
expect_rc "publish exactly 65536 bytes" 0 \
	"$(value_of rc "$(api "/pub?subject=t.big&size=65536")")"
api "/pub?subject=t.out&data=$TOK-8" > /dev/null
await_file "$WORK/ext1.txt" " $TOK-8\$" ||
	note "the marker behind the large payload never arrived"
expect_rc "disconnects so far" 0 "$(disconnects)"

# Skipped under valgrind: every send() of the pending buffer, up to 256 MB,
# is checked byte by byte there, once per publish.
flood=${PUBSUB_FLOOD:-1}
if [ "${PUBSUB_VALGRIND:-0}" = 1 ]; then
	flood=0
	echo "--- a full write buffer: skipped under valgrind ---"
fi
if [ "$flood" = 1 ]; then
	echo "--- a full write buffer is reported, and the stream stays whole ---"
	# The server is stopped, so nothing is read: the socket fills, then
	# the module's buffer, up to its limit of 256 MB.
	kill -STOP "$(cat "$WORK/nats1.pid")"
	out=$(api "/flood?subject=flood.x&size=60000&count=20000")
	sent=$(value_of sent "$out")
	echo "  $sent messages of 60000 bytes taken"
	expect_rc "the publish that did not fit" "$BUSY" "$(value_of rc "$out")"
	[ "${sent:-0}" -gt 0 ] || note "not a single message was taken"
	# Fill what is left with the smallest message there is, 11 bytes on
	# the wire, so that a SUB line of some length cannot fit either.
	out=$(api "/flood?subject=x&size=0&count=100000")
	expect_rc "the empty publish that did not fit" "$BUSY" "$(value_of rc "$out")"
	# Read in the same call as the refusal: a caller cannot take the
	# last 1 KB, which is kept for the PING and the PONG.
	left=$(value_of left "$out")
	if [ "${left:-0}" -ge 1024 ]; then
		echo "  $left bytes left for the keepalive"
	else
		note "only ${left:-0} bytes left in the full buffer, not the 1024 kept for the keepalive"
	fi
	expect_rc "subscribe with the buffer full" "$BUSY" \
		"$(value_of sid "$(api "/sub?subject=t.$(printf '%0100d' 0)")")"
	# The module's own PING goes into the same buffer, every 200 ms here,
	# and has to fit; the error log below says whether it did.  The kernel
	# takes a few bytes on each flush, so that alone would let a module
	# without the room pass now and then: the count of what is left above
	# is the check that decides.  This wait only lets PINGs meet the full
	# buffer.
	sleep 1
	kill -CONT "$(cat "$WORK/nats1.pid")"
	# The buffer drains once the server reads again; until then a
	# publish may be refused the same way, which is the point.
	n=0
	while [ $n -lt $TICKS ]; do
		rc=$(value_of rc "$(api "/pub?subject=t.out&data=$TOK-9")")
		[ "$rc" = "$BUSY" ] || break
		n=$((n + 1))
		tick
	done
	expect_rc "publish behind the full buffer" 0 "$rc"
	if await_file "$WORK/ext1.txt" " $TOK-9\$"; then
		echo "  arrived after everything the buffer held"
	else
		note "the message behind the full buffer never arrived"
	fi
	expect_rc "disconnects so far" 0 "$(disconnects)"
	if grep -q 'attempt to increase NATS buffer size' "$LOG"; then
		note "a PING or PONG found no room in the full buffer"
	else
		echo "  the keepalive still had room"
	fi
fi

# --- connections closed under a callback ---------------------------------
#
# Where the module goes after a close decides what a missing check costs.
# On the first server, with the second one up, a close reconnects at once,
# to the second, and that resets the pool the closed connection lived in
# before the code that caused the close has returned.  On the second, a
# close waits for the reconnect timer and starts over at the first.  The
# order below uses both.

# Wait until the module counts <n> disconnects and is connected again, and
# t.in is back on the server at <port> with monitoring on <monitor>.
await_back() {
	if ! await_state "^connected=1 connects=[0-9]* disconnects=$1 "; then
		note "the module did not come back after the connection was cut"
		api /state | head -1 | sed 's/^/  state: /' >&2
		return 0
	fi
	$CLIENT subs "$3" t.in present || {
		note "t.in was not made again after the cut"
		return 0
	}
	$CLIENT pub "$2" t.in "$4"
	if await_received t.in "$4"; then
		echo "  connected again, t.in delivers"
	else
		note "t.in delivers nothing after the cut"
	fi
}

cut_rc() {
	value_of cut_rc "$(api /state | head -1)"
}

echo "--- a connection closed inside a message handler ---"
# On the first server.  The handler cuts the socket and publishes, so the
# send fails and the connection closes, and the module reconnects to the
# second, while it is still in its read loop with two more messages in
# the same read.
d=$(disconnects)
sid=$(value_of sid "$(api "/sub?subject=t.cut&max=1&keep=0&cut=1")")
[ "${sid:-0}" -gt 0 ] || note "subscribe returned \"$sid\""
$CLIENT subs "$M1" t.cut present || note "the server never saw t.cut"
$CLIENT pub "$N1" t.cut "$TOK-20" t.in "$TOK-20b" t.in "$TOK-20c"
await_back $((d + 1)) "$N2" "$M2" "$TOK-21"
expect_rc "the publish that found the connection gone" "$ERROR" "$(cut_rc)"

echo "--- a connection closed inside the connected callback ---"
# Cut from here, on the second server: the reconnect timer takes the
# module to the first, whose connected callback cuts again, and that
# close goes on to the second at once, from inside the callback.
d=$(disconnects)
expect_rc "cut" 0 "$(value_of rc "$(api "/cut?arm=connect")")"
await_back $((d + 2)) "$N2" "$M2" "$TOK-22"
expect_rc "the publish that found the connection gone" "$ERROR" "$(cut_rc)"

echo "--- a connection closed by the PING the ping timer sends ---"
# On the second server.  The handler's PING is the send that fails; the
# module goes back to the first on the reconnect timer, and the pool of
# the closed connection is reset there, under whatever timer the handler
# set on it afterwards.
d=$(disconnects)
expect_rc "cut" 0 "$(value_of rc "$(api "/cut?arm=ping")")"
await_back $((d + 1)) "$N1" "$M1" "$TOK-23"

echo "--- after the move to the second server, subscribe works again ---"
ext_sub "$N2" 't.>' ext2
first=$(api /state | head -1)
c0=$(value_of connects "$first")
d0=$(value_of disconnects "$first")
r0=$(value_of resubscribed "$first")
was=$(count_log "connected to NATS at '127\.0\.0\.1:$N2'")
dl0=$(count_log "disconnected from NATS at '127\.0\.0\.1:$N1'")
stop_nats 1
if await_more "connected to NATS at '127\.0\.0\.1:$N2'" "${was:-0}" &&
	await_state "^connected=1 connects=$((c0 + 1)) disconnects=$((d0 + 1)) "; then
	echo "  on the second server"
else
	note "the module never reached the second server"
	grep -v ' closed keepalive ' "$LOG" | tail -20 >&2
	exit 1
fi
state=$(api /state)
# The disconnected callback publishes; there is no connection to take it.
expect_rc "publish from the disconnected callback" "$ERROR" \
	"$(value_of disc_rc "$(echo "$state" | head -1)")"
expect_rc "disconnects logged for the move" 1 \
	"$(($(count_log "disconnected from NATS at '127\.0\.0\.1:$N1'") - dl0))"
r1=$(value_of resubscribed "$(echo "$state" | head -1)")
expect_rc "subscriptions made again" 1 "$((r1 - r0))"
sid_new=$(echo "$state" | sed -n 's/^sub t\.in sid=\([0-9-]*\) .*/\1/p')
echo "  t.in now on identifier $sid_new"
$CLIENT subs "$M2" t.in present || note "the second server never saw t.in"
$CLIENT pub "$N2" t.in "$TOK-10"
await_received t.in "$TOK-10" ||
	note "the subscription made again never got a message"
expect_rc "publish" 0 "$(value_of rc "$(api "/pub?subject=t.out&data=$TOK-11")")"
await_file "$WORK/ext2.txt" "^t\.out - $TOK-11\$" ||
	note "the payload never reached the subscriber on the second server"

echo "--- the module sends a PING at the configured interval ---"
# Counted from now on: one PING goes out with CONNECT, every further one
# is the ping timer's, at 200 ms here.
nats2_pings() {
	grep -c '"c-nginx" - <<- \[PING\]' "$WORK/logs/nats2.log" || true
}
p0=$(nats2_pings)
n=0
while [ $n -lt $TICKS ]; do
	[ "$(nats2_pings)" -ge $((p0 + 4)) ] && break
	n=$((n + 1))
	tick
done
if [ "$(nats2_pings)" -ge $((p0 + 4)) ]; then
	echo "  $(($(nats2_pings) - p0)) more on the second server"
else
	note "$(($(nats2_pings) - p0)) PINGs on the second server, at ping 200ms"
fi

echo "--- an identifier from the previous connection is no one else's ---"
# t.old was not made again, and its identifier was the first one.  Handed
# back now it must not end a subscription that took it over.
expect_rc "unsubscribe of identifier $sid_old" "$DECLINED" \
	"$(value_of rc "$(api "/unsub?sid=$sid_old")")"
$CLIENT pub "$N2" t.in "$TOK-12"
await_received t.in "$TOK-12" ||
	note "t.in went deaf after a stale identifier was unsubscribed"

echo "--- without a server, publish and subscribe say so ---"
stop_nats 2
if await_state '^connected=0 '; then
	expect_rc "publish" "$ERROR" "$(value_of rc "$(api "/pub?subject=t.out&data=x")")"
	expect_rc "subscribe" "$ERROR" "$(value_of sid "$(api "/sub?subject=t.none")")"
else
	note "the module never noticed that both servers were gone"
fi

echo "--- nginx survived it and stops cleanly ---"
if kill -0 "$NGINX_PID" 2> /dev/null; then
	kill -QUIT "$NGINX_PID"
	n=0
	while [ $n -lt $TICKS ]; do
		kill -0 "$NGINX_PID" 2> /dev/null || break
		n=$((n + 1))
		tick
	done
	if kill -0 "$NGINX_PID" 2> /dev/null; then
		note "nginx did not stop on QUIT"
	else
		NGINX_PID=
		echo "  yes"
	fi
else
	note "nginx is gone"
fi

if grep -qE '\[alert\]|\[crit\]|\[emerg\]|exited on signal|open socket' "$LOG"; then
	echo "--- the error log complains ---" >&2
	grep -nE '\[alert\]|\[crit\]|\[emerg\]|exited on signal|open socket' "$LOG" |
		head -10 >&2
	fail=1
fi

# Every report valgrind wrote, except for blocks lost that this code did
# not allocate.  A worker of nginx exits without freeing what
# ngx_worker_process_init allocated, its connections and events and the
# environment, and valgrind counts those as lost on every run; a block
# this module or ci/testmod allocated carries their names in its stack.
vg_findings() {
	awk '
	function emit() {
		if (rec != "" &&
		    (rec !~ /lost in loss record/ || rec ~ /ngx_(http_)?nats/))
			printf "%s", rec
		rec = ""
	}
	/^==[0-9]+== $/ { emit(); next }
	{ rec = rec $0 "\n" }
	END { emit() }
	' "$WORK"/logs/valgrind.* 2> /dev/null
}

if [ "${PUBSUB_VALGRIND:-0}" = 1 ]; then
	echo "--- valgrind ---"
	if vg_findings |
		grep -iE "invalid read|invalid write|definitely lost|indirectly lost|uninitialised|uninitialized value|conditional jump|mismatched free"
	then
		note "valgrind reported the lines above"
	else
		echo "  nothing reported"
	fi
fi

[ "$fail" = 0 ] || { echo "ci/pubsub.sh: see above" >&2; exit 1; }
echo "ci/pubsub.sh: all checks passed"
