#!/bin/sh
#
# Drives the module against a real nats-server: does it connect, does it
# say which server and which version, does it fall over to the second
# entry when the first one is gone, and does it find its way back when the
# server returns.
#
# A test suite cannot ask this module anything, because it carries no
# request handler and no variable, so everything here is read out of the
# error log at info level.  That is also why this is a driver and not a
# t/ file: it has to take a server away in the middle of a run.
#
# usage: ci/nats.sh <nginx binary>
#
# Needs nats-server on the path, or in $NATS_SERVER.  Set
# NATS_LOAD_MODULE to the path of ngx_nats_module.so to test a loadable
# build.
#
# Each assertion waits for what it expects instead of sleeping a fixed
# time, so a slow runner makes the run longer and not red.

set -eu

NGINX=${1:?path to the nginx binary missing}
WORK=${CI_WORK:-$(cd "$(dirname "$0")/.." && pwd)/ci-work}/nats
PORT=${NATS_PORT:-18420}
P2=$((PORT + 1))
NATS=${NATS_SERVER:-nats-server}

command -v "$NATS" > /dev/null || {
	echo "ci/nats.sh: $NATS is needed, set NATS_SERVER to its path" >&2
	exit 2
}

rm -rf "$WORK"
mkdir -p "$WORK/conf" "$WORK/logs"

LOG=$WORK/logs/error.log

fail=0
note() {
	echo "  $1" >&2
	fail=1
}

# Wait up to 15 s for a line to turn up in the log.  Everything this
# module does is asynchronous: it connects out of a timer, so "it is not
# there yet" and "it will never be there" look the same for a moment.
await_log() {
	n=0
	while [ $n -lt 150 ]; do
		if grep -qE "$1" "$LOG" 2> /dev/null; then
			return 0
		fi
		n=$((n + 1))
		sleep 0.1 2> /dev/null || sleep 1
	done
	return 1
}

# Count what is in the log now, so that a later assertion can tell a fresh
# line from the one it already saw.
count_log() {
	grep -cE "$1" "$LOG" 2> /dev/null || true
}

await_more() {
	pattern=$1
	was=$2
	n=0
	while [ $n -lt 150 ]; do
		now=$(count_log "$pattern")
		[ "${now:-0}" -gt "$was" ] && return 0
		n=$((n + 1))
		sleep 0.1 2> /dev/null || sleep 1
	done
	return 1
}

ngx_load=
if [ -n "${NATS_LOAD_MODULE:-}" ]; then
	ngx_load="load_module $NATS_LOAD_MODULE;"
fi

ngx_user=
if [ "$(id -u)" = 0 ]; then
	ngx_user="user root $(id -gn);"
fi

# Two servers, so that the fall-over is a statement about the list and not
# about a single entry.  The log has to be at info level: this module says
# what it connected to at that level and nothing below it.
cat > "$WORK/conf/nginx.conf" <<CONF
$ngx_load
$ngx_user
daemon on;
master_process on;
worker_processes 1;
error_log $LOG info;
pid $WORK/logs/nginx.pid;
events { worker_connections 64; }

nats {
    server 127.0.0.1:$PORT;
    server 127.0.0.1:$P2;
    reconnect 500ms;
    ping 2s;
}

http {
    access_log off;
    server {
        listen 127.0.0.1:$((PORT + 10));
        location / { return 200 "alive"; }
    }
}
CONF

stop_all() {
	[ -s "$WORK/logs/nginx.pid" ] && kill "$(cat "$WORK/logs/nginx.pid")" 2> /dev/null
	for f in "$WORK"/nats1.pid "$WORK"/nats2.pid; do
		[ -s "$f" ] && kill "$(cat "$f")" 2> /dev/null
	done
	return 0
}
trap stop_all EXIT

start_nats() {
	which=$1
	port=$2
	"$NATS" -a 127.0.0.1 -p "$port" -P "$WORK/nats$which.pid" \
		-l "$WORK/logs/nats$which.log" -D &
	n=0
	while [ $n -lt 100 ]; do
		[ -s "$WORK/nats$which.pid" ] && return 0
		n=$((n + 1))
		sleep 0.1 2> /dev/null || sleep 1
	done
	echo "ci/nats.sh: nats-server on $port did not come up" >&2
	exit 1
}

stop_nats() {
	which=$1
	[ -s "$WORK/nats$which.pid" ] || return 0
	kill "$(cat "$WORK/nats$which.pid")" 2> /dev/null || true
	n=0
	while [ $n -lt 100 ]; do
		kill -0 "$(cat "$WORK/nats$which.pid")" 2> /dev/null || break
		n=$((n + 1))
		sleep 0.1 2> /dev/null || sleep 1
	done
	rm -f "$WORK/nats$which.pid"
}

echo "--- the configuration is read ---"
"$NGINX" -p "$WORK" -c conf/nginx.conf -t

echo "--- the module connects to the first server ---"
start_nats 1 "$PORT"
"$NGINX" -p "$WORK" -c conf/nginx.conf
if await_log "connected to NATS at '127\.0\.0\.1:$PORT'"; then
	grep -oE "connected to NATS at '[^']*': version='[^']*'" "$LOG" | tail -1 | sed 's/^/  /'
else
	note "no connection to 127.0.0.1:$PORT within 15 s"
	tail -10 "$LOG" >&2
	exit 1
fi

echo "--- it reports the server's version, not a placeholder ---"
ver=$(grep -oE "connected to NATS at '127\.0\.0\.1:$PORT': version='[^']*'" "$LOG" |
	tail -1 | sed "s/.*version='\([^']*\)'.*/\1/")
case $ver in
[0-9]*.[0-9]*.[0-9]*)
	echo "  $ver"
	;;
*)
	note "the version reads \"$ver\", which is not a version"
	;;
esac

echo "--- it falls over to the second server ---"
start_nats 2 "$P2"
stop_nats 1
if await_log "connected to NATS at '127\.0\.0\.1:$P2'"; then
	echo "  took the second entry"
else
	note "the first server went away and the second was never reached"
	tail -15 "$LOG" >&2
fi

echo "--- it comes back when the first server returns ---"
# The module walks the list in order, so the first entry wins again as
# soon as it answers.  Taking the second one away is what makes it look.
was=$(count_log "connected to NATS at '127\.0\.0\.1:$PORT'")
start_nats 1 "$PORT"
stop_nats 2
if await_more "connected to NATS at '127\.0\.0\.1:$PORT'" "${was:-0}"; then
	echo "  back on the first entry"
else
	note "the first server returned and the module stayed away"
	tail -15 "$LOG" >&2
fi

echo "--- no credentials were sent, none were configured ---"
# Without a user directive the CONNECT has to carry neither user nor
# pass.  The server logs what it got at debug level, which is why it runs
# with -D.
if grep -qE '"user":|"pass":' "$WORK/logs/nats1.log" 2> /dev/null; then
	grep -nE '"user":|"pass":' "$WORK/logs/nats1.log" | head -3 >&2
	note "see the lines above"
else
	echo "  none in the server's log"
fi

echo "--- the server survived it ---"
if kill -0 "$(cat "$WORK/logs/nginx.pid")" 2> /dev/null; then
	echo "  yes"
else
	note "nginx is gone"
	tail -20 "$LOG" >&2
fi

if grep -qE '\[alert\]|\[crit\]|\[emerg\]|SIGSEGV|SIGABRT' "$LOG" 2> /dev/null; then
	echo "--- the error log complains ---" >&2
	grep -nE '\[alert\]|\[crit\]|\[emerg\]|SIGSEGV|SIGABRT' "$LOG" | head -10 >&2
	fail=1
fi

[ "$fail" = 0 ] || { echo "ci/nats.sh: see above" >&2; exit 1; }
echo "ci/nats.sh: all checks passed"
