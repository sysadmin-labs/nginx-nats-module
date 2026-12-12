#!/bin/sh
#
# Drives the module against a server that turns its connect down: does it
# say so, does it say it only once and with the right reason, and can the
# server write a line of its own into the error log through the text it
# sends.
#
# The second half needs a server that answers with something a real
# nats-server cannot be told to send, so it brings its own, in perl: the
# FreeBSD and Linux runners both have one, and the t/ suite needs perl
# anyway.
#
# usage: ci/refused.sh <nginx binary>
#
# Needs nats-server on the path, or in $NATS_SERVER, for the first half.
# Set NATS_LOAD_MODULE to the path of ngx_nats_module.so to test a
# loadable build.

set -eu

NGINX=${1:?path to the nginx binary missing}
WORK=${CI_WORK:-$(cd "$(dirname "$0")/.." && pwd)/ci-work}/refused
PORT=${REFUSED_PORT:-18440}
FAKE=$((PORT + 1))
HTTP=$((PORT + 2))
NATS=${NATS_SERVER:-nats-server}

command -v "$NATS" > /dev/null || {
	echo "ci/refused.sh: $NATS is needed, set NATS_SERVER to its path" >&2
	exit 2
}
command -v perl > /dev/null || {
	echo "ci/refused.sh: perl is needed for the second half" >&2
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

count_log() {
	grep -cE "$1" "$LOG" 2> /dev/null || true
}

await_count() {
	pattern=$1
	want=$2
	n=0
	while [ $n -lt 150 ]; do
		now=$(count_log "$pattern")
		[ "${now:-0}" -ge "$want" ] && return 0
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

write_conf() {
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
$1
    reconnect 500ms;
}

http {
    access_log off;
    server {
        listen 127.0.0.1:$HTTP;
        location / { return 200 "alive"; }
    }
}
CONF
}

stop_nginx() {
	[ -f "$WORK/logs/nginx.pid" ] || return 0
	"$NGINX" -p "$WORK" -c conf/nginx.conf -s stop 2> /dev/null || true
	n=0
	while [ $n -lt 50 ] && [ -f "$WORK/logs/nginx.pid" ]; do
		n=$((n + 1))
		sleep 0.1 2> /dev/null || sleep 1
	done
}

cleanup() {
	stop_nginx
	[ -n "${ns_pid:-}" ] && kill "$ns_pid" 2> /dev/null
	[ -n "${fake_pid:-}" ] && kill "$fake_pid" 2> /dev/null
	return 0
}
trap cleanup EXIT INT TERM

#----------------------------------------------------------------------
# A wrong password has to be reported, and reported once.
#----------------------------------------------------------------------

echo "--- a refused connect is reported ---"

"$NATS" -a 127.0.0.1 -p "$PORT" --user right --pass secret \
	-l "$WORK/logs/nats.log" > /dev/null 2>&1 &
ns_pid=$!

n=0
while [ $n -lt 100 ]; do
	grep -q "Listening for client connections" "$WORK/logs/nats.log" \
		2> /dev/null && break
	n=$((n + 1))
	sleep 0.1 2> /dev/null || sleep 1
done

write_conf "    server 127.0.0.1:$PORT;
    user wrong;
    password alsowrong;"

"$NGINX" -p "$WORK" -c conf/nginx.conf

if await_log "refused the connection, check user and password"; then
	echo "  the reason is in the log"
else
	note "a refused connect left no reason in the log"
fi

if await_log "returned connect error"; then
	echo "  the text the server sent is in the log"
else
	note "the error text the server sent never reached the log"
fi

# Wait for four attempts, then count.  Every attempt used to close the
# connection twice: once with the reason it knew, and once more with
# BAD_PROTOCOL from the caller, which claimed the server had broken the
# protocol when all it did was turn the password down.
if await_count "refused the connection" 4; then
	bad=$(count_log "not the NATS protocol")
	if [ "${bad:-0}" = 0 ]; then
		echo "  and no attempt is blamed on the protocol"
	else
		note "a refused connect was reported as a protocol error $bad times"
	fi
else
	note "fewer than four attempts were reported"
fi

stop_nginx
kill "$ns_pid" 2> /dev/null
ns_pid=

#----------------------------------------------------------------------
# The server must not be able to write a log line of its own.
#----------------------------------------------------------------------

echo "--- the server cannot forge a log line ---"

cat > "$WORK/fake.pl" <<'PERL'
use strict;
use warnings;
use IO::Socket::INET;

my $port = shift;
my $info = "INFO {\"server_id\":\"F\",\"version\":\"9.9.9\","
         . "\"host\":\"127.0.0.1\",\"port\":$port,\"max_payload\":1048576}\r\n";

# A line break inside the error text, and behind it something shaped like
# a line nginx writes itself.
my $err = "-ERR 'Authorization Violation\n"
        . "1970/01/01 00:00:00 [notice] 1#0: FORGEDLINE'\r\n";

my $srv = IO::Socket::INET->new(LocalAddr => '127.0.0.1', LocalPort => $port,
                                Listen => 8, ReuseAddr => 1, Proto => 'tcp')
    or die "listen: $!";

$| = 1;
print "ready\n";

while (my $c = $srv->accept) {
    $c->autoflush(1);
    print $c $info;
    my $buf;
    sysread($c, $buf, 4096);
    print $c $err;
    close $c;
}
PERL

perl "$WORK/fake.pl" "$FAKE" > "$WORK/logs/fake.log" 2>&1 &
fake_pid=$!

n=0
while [ $n -lt 100 ]; do
	grep -q ready "$WORK/logs/fake.log" 2> /dev/null && break
	n=$((n + 1))
	sleep 0.1 2> /dev/null || sleep 1
done

: > "$LOG"
write_conf "    server 127.0.0.1:$FAKE;"
"$NGINX" -p "$WORK" -c conf/nginx.conf

if await_log "FORGEDLINE"; then
	echo "  the text arrives in the log, as it should"
else
	note "the error text never reached the log at all"
fi

# The point: it may appear inside a line of ours, never as a line of its
# own.  Every line nginx writes starts with a date, so a forged line is
# one that starts with the forged date.
forged=$(grep -cE "^1970/01/01 00:00:00 " "$LOG" 2> /dev/null || true)
if [ "${forged:-0}" = 0 ]; then
	echo "  and not as a line of its own"
else
	note "the server wrote $forged log lines of its own"
fi

# No stray empty lines either: the CRLF used to go into the log as well.
empty=$(grep -cE "^$" "$LOG" 2> /dev/null || true)
if [ "${empty:-0}" = 0 ]; then
	echo "  no broken lines in the log"
else
	note "$empty empty lines in the log"
fi

if grep -qE "\[(alert|crit|emerg)\]" "$LOG"; then
	note "nginx logged an alert, crit or emerg"
	grep -E "\[(alert|crit|emerg)\]" "$LOG" >&2
fi

if [ "$fail" = 0 ]; then
	echo "ci/refused.sh: ok"
else
	echo "ci/refused.sh: FAILED" >&2
	echo "--- error.log ---" >&2
	cat "$LOG" >&2
	exit 1
fi
