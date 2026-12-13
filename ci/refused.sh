#!/bin/sh
#
# Drives the module against a server that turns its connect down: does it
# say so, does it say it only once and with the right reason, and can the
# server write a line of its own into the error log through the text it
# sends or through the version it announces.  A server that refuses is
# retried for as long as nginx runs, so "once" is the point: the same two
# lines every reconnect interval are around 86000 a day.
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

bad=$(count_log "not the NATS protocol")
if [ "${bad:-0}" = 0 ]; then
	echo "  and no attempt is blamed on the protocol"
else
	note "a refused connect was reported as a protocol error $bad times"
fi

# Sit through several reconnect intervals, then count.  The module keeps
# trying for as long as it runs, but the reason goes into the log once:
# it does not change between attempts, and repeating it buries every
# other line.  That the module really did keep trying is on the server's
# own log, which counts an authorization error per attempt.
sleep 3

said=$(count_log "refused the connection")
if [ "${said:-0}" = 1 ]; then
	echo "  and said once, not once per attempt"
else
	note "the same reason went into the log $said times"
fi

tried=$(grep -ciE "authorization violation|authentication error" \
	"$WORK/logs/nats.log" 2> /dev/null || true)
if [ "${tried:-0}" -ge 3 ]; then
	echo "  while the module kept trying ($tried attempts at the server)"
else
	note "the module stopped trying after $tried attempts"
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

stop_nginx
kill "$fake_pid" 2> /dev/null
fake_pid=

#----------------------------------------------------------------------
# INFO carries no mandatory field, and whatever it does carry is the
# server's text.  Neither may reach the log unfiltered, and neither may
# take the worker down.
#----------------------------------------------------------------------

cat > "$WORK/ready.pl" <<'PERL'
use strict;
use warnings;
use IO::Socket::INET;

# Completes the handshake the way a real server does: INFO, then PONG to
# the PING the client sends behind its CONNECT, which is what puts the
# connection into its ready state and writes the "connected" line.
my ($port, $info) = @ARGV;

my $srv = IO::Socket::INET->new(LocalAddr => '127.0.0.1', LocalPort => $port,
                                Listen => 8, ReuseAddr => 1, Proto => 'tcp')
    or die "listen: $!";

$| = 1;
print "ready\n";

while (my $c = $srv->accept) {
    $c->autoflush(1);
    print $c "$info\r\n";
    my $buf;
    sysread($c, $buf, 4096);
    print $c "PONG\r\n";
    sleep 10;
    close $c;
}
PERL

run_ready() {
	what=$1
	info=$2
	port=$3

	perl "$WORK/ready.pl" "$port" "$info" > "$WORK/logs/ready.log" 2>&1 &
	fake_pid=$!

	n=0
	while [ $n -lt 100 ]; do
		grep -q ready "$WORK/logs/ready.log" 2> /dev/null && break
		n=$((n + 1))
		sleep 0.1 2> /dev/null || sleep 1
	done

	: > "$LOG"
	write_conf "    server 127.0.0.1:$port;"
	"$NGINX" -p "$WORK" -c conf/nginx.conf

	if await_log "connected to NATS"; then
		echo "  $what: the connection comes up"
	else
		note "$what: the connection never came up"
	fi

	sleep 1

	if grep -qE "worker process .* exited on signal" "$LOG"; then
		note "$what: the worker died"
		grep -E "exited on signal" "$LOG" >&2
	else
		echo "  $what: and the worker stays up"
	fi

	if grep -qE "\\[(alert|crit|emerg)\\]" "$LOG"; then
		note "$what: nginx logged an alert, crit or emerg"
		grep -E "\\[(alert|crit|emerg)\\]" "$LOG" >&2
	fi

	stop_nginx
	kill "$fake_pid" 2> /dev/null
	fake_pid=
}

echo "--- a server that announces no version ---"

run_ready "no version" \
	'INFO {"server_id":"N","host":"127.0.0.1","port":1,"max_payload":1048576}' \
	$((PORT + 3))

echo "--- a version cannot forge a log line either ---"

# A line break and a line shaped like one of nginx' own, this time in the
# version field, which goes into the log on every successful connect.
run_ready "forged version" \
	'INFO {"server_id":"N","version":"9.9.9\n1970/01/01 00:00:00 [notice] 1#0: VERSIONLINE","host":"127.0.0.1","port":1,"max_payload":1048576}' \
	$((PORT + 4))

forged=$(grep -cE "^1970/01/01 00:00:00 " "$LOG" 2> /dev/null || true)
if [ "${forged:-0}" = 0 ]; then
	echo "  the version wrote no line of its own"
else
	note "the version wrote $forged log lines of its own"
fi

empty=$(grep -cE "^$" "$LOG" 2> /dev/null || true)
if [ "${empty:-0}" = 0 ]; then
	echo "  and no broken lines"
else
	note "$empty empty lines in the log"
fi

if [ "$fail" = 0 ]; then
	echo "ci/refused.sh: ok"
else
	echo "ci/refused.sh: FAILED" >&2
	echo "--- error.log ---" >&2
	cat "$LOG" >&2
	exit 1
fi
