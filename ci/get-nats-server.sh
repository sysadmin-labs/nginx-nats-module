#!/bin/sh
#
# Fetch the pinned nats-server release and print the path to the binary.
# The module is a client; without a server there is nothing to check
# beyond parsing its own configuration.
#
# usage: eval "NATS_SERVER=$(ci/get-nats-server.sh)"
#    or: ci/get-nats-server.sh > /dev/null && ...
#
# The version and both digests live in .github/versions.env, like every
# other build input.  Platforms other than linux/amd64 and freebsd/amd64
# are not pinned: there, install nats-server from the system's packages
# and point $NATS_SERVER at it.

set -eu

SRC=$(cd "$(dirname "$0")/.." && pwd)
WORK=${CI_WORK:-$SRC/ci-work}/nats-server

# shellcheck source=../.github/versions.env
. "$SRC/.github/versions.env"

case $(uname -s) in
Linux)
	plat=linux-amd64
	want=$NATS_SERVER_LINUX_SHA256
	;;
FreeBSD)
	plat=freebsd-amd64
	want=$NATS_SERVER_FREEBSD_SHA256
	;;
*)
	echo "ci/get-nats-server.sh: no pin for $(uname -s), install" \
	     "nats-server and set NATS_SERVER" >&2
	exit 2
	;;
esac

name=nats-server-v$NATS_SERVER_VERSION-$plat
bin=$WORK/$name/nats-server

if [ -x "$bin" ]; then
	echo "$bin"
	exit 0
fi

mkdir -p "$WORK"
"$SRC/ci/fetch-verify.sh" \
	"https://github.com/nats-io/nats-server/releases/download/v$NATS_SERVER_VERSION/$name.tar.gz" \
	"$want" "$WORK/$name.tar.gz" >&2

tar xzf "$WORK/$name.tar.gz" -C "$WORK"
chmod +x "$bin"
echo "$bin"
