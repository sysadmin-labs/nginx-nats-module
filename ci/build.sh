#!/bin/sh
#
# Build a server that carries this module.  The CI workflows run this:
#
#     ci/build.sh 1.31.11 /tmp/ngx-test
#     TEST_NGINX_BINARY=/tmp/ngx-test/sbin/nginx prove -r t/
#
# The version may be an nginx release ("1.31.11") or a freenginx one
# ("freenginx-1.30.3"); ci/build.sh tells them apart by the prefix.  The
# module is a core module and touches no HTTP interface, so every server
# the ports tree builds is a valid target.
#
# usage: ci/build.sh <version> <install prefix> [mode]
#
#     static    the module built into the binary (the default)
#     dynamic   the module built as a loadable object
#
# nginx lands in $CI_WORK, ./ci-work by default, and is reused on a
# second run.  A warning from this module's own source fails the build.
#
# CI_TEST_MODULE=1 adds ci/testmod, the consumer ci/pubsub.sh drives, in
# the same mode as the module itself.  It is a test fixture and not part
# of what this repository ships.

set -eu

NGINX=${1:?nginx version missing}
PREFIX=${2:?install prefix missing}
MODE=${3:-static}

SRC=$(cd "$(dirname "$0")/.." && pwd)
WORK=${CI_WORK:-$SRC/ci-work}
JOBS=$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)

# Every version and digest comes from one file, so a local run pins what a
# CI run pins.  Not overridable from the environment: a version and its
# digest have to move together.
PINS=$SRC/.github/versions.env
[ -r "$PINS" ] || {
	echo "ci/build.sh: cannot read $PINS" >&2
	exit 1
}
# shellcheck source=../.github/versions.env
. "$PINS"

mkdir -p "$WORK"

case $NGINX in
freenginx-*)
	flavour=freenginx
	release=${NGINX#freenginx-}
	url=https://freenginx.org/download/freenginx-$release.tar.gz
	key=FREENGINX_$(echo "$release" | tr . _)_SHA256
	;;
*)
	flavour=nginx
	release=$NGINX
	url=https://nginx.org/download/nginx-$release.tar.gz
	key=NGINX_$(echo "$release" | tr . _)_SHA256
	;;
esac

tarball=$WORK/$flavour-$release.tar.gz
srcdir=$WORK/$flavour-$release

# The digest is looked up by version, so building another release means
# adding its pin first.  A missing pin fails the build instead of being
# waved through.
eval "want=\${$key:-}"
if [ -z "$want" ]; then
	echo "ci/build.sh: no sha256 for $flavour $release in $PINS" >&2
	echo "ci/build.sh: harvest one with" >&2
	echo "    ci/fetch-verify.sh $url - $tarball" >&2
	exit 1
fi

"$SRC/ci/fetch-verify.sh" "$url" "$want" "$tarball"

rm -rf "$srcdir"
tar xzf "$tarball" -C "$WORK"

case $MODE in
static)
	how=--add-module
	;;
dynamic)
	how=--add-dynamic-module
	;;
*)
	echo "ci/build.sh: unknown mode \"$MODE\"" >&2
	exit 2
	;;
esac

cd "$srcdir"

# the sanitizer workflow builds through this script as well, so that
# there is one build path and not two that drift apart
set --
if [ -n "${CI_CC_OPT:-}" ]; then
	set -- "$@" --with-cc-opt="$CI_CC_OPT"
fi
if [ -n "${CI_LD_OPT:-}" ]; then
	set -- "$@" --with-ld-opt="$CI_LD_OPT"
fi
if [ -n "${CI_TEST_MODULE:-}" ]; then
	set -- "$@" "$how=$SRC/ci/testmod"
fi

echo "== configure ($MODE)"
./configure --prefix="$PREFIX" --with-debug "$how=$SRC" "$@" \
	> "$WORK/configure-$NGINX.log" 2>&1 ||
	{ tail -30 "$WORK/configure-$NGINX.log"; exit 1; }

echo "== make -j$JOBS"
make -j"$JOBS" > "$WORK/make-$NGINX.log" 2>&1 ||
	{ tail -40 "$WORK/make-$NGINX.log"; exit 1; }

if grep -E "(ngx_nats(_comm|_json|_protocol)?|ngx_http_nats_test_module)\.c.*warning" "$WORK/make-$NGINX.log"; then
	echo "ci/build.sh: the compiler warned about this module, see above" >&2
	exit 1
fi

make install > /dev/null
"$PREFIX/sbin/nginx" -v
