#!/usr/bin/env python3
#
# The other end for ci/pubsub.sh: a NATS client that speaks the protocol
# over a plain socket, so that nothing has to be installed from pip, and a
# look at a server's monitoring port.
#
#   natsclient.py sub <port> <subject> <file>
#       Subscribe, write "READY" into <file> once the server has the
#       subscription, then one line per message:
#       "<subject> <reply or -> <payload>".  Runs until it is killed, or
#       for 120 seconds.
#
#   natsclient.py pub <port> <subject> <payload> [<subject> <payload> ...]
#       Publish, in this order and over one connection, and return only
#       when the server has confirmed it read all of it.  One connection
#       is the point: NATS keeps the order of one publisher, so a later
#       message that arrived means an earlier one would have, too.
#
#   natsclient.py subs <monitor port> <subject> present|absent
#       Wait up to 15 seconds until some connection on that server holds
#       a subscription to <subject>, or until none does.
#
#   natsclient.py free <port> [<port> ...]
#       Succeed when nothing listens on any of them.  A server left over
#       from an earlier run would otherwise answer in place of the one
#       this run starts.
#
# Exit status 0 when it did what it was asked, 1 when it timed out, 2 on a
# usage error.

import json
import socket
import sys
import time
import urllib.request

HOST = "127.0.0.1"


def connect(port, timeout=15):
    s = socket.create_connection((HOST, int(port)), timeout=timeout)
    f = s.makefile("rb")
    line = f.readline()
    if not line.startswith(b"INFO "):
        raise SystemExit("natsclient: no INFO from the server: %r" % line)
    s.sendall(b'CONNECT {"verbose":false,"pedantic":false,'
              b'"lang":"python-ci"}\r\n')
    return s, f


def await_pong(s, f):
    s.sendall(b"PING\r\n")
    while True:
        line = f.readline()
        if not line:
            raise SystemExit("natsclient: the server closed the connection")
        if line.startswith(b"PONG"):
            return
        if line.startswith(b"PING"):
            s.sendall(b"PONG\r\n")
        elif line.startswith(b"-ERR"):
            raise SystemExit("natsclient: %s" % line.decode().strip())


def cmd_sub(port, subject, path):
    s, f = connect(port)
    s.sendall(b"SUB %s 1\r\n" % subject.encode())
    await_pong(s, f)
    s.settimeout(120)

    with open(path, "a") as out:
        out.write("READY\n")
        out.flush()

        while True:
            try:
                line = f.readline()
            except socket.timeout:
                return 0
            if not line:
                return 0
            if line.startswith(b"PING"):
                s.sendall(b"PONG\r\n")
                continue
            if not line.startswith(b"MSG "):
                continue

            # MSG <subject> <sid> [reply] <len>
            parts = line.split()
            size = int(parts[-1])
            reply = parts[3].decode() if len(parts) == 5 else "-"
            data = f.read(size + 2)[:size]

            out.write("%s %s %s\n" % (parts[1].decode(), reply,
                                      data.decode("ascii", "replace")))
            out.flush()


def cmd_pub(port, pairs):
    s, f = connect(port)
    for subject, payload in pairs:
        data = payload.encode()
        s.sendall(b"PUB %s %d\r\n%s\r\n" % (subject.encode(), len(data), data))
    await_pong(s, f)
    s.close()
    return 0


def subjects_on(port):
    url = "http://%s:%s/connz?subs=1" % (HOST, port)
    with urllib.request.urlopen(url, timeout=5) as r:
        connz = json.load(r)
    found = set()
    for c in connz.get("connections") or []:
        for sub in c.get("subscriptions_list") or []:
            found.add(sub)
    return found


def cmd_subs(port, subject, want):
    deadline = time.monotonic() + 15
    while True:
        try:
            present = subject in subjects_on(port)
        except OSError:
            present = None
        if present is not None and present == (want == "present"):
            return 0
        if time.monotonic() > deadline:
            return 1
        time.sleep(0.05)


def cmd_free(ports):
    for port in ports:
        try:
            socket.create_connection((HOST, int(port)), timeout=2).close()
        except OSError:
            continue
        sys.stderr.write("natsclient: something listens on %s\n" % port)
        return 1
    return 0


def main(argv):
    if len(argv) >= 5 and argv[1] == "sub":
        return cmd_sub(argv[2], argv[3], argv[4])
    if len(argv) >= 5 and argv[1] == "pub" and len(argv) % 2 == 1:
        rest = argv[3:]
        return cmd_pub(argv[2], list(zip(rest[0::2], rest[1::2])))
    if len(argv) == 5 and argv[1] == "subs" and argv[4] in ("present",
                                                            "absent"):
        return cmd_subs(argv[2], argv[3], argv[4])
    if len(argv) >= 3 and argv[1] == "free":
        return cmd_free(argv[2:])
    sys.stderr.write(__doc__ if __doc__ else "see the comment at the top\n")
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
