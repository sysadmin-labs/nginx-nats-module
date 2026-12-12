# This module carries no request handler and no variable, so a test block
# cannot ask it anything: every block below either starts a server and
# looks at the error log, or hands the module a configuration it has to
# refuse.  What the module does once a server answers is ci/nats.sh's
# job, because that needs a real nats-server and has to be able to take it
# away in the middle of a run.
#
# The port the blocks point at is deliberately one nothing listens on.
# The module then retries on its reconnect timer, which is a legitimate
# state and leaves "cannot connect to NATS server" in the log at error
# level, which is what several blocks assert on.

use Test::Nginx::Socket 'no_plan';

no_shuffle();
run_tests();

__DATA__

=== TEST 1: a nats block with one server is accepted
--- main_config
nats {
    server 127.0.0.1:18999;
}
--- config
    location /t {
        return 200 "alive";
    }
--- request
GET /t
--- response_body chop
alive



=== TEST 2: the module tries the server it was given
--- main_config
nats {
    server 127.0.0.1:18999;
    reconnect 100ms;
}
--- config
    location /t {
        return 200 "alive";
    }
--- request
GET /t
--- response_body chop
alive
--- error_log
cannot connect to NATS server



=== TEST 3: the retry interval is reported as configured
--- main_config
nats {
    server 127.0.0.1:18999;
    reconnect 1234ms;
}
--- config
    location /t {
        return 200 "alive";
    }
--- request
GET /t
--- response_body chop
alive
--- error_log
will try every 1234 milliseconds



=== TEST 4: a second server makes it say "servers"
--- main_config
nats {
    server 127.0.0.1:18999;
    server 127.0.0.1:18998;
    reconnect 100ms;
}
--- config
    location /t {
        return 200 "alive";
    }
--- request
GET /t
--- response_body chop
alive
--- error_log
cannot connect to NATS servers



=== TEST 5: a nats block without a server is refused
--- main_config
nats {
    reconnect 1s;
}
--- config
    location /t {
        return 200 "alive";
    }
--- must_die
--- error_log
no servers defined inside nats{...} section



=== TEST 6: an empty nats block is refused as well
--- main_config
nats {
}
--- config
    location /t {
        return 200 "alive";
    }
--- must_die
--- error_log
no servers defined inside nats{...} section



=== TEST 7: a server address without a port is accepted, 4222 is the default
--- main_config
nats {
    server 127.0.0.1;
    reconnect 100ms;
}
--- config
    location /t {
        return 200 "alive";
    }
--- request
GET /t
--- response_body chop
alive



=== TEST 8: user and password together may not exceed 512 bytes
--- main_config
nats {
    server 127.0.0.1:18999;
    user xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx;
    password xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx;
}
--- config
    location /t {
        return 200 "alive";
    }
--- must_die
--- error_log
user name and password are too long



=== TEST 9: a user just inside the limit is accepted
--- main_config
nats {
    server 127.0.0.1:18999;
    user xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx;
}
--- config
    location /t {
        return 200 "alive";
    }
--- request
GET /t
--- response_body chop
alive



=== TEST 10: an unknown directive inside the block is refused
--- main_config
nats {
    server 127.0.0.1:18999;
    subject foo;
}
--- config
    location /t {
        return 200 "alive";
    }
--- must_die



=== TEST 11: a directive of the block is refused outside it
--- main_config
server 127.0.0.1:18999;
--- config
    location /t {
        return 200 "alive";
    }
--- must_die



=== TEST 12: server takes exactly one argument
--- main_config
nats {
    server 127.0.0.1:18999 127.0.0.1:18998;
}
--- config
    location /t {
        return 200 "alive";
    }
--- must_die
--- error_log
invalid number of arguments



=== TEST 13: reconnect wants a time and not a word
--- main_config
nats {
    server 127.0.0.1:18999;
    reconnect soon;
}
--- config
    location /t {
        return 200 "alive";
    }
--- must_die
--- error_log
invalid value



=== TEST 14: the nats block does not take arguments
--- main_config
nats upstream {
    server 127.0.0.1:18999;
}
--- config
    location /t {
        return 200 "alive";
    }
--- must_die
--- error_log
invalid number of arguments



=== TEST 15: a ping interval is accepted in seconds
--- main_config
nats {
    server 127.0.0.1:18999;
    ping 45s;
    reconnect 100ms;
}
--- config
    location /t {
        return 200 "alive";
    }
--- request
GET /t
--- response_body chop
alive



=== TEST 16: the server survives a worker that keeps retrying
--- main_config
nats {
    server 127.0.0.1:18999;
    reconnect 50ms;
}
--- config
    location /t {
        return 200 "alive";
    }
--- pipelined_requests eval
["GET /t", "GET /t", "GET /t", "GET /t"]
--- response_body eval
["alive", "alive", "alive", "alive"]
--- no_error_log
[crit]
[alert]
