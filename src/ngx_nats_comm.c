/*
 * Copyright 2012-2018 (C) The NATS Authors.
 * 
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * 
 *     http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Based on Nginx source code:
 *              Copyright (C) Igor Sysoev
 *              Copyright (C) Nginx, Inc.
 */

#include "ngx_nats_comm.h"
#include "ngx_nats_protocol.h"
#include "ngx_nats_json.h"

/*
 * Implements communication with the NATS server. Connect, reconnect,
 * sending PINGs, sending messages and processing of the incoming messages.
 */

/*---------------------------------------------------------------------------
 * Forward declarations.
 *--------------------------------------------------------------------------*/

static void ngx_nats_connect(ngx_nats_data_t *nd);
static void ngx_nats_process_reconnect(ngx_nats_data_t *nd);
static void ngx_nats_add_reconnect_timer(ngx_nats_data_t * nd);

static void ngx_nats_connection_init(ngx_nats_connection_t *nc);
static void ngx_nats_flush(ngx_nats_connection_t *nc);
static ngx_int_t ngx_nats_add_message(ngx_nats_connection_t *nc,
                    char *message, size_t size);

static ngx_int_t ngx_nats_get_peer(ngx_peer_connection_t *pc, void *data);
static void ngx_nats_free_peer(ngx_peer_connection_t *pc,
                    void *data, ngx_uint_t state);

static ngx_int_t ngx_nats_conn_err_reported = 0;

/*
 * The reason of the last connection close that was written to the log.
 * A server that refuses every attempt is retried for as long as nginx
 * runs, and without this the same two lines went into the log every
 * reconnect interval, around 86000 of them a day.  Each new reason is
 * reported once, and a connection that comes up resets it.
 */
static ngx_int_t ngx_nats_last_close_reason = -1;

ngx_nats_data_t *ngx_nats_data = NULL;

/*---------------------------------------------------------------------------
 * Implementations.
 *--------------------------------------------------------------------------*/

/*
 * The data block does not come from the pool, so it has to be released
 * by hand.  ngx_nats_buf_free_buf existed from the start and nobody ever
 * called it: valgrind reported both buffers, 4 KB each, as definitely
 * lost.  Hung on the pool the buffer header lives in, and reading
 * buf->buf at cleanup time rather than now, because ngx_nats_buf_ensure
 * reallocates the block.
 */
static void
ngx_nats_buf_cleanup(void *data)
{
    ngx_nats_buf_free_buf((ngx_nats_buf_t *) data);
}


ngx_nats_buf_t *
ngx_nats_buf_create(ngx_pool_t *pool, size_t size)
{
    ngx_nats_buf_t      *buf;
    ngx_pool_cleanup_t  *cln;

    buf = ngx_pcalloc(pool, sizeof(ngx_nats_buf_t));
    if (buf == NULL) {
        return NULL;
    }

    buf->log = pool->log;

    buf->buf = ngx_alloc(size, pool->log);
    if (buf->buf == NULL) {
        return NULL;
    }

    buf->cap = size;

    cln = ngx_pool_cleanup_add(pool, 0);
    if (cln == NULL) {
        ngx_free(buf->buf);
        return NULL;
    }

    cln->handler = ngx_nats_buf_cleanup;
    cln->data    = buf;

    return buf;
}


void
ngx_nats_buf_free_buf(ngx_nats_buf_t *buf)
{
    if (buf->buf != NULL) {
        ngx_free(buf->buf);
    }

    ngx_memzero(buf, sizeof(ngx_nats_buf_t));
}


void
ngx_nats_buf_reset(ngx_nats_buf_t *buf)
{
    buf->pos = 0;
    buf->end = 0;
}


void
ngx_nats_buf_compact(ngx_nats_buf_t *buf)
{
    if (buf->pos == buf->end) {
        buf->pos = 0;
        buf->end = 0;
        return;
    }

    if (buf->pos > 0) {
        ngx_memmove(buf->buf, buf->buf + buf->pos, buf->end - buf->pos);
        buf->end -= buf->pos;
        buf->pos = 0;
    }
}


ngx_int_t
ngx_nats_buf_ensure(ngx_nats_buf_t *buf, size_t size, ngx_int_t compact)
{
    size_t  n, tail, ns, nt;
    u_char *bnew;

    if (buf->pos == buf->end && buf->pos != 0) {
        buf->pos = 0;
        buf->end = 0;
    }

    tail = buf->cap - buf->end;
    if (tail >= size) {
        return NGX_OK;
    }

    if (compact != 0 && buf->pos > 0 && (size <= (tail + buf->pos))) {
        ngx_memmove(buf->buf, buf->buf + buf->pos, buf->end - buf->pos);
        buf->end -= buf->pos;
        buf->pos = 0;
        tail = buf->cap - buf->end;
    }

    if (tail >= size) {
        return NGX_OK;
    }

    if (buf->cap >= NGX_NATS_MAX_MESSAGE_SIZE) {
        ngx_log_error(NGX_LOG_CRIT, buf->log, 0,
        "attempt to increase NATS buffer size to more than maximum of %i",
        (ngx_int_t)NGX_NATS_MAX_MESSAGE_SIZE);
        return NGX_ERROR;
    }

    /* realloc */

    n  = buf->end - buf->pos;       /* current bytes */
    nt = n + size;                  /* total need    */

    ns = buf->cap * 2;
    while(ns < nt) {
        ns <<= 1;       /* checked above cap is limited */
    }

    bnew = ngx_alloc(ns, buf->log);
    if (bnew == NULL) {
        return NGX_ERROR;
    }

    ngx_memcpy(bnew, buf->buf + buf->pos, n);

    ngx_free(buf->buf);

    /*
     * The pending bytes now start the new block, so pos and end have to
     * move with them.  They stayed where they were, which is harmless
     * while pos is 0, as it always is on the read side.  The write
     * buffer has pos above 0 after a partial send, and grown in that
     * state it sent what lay at the old offsets of the new block: the
     * tail of the pending bytes followed by memory nobody wrote, which
     * valgrind reported as uninitialised bytes handed to send().
     */

    buf->buf = bnew;
    buf->cap = ns;
    buf->pos = 0;
    buf->end = n;

    return NGX_OK;
}


/*
 * Copied from ngx_http_upstream.c.
 */
static ngx_int_t
ngx_nats_test_connect(ngx_connection_t *c)
{
    int        err;
    socklen_t  len;

#if (NGX_HAVE_KQUEUE)

    if (ngx_event_flags & NGX_USE_KQUEUE_EVENT)  {
        if (c->write->pending_eof) {
            return NGX_ERROR;
        }

    } else
#endif
    {
        err = 0;
        len = sizeof(int);

        /*
         * BSDs and Linux return 0 and set a pending error in err
         * Solaris returns -1 and sets errno
         */

        if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, (void *) &err, &len)
            == -1)
        {
            err = ngx_errno;
        }

        if (err) {
            return NGX_ERROR;
        }
    }

    return NGX_OK;
}


/*
 * The reason a connection was closed, in words.  The codes existed from
 * the start but never reached the log, so a connection that was refused
 * looked exactly like one that was never answered: nothing at all.
 */
/*
 * Copy a text the server sent into buf, so that it can go into the error
 * log: anything that is not printable becomes a dot, and the text is cut
 * at bufsize.  The text arrives from the network, and it went into the
 * log as it came, which let a NATS server put line breaks into the error
 * log of every nginx that talked to it and write log lines of its own.
 */
static void
ngx_nats_quote_text(u_char *buf, size_t bufsize, u_char *text, size_t len)
{
    size_t  i, n;

    if (bufsize == 0) {
        return;
    }

    n = len < bufsize - 1 ? len : bufsize - 1;

    for (i = 0; i < n; i++) {
        buf[i] = (text[i] >= 0x20 && text[i] < 0x7f) ? text[i] : (u_char) '.';
    }

    buf[n] = 0;
}


static const char *
ngx_nats_reason_text(ngx_int_t reason)
{
    switch (reason) {
    case NGX_NATS_REASON_CONNECT_FAILED:
        return "could not be reached";
    case NGX_NATS_REASON_CONNECT_REFUSED:
        return "refused the connection, check user and password";
    case NGX_NATS_REASON_READ_TIMEOUT:
        return "did not answer in time";
    case NGX_NATS_REASON_WRITE_TIMEOUT:
        return "did not take what was written to it";
    case NGX_NATS_REASON_BAD_PROTOCOL:
        return "sent something that is not the NATS protocol";
    case NGX_NATS_REASON_DISCONNECTED:
        return "disconnected";
    case NGX_NATS_REASON_NO_MEMORY:
        return "could not be served, out of memory";
    default:
        return "was given up on after an internal error";
    }
}


static void
ngx_nats_close_connection(ngx_nats_connection_t *nc, ngx_int_t reason,
                ngx_int_t reconnect)
{
    ngx_connection_t   *c  = nc->pc.connection;
    ngx_nats_data_t    *nd = nc->nd;
    ngx_nats_client_t **pclient;
    ngx_int_t           i, n, immediate, was_ready;

    nd->generation++;

    if (nc->ping_timer.timer_set) {
        ngx_del_timer(&nc->ping_timer);
    }

    if (c->fd != -1) {
        ngx_close_connection(c);
    }

    if (c->read->timer_set) {
        ngx_event_del_timer(c->read);
    }

    if (c->write->timer_set) {
        ngx_event_del_timer(c->write);
    }

    immediate = 0;
    was_ready = (nc->state == NGX_NATS_STATE_READY);

    if (!(nc->state & NGX_NATS_STATE_BYTES_EXCHANGED)) {

        /* reconnect immediately because we simply could not connect */
        immediate = 1;

        ngx_log_error(NGX_LOG_DEBUG, nc->nd->log, 0,
            "cannot connect to NATS at '%V'",
            &nc->server->url);

    } else if (nc->state == NGX_NATS_STATE_READY) {

        ngx_log_error(NGX_LOG_WARN, nc->nd->log, 0,
            "disconnected from NATS at '%V'",
            &nc->server->url);

    } else {

        /*
         * Bytes were exchanged but the connection never became ready:
         * the server answered and then dropped it.  Every refused
         * connect lands here, a wrong user or password above all, and
         * this branch stood empty behind a TODO -- so the module retried
         * for as long as it ran without writing a single line, while the
         * server logged an authentication error on every attempt.
         */
        if (reason != ngx_nats_last_close_reason) {

            ngx_nats_last_close_reason = reason;

            ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
                "NATS at '%V' %s, will keep trying every %d milliseconds",
                &nc->server->url, ngx_nats_reason_text(reason),
                (int) nd->nccf->reconnect_interval);
        }
    }

    /*
     * Every subscription ends with the connection.  The identifiers do
     * not start over, though: next_id went back to 0 here, so the first
     * subscription on the next connection got the identifier the first
     * one on this connection had, and a caller still holding that one
     * ended a subscription it had never made.  Unique for the life of
     * the worker, an old identifier is just unknown, and unsubscribe
     * says so.
     */
    nd->cd.subs.nelts = 0;

    nd->nc = NULL;

    /* clear buffers */
    ngx_nats_buf_reset(nd->nc_read_buf);
    ngx_nats_buf_reset(nd->nc_write_buf);

    /*
     * The clients hear of it only now that the connection is gone from
     * nd.  They were called while nd->nc still pointed at it, READY, so
     * a publish from the disconnected callback was written to the socket
     * just closed: the send failed, the failure closed the connection a
     * second time, from inside the first close, and both went on to
     * reconnect, the outer one on what the inner one had reset, which
     * took the worker down.  Now such a publish is told NGX_ERROR, as at
     * any other moment without a connection.
     */
    if (was_ready) {
        n       = nd->cd.clients.nelts;
        pclient = nd->cd.clients.elts;

        for (i = 0; i < n; i++, pclient++) {
            if ((*pclient)->disconnected) {
                (*pclient)->disconnected(*pclient);
            }
        }
    }

    if (reconnect != 0) {

        /*
         * if we could not connect at all or simply disconnected
         * then try to reconnect immediately.
         * If we did connect and connection broke because of the internal
         * error or bad message from NATS then wait before reconnecting
         * so a poison pill message, or we're out of memory, do not put
         * us into a tight connection loop.
         */

        if (reason == NGX_NATS_REASON_DISCONNECTED || immediate) {

            /* this reconnects immediately */
            ngx_nats_process_reconnect(nd);

        } else {

            /* this runs timer, then reconnects */
            ngx_nats_add_reconnect_timer(nd);

        }
    }
}


static void
ngx_nats_ping_handler(ngx_event_t *ev)
{
    ngx_nats_connection_t  *nc = ev->data;
    ngx_nats_data_t        *nd;
    ngx_uint_t              generation;

    /*
     * This returned at once unless ev->timer_set was on, to keep out of
     * ngx_event_cancel_timers, which the old comment said called it on
     * SIGHUP.  None of the releases built here has that function any
     * more.  And when a timer expires, ngx_event_expire_timers clears
     * timer_set before it calls the handler, so the check held every
     * time: the PING that goes out with CONNECT was the only one ever
     * sent, whatever "ping" said.
     */

    nd = nc->nd;
    generation = nd->generation;

    ngx_nats_add_message(nc, "PING\r\n", 6);
    ngx_nats_flush(nc);

    /*
     * A failed send closes the connection, and the reconnect that
     * follows at once resets the pool nc came from: the timer was then
     * set again on memory that already held, or was about to hold, the
     * next connection, with a handler of NULL.
     */
    if (nd->generation != generation) {
        return;
    }

    ngx_add_timer(&nc->ping_timer, nd->nccf->ping_interval);

    // make sure this timer can be canceled immediately when worker processes
    // exit gracefully
    nc->ping_timer.cancelable = 1;
}


static void
ngx_nats_check_connected(ngx_nats_connection_t *nc)
{
    if (nc->state & NGX_NATS_STATE_BYTES_EXCHANGED) {
        return;
    }

    /*
     * Notice this only means we have successfully sent to or
     * received some bytes from NATS. This does not yet mean
     * we had successful handshake.
     */

    nc->state |= NGX_NATS_STATE_BYTES_EXCHANGED;

    if (!nc->ping_timer.timer_set) {

        nc->ping_timer.handler = ngx_nats_ping_handler;
        nc->ping_timer.log     = nc->nd->log;
        nc->ping_timer.data    = nc;

        ngx_add_timer(&nc->ping_timer, nc->nd->nccf->ping_interval);

        // make sure this timer can be canceled immediately when worker
        // processes exit gracefully
        nc->ping_timer.cancelable = 1;
    }

    ngx_log_error(NGX_LOG_DEBUG, nc->nd->log, 0,
        "connect() to NATS at '%V' succeeded",
        &nc->server->url);
}


static void
ngx_nats_flush(ngx_nats_connection_t *nc)
{
    ngx_connection_t       *c;
    ngx_nats_buf_t         *buf = nc->write_buf;
    size_t                  slen;
    ssize_t                 n;

    slen = buf->end - buf->pos;
    if (slen == 0) {
        buf->pos = 0;
        buf->end = 0;
        return;
    }

    c = nc->pc.connection;

    n = c->send(c, (u_char *) (buf->buf + buf->pos), slen);

    if (n > 0) {

        ngx_nats_check_connected(nc);

        buf->pos += n;

        if (buf->pos == buf->end) {

            buf->pos = 0;
            buf->end = 0;

            if (ngx_handle_write_event(c->write, 0) != NGX_OK) {
                ngx_nats_close_connection(nc,
                            NGX_NATS_REASON_INTERNAL_ERROR, 1);
                return;
            }
        }

        return;
    }

    if (n == NGX_ERROR) {
        ngx_nats_close_connection(nc,
                    NGX_NATS_REASON_DISCONNECTED, 1);
        return;
    }

    if (n == NGX_AGAIN) {

        /* Will need to try send later */

        ngx_add_timer(c->write, 5000);      /* TODO: configurable */

        if (ngx_handle_write_event(c->write, 0) != NGX_OK) {
            ngx_nats_close_connection(nc, NGX_NATS_REASON_INTERNAL_ERROR, 1);
            return;
        }

        return;
    }
}


static ngx_int_t
ngx_nats_add_message(ngx_nats_connection_t *nc, char *message, size_t size)
{
    ngx_int_t               rc;
    ngx_nats_buf_t         *buf = nc->write_buf;

    if (size == 0) {
        size = strlen(message);
        if (size == 0) {
            return NGX_OK;
        }
    }

    rc = ngx_nats_buf_ensure(buf, size, 1);
    if (rc != NGX_OK) {
        return rc;
    }

    ngx_memcpy(buf->buf + buf->end, message, size);
    buf->end += size;

    return NGX_OK;
}


static ngx_int_t
ngx_nats_connection_ready(ngx_nats_connection_t *nc)
{
    ngx_nats_data_t    *nd = nc->nd;
    ngx_log_t          *log = nd->log;
    ngx_nats_client_t **pclient;
    ngx_int_t           i, n;
    ngx_uint_t          generation;
    u_char              vertext[64];

    ngx_nats_conn_err_reported = 0;
    ngx_nats_last_close_reason = -1;

    /*
     * The version string is whatever the server put into its INFO, so it
     * needs the same filter as the error text: unfiltered it could write
     * a log line of its own.  And INFO carries no mandatory field, so a
     * server that sends none at all leaves the pointer NULL, which %V
     * dereferences.
     */

    ngx_nats_quote_text(vertext, sizeof(vertext),
        nc->srv_version != NULL ? nc->srv_version->data : (u_char *) "",
        nc->srv_version != NULL ? nc->srv_version->len : 0);

    /* force logging this regardless of log level */

    n = log->log_level;
    log->log_level = NGX_LOG_INFO;

    ngx_log_error(NGX_LOG_INFO, nd->log, 0,
        "connected to NATS at '%V': version='%s'",
        &nc->server->url, vertext);

    log->log_level = n;     /* restore log level */

    /* Call connected in clients */

    n       = nd->cd.clients.nelts;
    pclient = nd->cd.clients.elts;
    generation = nd->generation;

    for (i = 0; i < n; i++, pclient++) {

        /*
         * Both callbacks are optional, as disconnected always was;
         * connected was called without a look and a client that left it
         * NULL took the worker down on its first connect.
         */
        if ((*pclient)->connected == NULL) {
            continue;
        }

        (*pclient)->connected(*pclient);

        /* the client may have caused the connection to close */
        if (nd->generation != generation) {
            return NGX_ABORT;
        }
    }

    return NGX_OK;
}


static ngx_int_t
ngx_nats_parse_info(ngx_nats_connection_t *nc, ngx_str_t *bytes,
                ngx_nats_msg_t *msg)
{
    ngx_nats_json_value_t      *json;
    ngx_nats_json_field_t      *f;
    ngx_nats_json_object_t     *info;
    ngx_int_t                   rc, n, i;
    u_char                     *name;
    ngx_str_t                   msg_str = { msg->bend - msg->bstart, bytes->data + msg->bstart };

    rc = ngx_nats_json_parse(nc->pool, &msg_str, &json);
    if (rc < 0 || json->type != NGX_NATS_JSON_OBJECT) {
        return NGX_ERROR;
    }

    info = (ngx_nats_json_object_t *) json->value.vobj;
    n = info->fields->nelts;
    f = (ngx_nats_json_field_t *) info->fields->elts;

    for (i = 0; i < n; i++, f++) {

        name = f->name.data;

        if (ngx_strcasecmp(name, (u_char *)"server_id") == 0) {
            if (f->value.type != NGX_NATS_JSON_STRING) {
                return NGX_ERROR;
            }
            nc->srv_id = f->value.value.vstr;   /* in pool */
        }
        else if (ngx_strcasecmp(name, (u_char *)"host") == 0) {
            if (f->value.type != NGX_NATS_JSON_STRING) {
                return NGX_ERROR;
            }
            nc->srv_host = f->value.value.vstr;   /* in pool */
        }
        else if (ngx_strcasecmp(name, (u_char *)"port") == 0) {
            if (f->value.type != NGX_NATS_JSON_INTEGER) {
                return NGX_ERROR;
            }
            nc->srv_port = (ngx_int_t)f->value.value.vint;
        }
        else if (ngx_strcasecmp(name, (u_char *)"version") == 0) {
            if (f->value.type != NGX_NATS_JSON_STRING) {
                return NGX_ERROR;
            }
            nc->srv_version = f->value.value.vstr;
        }
        else if (ngx_strcasecmp(name, (u_char *)"auth_required") == 0) {
            if (f->value.type != NGX_NATS_JSON_BOOLEAN) {
                return NGX_ERROR;
            }
            nc->srv_auth_required = f->value.value.vint == 0 ? 0 : 1;
        }
        else if (ngx_strcasecmp(name, (u_char *)"ssl_required") == 0) {
            if (f->value.type != NGX_NATS_JSON_BOOLEAN) {
                return NGX_ERROR;
            }
            nc->srv_ssl_required = f->value.value.vint == 0 ? 0 : 1;
        }
        else if (ngx_strcasecmp(name, (u_char *)"max_payload") == 0) {
            if (f->value.type != NGX_NATS_JSON_INTEGER) {
                return NGX_ERROR;
            }
            nc->srv_max_payload = (ngx_int_t)f->value.value.vint;
        }
        else if (ngx_strcasecmp(name, (u_char *)"go") == 0) {
            if (f->value.type != NGX_NATS_JSON_STRING) {
                return NGX_ERROR;
            }
            nc->go_version = f->value.value.vstr;   /* in pool */
        }
    }

    return NGX_OK;
}

/*
 * When have time switch to using hash. Currenly we have only
 * a few subscriptions like 4-5 at a time so linear search is
 * not too bad but of course using hash is in order.
 * One day in future, when I'm not so darn overwhelmed with work,
 * I still hope it'll happen :).
 */

ngx_nats_subscription_t *
ngx_nats_get_subscription(ngx_nats_connection_t *nc, ngx_int_t sid)
{
    ngx_nats_subscription_t    *sub;
    ngx_int_t                   i, n;

    n    = nc->nd->cd.subs.nelts;
    sub  = nc->nd->cd.subs.elts;

    for (i = 0; i < n; i++, sub++) {
        if (sub->sid == sid)
            return sub;
    }

    return NULL;
}

ngx_nats_subscription_t *
ngx_nats_add_subscription(ngx_nats_connection_t *nc, ngx_int_t sid)
{
    ngx_nats_subscription_t    *sub;
    ngx_int_t                   i, n;

    n    = nc->nd->cd.subs.nelts;
    sub  = nc->nd->cd.subs.elts;

    for (i = 0; i < n; i++, sub++) {
        if (sub->sid == 0)
            return sub;
    }

    sub = ngx_array_push(&nc->nd->cd.subs);
    if (sub == NULL) {
        return NULL;
    }

    sub->sid = sid;
    return sub;
}

ngx_int_t
ngx_nats_remove_subscription(ngx_nats_connection_t *nc, ngx_int_t sid)
{
    ngx_nats_subscription_t    *sub;
    ngx_int_t                   i, n;

    if (sid == 0) {
        return sid;
    }

    n    = nc->nd->cd.subs.nelts;
    sub  = nc->nd->cd.subs.elts;

    for (i = 0; i < n; i++, sub++) {
        if (sub->sid == sid) {
            sub->sid = 0;
            return sid;
        }
    }

    return 0;
}

static void
ngx_nats_process_msg(ngx_nats_connection_t *nc, ngx_nats_buf_t *buf,
                ngx_nats_msg_t *msg)
{
    ngx_nats_subscription_t    *sub;
    ngx_nats_handle_msg_pt      hm;
    void                       *sub_data;
    ngx_nats_client_t          *client;
    ngx_str_t                  *r = NULL;
    ngx_int_t                   sid;
    ngx_pool_t                 *pool;
    ngx_nats_message_t         *m;

    sid  = msg->sid;

    sub = ngx_nats_get_subscription(nc, sid);
    if (sub == NULL) {
        return;
    }

    if (msg->replyto.len > 0) {
        r = &msg->replyto;
    }

    /* we may remove subscription so cache these */
    hm = sub->handle_msg;
    sub_data = sub->client_subscription_data;
    client = sub->client;

    if (sub->max > 0) {
        sub->recv++;
        if (sub->recv >= sub->max) {
            ngx_nats_remove_subscription(nc, sub->sid);
        }
    }

    pool = ngx_create_pool(NGX_DEFAULT_POOL_SIZE, nc->nd->log);
    if (pool == NULL) {
        ngx_log_error(NGX_LOG_CRIT, nc->nd->log, 0,
                "%s: ngx_create_pool failed", __func__);
        return;
    }

    m = ngx_pcalloc(pool, sizeof(ngx_nats_message_t));
    if (m == NULL) {
        ngx_log_error(NGX_LOG_CRIT, nc->nd->log, 0,
                "%s: ngx_pcalloc failed", __func__);
        goto DONE;
    }

    m->client                   = client;
    m->sid                      = sid;
    m->subject                  = &msg->subject;
    m->replyto                  = r;
    m->pool                     = pool;
    m->client_subscription_data = sub_data;
    m->data.data                = (u_char *) (buf->buf + buf->pos + msg->bstart);
    m->data.len                 = msg->bend - msg->bstart;

    hm(m);

DONE:
    ngx_destroy_pool(pool);
}


/*
 * Returns the length of the message it consumed, NGX_OK when the buffer
 * holds only part of one, or NGX_ABORT when it has closed the connection
 * itself and the caller must not touch it any more.  Every error path in
 * here closes, and every one of them used to return NGX_ERROR, on which
 * ngx_nats_read_from_nats closed a second time with BAD_PROTOCOL: a
 * refused connect was reported correctly and then once more as
 * "sent something that is not the NATS protocol", which is a wrong
 * diagnosis for a wrong password, and the second call ran on a
 * connection that was already gone.
 */
static ngx_int_t
_nats_process_buffer_msg(ngx_nats_connection_t *nc, ngx_nats_buf_t *buf)
{
    ngx_int_t        rc, skip;
    ngx_nats_msg_t   msg;
    ngx_str_t        bytes;
    char            *ce;
    u_char           errtext[256];
    ngx_nats_data_t *nd = nc->nd;
    ngx_uint_t       generation = nd->generation;

    if (buf->pos == buf->end) {
        ngx_nats_buf_compact(buf);
        return NGX_OK;
    }

    bytes.data = buf->buf + buf->pos;
    bytes.len = buf->end - buf->pos;
    rc = ngx_nats_parse(&bytes, &msg);

    skip = rc;      /* save it */

    if (rc <= 0) {

        if (rc == NGX_NATS_PROTO_AGAIN) {

            /* have incomplete message */

            ngx_nats_buf_compact(buf);

            if (buf->end >= (buf->cap - 1)) {

                /*
                    * this means we have full buffer but it doesn't fit
                    * one message, so need to grow the buffer.
                    * TODO: not crucial but if it is MSG message then
                    * we may know by how much to grow the buffer.
                    * I don't have it now so will double the buffer,
                    * possibly several times, but it'll happen only until
                    * the buffer gorws enough, so is OK.
                    */

                if ((nc->srv_max_payload > 0 &&
                        buf->cap >= (size_t)nc->srv_max_payload) ||
                    (buf->cap >= NGX_NATS_MAX_MESSAGE_SIZE)) {

                    /* NATS sent message larger than promised */
                    ngx_log_error(NGX_LOG_CRIT, nc->nd->log, 0,
                        "NATS sent message larger than max payload of %i",
                        buf->cap);

                    ngx_nats_close_connection(nc,
                        NGX_NATS_REASON_BAD_PROTOCOL, 1);

                    return NGX_ABORT;
                }

                /* this will double the buf */
                rc = ngx_nats_buf_ensure(buf, buf->cap - 1, 0);
                if (rc != NGX_OK) {
                    /* out of memory */
                    ngx_log_error(NGX_LOG_CRIT, nc->nd->log, 0,
                        "out of memory receiving NATS message");

                    ngx_nats_close_connection(nc,
                        NGX_NATS_REASON_NO_MEMORY, 1);

                    return NGX_ABORT;
                }
            }

            return NGX_OK;
        }

        if (rc == NGX_NATS_PROTO_ERR_ERROR) {

            ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
                "internal error processing NATS message");

        } else {

            ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
                "NATS at '%V' sent invalid message, error=%d",
                &nc->server->url, (int)rc);

        }

        ngx_nats_close_connection(nc, NGX_NATS_REASON_BAD_PROTOCOL, 1);

        return NGX_ABORT;
    }

    /* handle message */

    if (msg.type == NGX_NATS_MSG_OK) {

        /* ignore all OKs */

    }
    else if (msg.type == NGX_NATS_MSG_ERR) {

        ce = "";

        if ((nc->state & NGX_NATS_STATE_CONNECT_SENT) &&
            !(nc->state & NGX_NATS_STATE_CONNECT_OKAYED)) {
            ce = " connect";
        }

        if (msg.bstart < msg.bend) {

            /*
             * The text the server sent, not the whole read buffer, which
             * is what %V on bytes printed: everything the buffer still
             * held came along, the trailing CRLF included, which is why
             * every refused connect left a broken line in the log.
             */
            ngx_nats_quote_text(errtext, sizeof(errtext),
                        bytes.data + msg.bstart, msg.bend - msg.bstart);

            ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
                "NATS at '%V' "
                "returned%s error: %s",
                &nc->server->url, ce, errtext);
        }
        else {
            ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
                "NATS at '%V' "
                "returned%s error with no message",
                &nc->server->url, ce);
        }

        if ((nc->state & NGX_NATS_STATE_CONNECT_SENT) &&
            !(nc->state & NGX_NATS_STATE_CONNECT_OKAYED)) {

            ngx_nats_close_connection(nc,
                        NGX_NATS_REASON_CONNECT_REFUSED, 1);

            return NGX_ABORT;
        }

        /* TODO: what am I supposed to do about it? */

    }
    else if (msg.type == NGX_NATS_MSG_PING) {

        ngx_nats_add_message(nc, "PONG\r\n", 6);

    }
    else if (msg.type == NGX_NATS_MSG_PONG) {

        if ((nc->state & NGX_NATS_STATE_CONNECT_OKAYED) == 0) {
            nc->state |= NGX_NATS_STATE_CONNECT_OKAYED;

            nc->state = NGX_NATS_STATE_READY;

            ngx_nats_connection_ready(nc);

            /* see below */
            if (nd->generation != generation) {
                return NGX_ABORT;
            }
        }

        /* otherwise just ignore */
    }
    else if (msg.type == NGX_NATS_MSG_INFO) {

        if (msg.bstart >= msg.bend) {

            ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
                "NATS at '%V' sent INFO message with empty text",
                &nc->server->url);

            ngx_nats_close_connection(nc,
                        NGX_NATS_REASON_BAD_PROTOCOL, 1);
            return NGX_ABORT;
        }

        rc = ngx_nats_parse_info(nc, &bytes, &msg);

        if (rc != NGX_OK) {

            ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
                "NATS at '%V' sent invalid INFO message, error=%d",
                &nc->server->url, (int)rc);

            ngx_nats_close_connection(nc,
                        NGX_NATS_REASON_BAD_PROTOCOL, 1);
            return NGX_ABORT;
        }
    }
    else if (msg.type == NGX_NATS_MSG_MSG) {

        ngx_nats_process_msg(nc, buf, &msg);

        /*
         * The handler is the client's code, and whatever it publishes is
         * flushed at once: a send that fails closes the connection right
         * there, and reconnecting resets the buffer and the pool nc lives
         * in.  The loop then went on with buf->pos past buf->end, which
         * made the length of what was left wrap, and with an nc that was
         * freed.  Once the connection is gone, the message is the last
         * one it delivers.
         */
        if (nd->generation != generation) {
            return NGX_ABORT;
        }

    } else {

        ngx_log_error(NGX_LOG_ERR, nc->nd->log, 0,
            "NATS at '%V' sent unsupported message",
            &nc->server->url);

        ngx_nats_close_connection(nc,
                    NGX_NATS_REASON_BAD_PROTOCOL, 1);

        return NGX_ABORT;
    }

    return skip;
}


static ngx_int_t
ngx_nats_process_buffer(ngx_nats_connection_t *nc, ngx_nats_buf_t *buf)
{
    ngx_int_t   rc;

    for ( ;; ) {

        rc = _nats_process_buffer_msg(nc, buf);

        /* Return if rc is NGX_OK or any error, NGX_ABORT included */
        if (rc <= 0) {
            return rc;
        }

        /* Otherwise skip processed message and continue */
        buf->pos += rc;
    }
}

static void
ngx_nats_read_from_nats(ngx_connection_t *c)
{
    ngx_nats_connection_t  *nc   = c->data;
    ngx_nats_buf_t         *rbuf = nc->read_buf;
    ngx_nats_buf_t         *wbuf = nc->write_buf;
    ssize_t                 n;
    size_t                  wlen;
    ngx_int_t               rc;

    wlen = wbuf->end - wbuf->pos;

    for ( ;; ) {

        n = c->recv(c, (u_char *) (rbuf->buf + rbuf->end),
                    rbuf->cap - rbuf->end - 1);

        if (n == NGX_AGAIN) {

            if (ngx_handle_read_event(c->read, 0) != NGX_OK) {
                ngx_nats_close_connection(nc,
                        NGX_NATS_REASON_INTERNAL_ERROR, 1);
                return;
            }

            break;
        }

        if (n == NGX_ERROR || n <= 0) {
            ngx_nats_close_connection(nc, NGX_NATS_REASON_DISCONNECTED, 1);
            return;
        }

        ngx_nats_check_connected(nc);

        rbuf->end += n;

        rc = ngx_nats_process_buffer(nc, rbuf);

        if (rc == NGX_ABORT) {
            /* already closed, with the reason it knew */
            return;
        }

        if (rc != NGX_OK) {
            ngx_nats_close_connection(nc, NGX_NATS_REASON_BAD_PROTOCOL, 1);
            return;
        }
    }

    /*
     * Processing could add messages into write buffer.
     */
    if (wlen < (wbuf->end - wbuf->pos)) {
        ngx_nats_flush(nc);
    }
}


static void
ngx_nats_write_event_handler(ngx_connection_t *c)
{
    ngx_nats_connection_t  *nc = c->data;

    if (c->write->timedout) {
        ngx_nats_close_connection(nc, NGX_NATS_REASON_WRITE_TIMEOUT, 1);
        return;
    }

    if (c->write->timer_set) {
        ngx_del_timer(c->write);
    }

    ngx_nats_connection_init(nc);
    ngx_nats_flush(nc);
}


static void
ngx_nats_read_event_handler(ngx_connection_t *c)
{
    ngx_nats_connection_t   *nc = c->data;

    if (c->read->timedout) {
        ngx_nats_close_connection(nc, NGX_NATS_REASON_READ_TIMEOUT, 1);
        return;
    }

    if (ngx_nats_test_connect(c) != NGX_OK) {
        ngx_nats_close_connection(nc, NGX_NATS_REASON_CONNECT_FAILED, 1);
        return;
    }

    ngx_nats_read_from_nats(c);
}


static void
ngx_nats_connection_handler(ngx_event_t *ev)
{
    ngx_connection_t   *c = ev->data;

    if (ev->write) {
        ngx_nats_write_event_handler(c);
    }
    else {
        ngx_nats_read_event_handler(c);
    }
}


static void
ngx_nats_process_reconnect(ngx_nats_data_t *nd)
{
    if (nd->reconnect_timer.timer_set) {
        ngx_event_del_timer(&nd->reconnect_timer);
    }

    ngx_nats_connect(nd);
}


static void
ngx_nats_reconnect_handler(ngx_event_t *ev)
{
    ngx_nats_data_t *nd = ev->data;

    ngx_nats_process_reconnect(nd);
}


static void
ngx_nats_add_reconnect_timer(ngx_nats_data_t * nd)
{
    nd->reconnect_timer.handler = ngx_nats_reconnect_handler;
    nd->reconnect_timer.log     = nd->nccf->log;
    nd->reconnect_timer.data    = nd;

    if (!nd->reconnect_timer.timer_set) {

        nd->curr_index = -1;
        ngx_add_timer(&nd->reconnect_timer, nd->nccf->reconnect_interval);

        // make sure this timer can be canceled immediately when worker
        // processes exit gracefully
        nd->reconnect_timer.cancelable = 1;
    }
}


static ngx_int_t
ngx_nats_get_peer(ngx_peer_connection_t *pc, void *data)
{
    /* Must exist but I don't use it. */
    return NGX_OK;
}


static void
ngx_nats_free_peer(ngx_peer_connection_t *pc, void *data, ngx_uint_t state)
{
    /* Must exist but I don't use it. */
}

static void
ngx_nats_connection_init(ngx_nats_connection_t *nc)
{
    /* 128 is more than hardcoded string below. Increase when need. */
    u_char  connstr[NGX_NATS_MAS_USER_PASS_LEN + 128];
    u_char *p;

    if (nc->nd->nccf->user.len == 0) {

        p = ngx_snprintf(connstr, sizeof(connstr),
                "CONNECT {\"verbose\":false,\"pedantic\":false,"
                "\"lang\":\"c-nginx\"}\r\nPING\r\n");

    } else {

        p = ngx_snprintf(connstr, sizeof(connstr),
                "CONNECT {\"verbose\":false,\"pedantic\":false,"
                "\"user\":\"%V\",\"pass\":\"%V\","
                "\"lang\":\"c-nginx\"}\r\nPING\r\n",
                &nc->nd->nccf->user, &nc->nd->nccf->password);
    }

    if ((nc->state & NGX_NATS_STATE_CONNECT_SENT) == 0) {

        nc->state |= NGX_NATS_STATE_CONNECT_SENT;

        ngx_nats_add_message(nc, (char*)connstr, (p - connstr));

        return;
    }
}


static ngx_int_t
ngx_nats_connect_loop(ngx_nats_data_t *nd)
{
    ngx_nats_core_conf_t   *nccf;
    ngx_nats_connection_t  *nc;
    ngx_nats_server_t      *ns;
    ngx_addr_t             *a;
    ngx_int_t               rc, n;
    ngx_connection_t       *c = NULL;

    nccf = nd->nccf;

    n = nccf->servers->nelts;

    if (nd->curr_index < 0) {

        /* new reconnect loop */
        nd->curr_index = nd->last_index;
        nd->nconnects++;

    } else {

        if (++nd->curr_index >= n) {
            nd->curr_index = 0;
        }

        if (nd->curr_index == nd->last_index) {

            /*
             * means we tried each server and could not connect
             * to any of them, now sleep and then repeat.
             */

            if (!ngx_nats_conn_err_reported) {

                ngx_nats_conn_err_reported = 1;

                ngx_log_error(NGX_LOG_ERR, nd->log, 0,
                    "cannot connect to NATS server%s, "
                    "will try every %d milliseconds",
                    (u_char*)(n > 1 ? "s" : ""),
                    (int)nccf->reconnect_interval);
            }

            ngx_nats_add_reconnect_timer(nd);

            return NGX_DECLINED;
        }
    }

    ngx_reset_pool(nd->nc_pool);
    ngx_nats_buf_reset(nd->nc_read_buf);
    ngx_nats_buf_reset(nd->nc_write_buf);

    nc = ngx_pcalloc(nd->nc_pool, sizeof(ngx_nats_connection_t));
    if (nc == NULL) {
        return NGX_ERROR;
    }

    nd->nc = nc;
    nc->nd = nd;

    ns = (ngx_nats_server_t *) nccf->servers->elts;
    ns = ns + nd->curr_index;

    a = ns->addrs;  /* TODO: handle multiple addrs? */

    nc->pc.data     = nd;
    nc->pool        = nd->nc_pool;
    nc->read_buf    = nd->nc_read_buf;
    nc->write_buf   = nd->nc_write_buf;
    nc->pc.log      = nccf->log;
#if (NGX_HAVE_KQUEUE)
    /* This prevents Nginx printing:
     * kevent() reported about an closed connection (61: Connection refused)
     * every time connection to NATS fails, it prints only if the error
     * log level is set to INFO which we don't.
     */
    nc->pc.log_error = NGX_ERROR_INFO;
#endif
    nc->pc.sockaddr = a->sockaddr;
    nc->pc.socklen  = a->socklen;
    nc->pc.name     = &ns->url;
    nc->pc.tries    = 1;
    nc->pc.get      = ngx_nats_get_peer;
    nc->pc.free     = ngx_nats_free_peer;

    nc->server = ns;

    rc = ngx_event_connect_peer(&nc->pc);

    if (rc == NGX_BUSY || rc == NGX_ERROR || rc == NGX_DECLINED) {
        return NGX_AGAIN;
    }

    if (rc == NGX_OK || rc == NGX_AGAIN) {

        c = nc->pc.connection;

        c->data = nc;

        c->write->handler   = ngx_nats_connection_handler;
        c->read->handler    = ngx_nats_connection_handler;

        c->log              = nd->log;

        c->read->log        = c->log;
        c->write->log       = c->log;
        /* TODO: do I need SSL? c->pool is for SSL only. */
        if (c->pool != NULL)
            c->pool->log = c->log;
    }

    if (rc == NGX_AGAIN) {
        ngx_add_timer(c->write, 5000);  /* TODO: configurable? */
        return NGX_OK;
    }

    if (rc == NGX_OK) {
        /* Connected right here. */
        ngx_nats_connection_init(nc);
        ngx_nats_flush(nc);
        return NGX_OK;
    }

    return NGX_OK;
}

static void
ngx_nats_connect(ngx_nats_data_t *nd)
{
    ngx_int_t   rc;

    for ( ;; ) {

        /*
         * If this returns NGX_AGAIN then must call again to try
         * another server. Otherwise break because we either connected
         * or all servers failed and the retry timer was set.
         */
        rc = ngx_nats_connect_loop(nd);

        if (rc != NGX_AGAIN) {
            break;
        }
    }
}

/*
 * Called on worker process init. Initiates connecting to NATS.
 */
ngx_int_t
ngx_nats_init(ngx_nats_core_conf_t *nccf)
{
    ngx_nats_data_t  *nd;

    nd = (ngx_nats_data_t *) nccf->data;

    ngx_nats_data = nd;

    nd->log = nccf->log;

    /*
     * Connecting from init_process is only sound because config puts
     * both modules behind ngx_event_core_module, whose own init_process
     * builds the connection pool and the timer tree; see the comment
     * there.  If it fails it sets the retry timer and comes back.
     */
    ngx_nats_connect(nd);

    return NGX_OK;
}

void
ngx_nats_exit(ngx_nats_core_conf_t *nccf)
{
    ngx_nats_data_t  *nd = (ngx_nats_data_t *) nccf->data;

    /*
     * The connection has to go here.  This function only cleared the
     * global pointer, so the socket survived the cycle: on every reload
     * and on every worker shutdown nginx found it and said "open socket
     * left in connection", and a build with --with-debug aborted the
     * worker over it.  Closing without reconnecting is the point, the
     * cycle this connection belongs to is going away.
     */
    if (nd != NULL) {

        if (nd->reconnect_timer.timer_set) {
            ngx_del_timer(&nd->reconnect_timer);
        }

        if (nd->nc != NULL && nd->nc->pc.connection != NULL) {
            ngx_nats_close_connection(nd->nc,
                        NGX_NATS_REASON_DISCONNECTED, 0);
        }
    }

    ngx_nats_data = NULL;
}

/*---------------------------------------------------------------------------
 * Client functions.
 *--------------------------------------------------------------------------*/

/*
 * A subject goes onto the protocol line as it is, so it must not hold
 * what ends a field or the line.  A space made "PUB a b 5" a message to
 * "a" with "b" to reply to, and "SUB a b 1" a queue subscription; a CR LF
 * ended the line and let whatever followed be a protocol message of its
 * own, a PUB to any subject included.  Whatever a consumer takes from a
 * request and hands on as a subject could do that.
 */
static ngx_int_t
ngx_nats_check_subject(ngx_str_t *subject)
{
    size_t  i;

    if (subject->len == 0) {
        return NGX_DECLINED;
    }

    for (i = 0; i < subject->len; i++) {
        if (subject->data[i] <= ' ' || subject->data[i] == 0x7f) {
            return NGX_DECLINED;
        }
    }

    return NGX_OK;
}


/*
 * Make room for one whole protocol message in the write buffer before
 * any of it is written, so that a message either goes in complete or not
 * at all.  Publish used to add the header, then the payload, then the
 * CR LF, each on its own: when the payload did not fit, the header stayed
 * behind, and the next message was read by the server as the rest of
 * that payload.  The stream was broken from there on.
 *
 * The buffer holds what the socket did not take yet.  Its limit is
 * NGX_NATS_MAX_MESSAGE_SIZE, and a message that would take it past that
 * is refused with NGX_BUSY, which tells the caller "later" rather than
 * "not connected": the buffer drains as the server reads.
 *
 * The last NGX_NATS_CONTROL_ROOM bytes are not given to callers.  The
 * PONG that answers the server's PING goes into the same buffer, and so
 * does the module's own PING; with callers allowed up to the last byte a
 * full buffer turned either into a crit line, "attempt to increase NATS
 * buffer size", and a keepalive that was never sent.
 */

#define NGX_NATS_CONTROL_ROOM   1024
#define NGX_NATS_CALLER_LIMIT   (NGX_NATS_MAX_MESSAGE_SIZE - NGX_NATS_CONTROL_ROOM)

static ngx_int_t
ngx_nats_reserve(ngx_nats_connection_t *nc, size_t size)
{
    ngx_nats_buf_t  *buf = nc->write_buf;
    size_t           pending;

    pending = buf->end - buf->pos;

    if (size > NGX_NATS_CALLER_LIMIT
        || pending > NGX_NATS_CALLER_LIMIT - size)
    {
        return NGX_BUSY;
    }

    return ngx_nats_buf_ensure(buf, size, 1);
}

ngx_int_t
ngx_nats_add_client(ngx_nats_client_t *client)
{
    ngx_nats_data_t            *nd = ngx_nats_data;
    ngx_nats_client_data_t     *cd;
    ngx_nats_client_t         **c;

    if (nd == NULL) {
        return NGX_ABORT;   /* nats not defined in the config */
    }

    cd = &nd->cd;

    c = ngx_array_push(&cd->clients);
    if (c == NULL) {
        return NGX_ERROR;
    }

    *c = client;

    if (nd->nc == NULL) {
        return NGX_OK;
    }

    if (nd->nc->state != NGX_NATS_STATE_READY) {
        return NGX_OK;
    }

    if (client->connected) {
        client->connected(client);
    }

    return NGX_OK;
}


ngx_int_t
ngx_nats_publish(ngx_nats_client_t *client, ngx_str_t *subject,
            ngx_str_t *replyto, u_char *data, ngx_uint_t len)
{
    ngx_nats_data_t        *nd = ngx_nats_data;
    ngx_nats_connection_t  *nc;
    u_char                  header[512+64];   /* TODO: !! */
    u_char                 *p;
    ngx_int_t               rc;
    ngx_uint_t              generation;

    if (nd == NULL) {
        return NGX_ABORT;   /* nats not defined in the config */
    }

    if (nd->nc == NULL) {
        return NGX_ERROR;       /* not connected    */
    }

    nc = nd->nc;

    if (nc->state != NGX_NATS_STATE_READY) {
        return NGX_ERROR;       /* not connected    */
    }

    if (subject == NULL) {
        return NGX_ERROR;
    }

    if (replyto != NULL && replyto->len == 0) {
        replyto = NULL;
    }

    if (ngx_nats_check_subject(subject) != NGX_OK
        || (replyto != NULL && ngx_nats_check_subject(replyto) != NGX_OK))
    {
        return NGX_DECLINED;
    }

    /*
     * A payload over what the server announced in INFO is answered with
     * -ERR 'Maximum Payload Violation' and a closed connection, which
     * took every subscription with it for the sake of one message.
     */
    if (nc->srv_max_payload > 0 && len > (ngx_uint_t) nc->srv_max_payload) {
        return NGX_DECLINED;
    }

    if (replyto != NULL) {
        if (subject->len + replyto->len > 512) {
            return NGX_DECLINED;
        }
        p = ngx_snprintf(header, sizeof(header),
                "PUB %V %V %ui\r\n",
                subject, replyto, len);
    } else {
        if (subject->len > 512) {
            return NGX_DECLINED;
        }
        p = ngx_snprintf(header, sizeof(header),
                "PUB %V %ui\r\n",
                subject, len);
    }

    rc = ngx_nats_reserve(nc, (p - header) + (size_t) len + 2);
    if (rc != NGX_OK) {
        return rc;
    }

    /*
     * With the room reserved, none of these can fail.  The payload only
     * when there is one: ngx_nats_add_message takes a size of 0 to mean
     * "up to the NUL", so an empty payload put strlen(data) bytes on the
     * wire behind a header that announced none, read from memory the
     * caller never offered.
     */

    ngx_nats_add_message(nc, (char *) header, (p - header));

    if (len > 0) {
        ngx_nats_add_message(nc, (char *) data, (size_t) len);
    }

    ngx_nats_add_message(nc, "\r\n", 2);

    generation = nd->generation;

    ngx_nats_flush(nc);

    /* the send failed and the connection, the message with it, is gone */
    if (nd->generation != generation) {
        return NGX_ERROR;
    }

    return NGX_OK;
}


ngx_int_t
ngx_nats_subscribe(ngx_nats_client_t *client, ngx_str_t *subject,
        ngx_int_t max, ngx_nats_handle_msg_pt handle_msg,
        void *client_subscription_data)
{
    ngx_nats_data_t            *nd = ngx_nats_data;
    ngx_nats_connection_t      *nc;
    ngx_nats_client_data_t     *cd;
    ngx_nats_subscription_t    *sub;
    u_char                      header[512+128];  /* SUB and UNSUB */
    u_char                     *p;
    ngx_int_t                   sid, rc;
    ngx_uint_t                  generation;

    if (nd == NULL) {
        return NGX_ABORT;   /* nats not defined in the config */
    }

    if (nd->nc == NULL) {
        return NGX_ERROR;       /* not connected    */
    }

    nc = nd->nc;

    if (nc->state != NGX_NATS_STATE_READY) {
        return NGX_ERROR;       /* not connected    */
    }

    /*
     * Publish has always refused a subject over 512 bytes; subscribe did
     * not, and ngx_snprintf cut the line at the size of header, CR LF and
     * all, so the server read the next message as part of this one.
     */
    if (subject == NULL || subject->len > 512
        || ngx_nats_check_subject(subject) != NGX_OK)
    {
        return NGX_DECLINED;
    }

    cd = &nd->cd;

    sid = cd->next_id + 1;

    /* no queue support for now... */
    p = ngx_snprintf(header, sizeof(header), "SUB %V %ui\r\n", subject, sid);

    if (max > 0) {
        p = ngx_snprintf(p, header + sizeof(header) - p,
                         "UNSUB %ui %ui\r\n", sid, max);
    }

    /*
     * Room first, the subscription second: it used to be registered
     * before the line was written, and a line that did not fit left a
     * subscription behind that the server never heard of.
     */
    rc = ngx_nats_reserve(nc, p - header);
    if (rc != NGX_OK) {
        return rc;
    }

    sub = ngx_nats_add_subscription(nc, sid);
    if (sub == NULL) {
        return NGX_ERROR;
    }

    cd->next_id = sid;

    sub->client                     = client;
    sub->handle_msg                 = handle_msg;
    sub->client_subscription_data   = client_subscription_data;
    sub->sid                        = sid;
    sub->max                        = max;
    sub->recv                       = 0;

    ngx_nats_add_message(nc, (char *) header, (p - header));

    generation = nd->generation;

    ngx_nats_flush(nc);

    /* closed in the flush, and the subscription went with it */
    if (nd->generation != generation) {
        return NGX_ERROR;
    }

    return sid;
}


ngx_int_t
ngx_nats_unsubscribe(ngx_nats_client_t *client, ngx_int_t sid)
{
    ngx_nats_data_t            *nd = ngx_nats_data;
    ngx_nats_connection_t      *nc;
    u_char                      header[512+64];   /* TODO: !! */
    u_char                     *p;
    ngx_int_t                   rc, removed;

    if (sid == 0) {
        return NGX_DECLINED;
    }

    if (nd == NULL) {
        return NGX_ABORT;   /* nats not defined in the config */
    }

    if (nd->nc == NULL) {
        return NGX_ERROR;       /* not connected    */
    }

    nc = nd->nc;

    if (nc->state != NGX_NATS_STATE_READY) {
        return NGX_ERROR;       /* not connected    */
    }

    if (ngx_nats_get_subscription(nc, sid) == NULL) {
        return NGX_DECLINED;
    }

    p = ngx_snprintf(header, sizeof(header), "UNSUB %ui\r\n",  sid);

    /* a subscription stays as long as its UNSUB cannot go out */
    rc = ngx_nats_reserve(nc, p - header);
    if (rc != NGX_OK) {
        return rc;
    }

    removed = ngx_nats_remove_subscription(nc, sid);
    if (removed == 0) {
        return NGX_DECLINED;
    }

    ngx_nats_add_message(nc, (char *) header, (p - header));

    ngx_nats_flush(nd->nc);

    return NGX_OK;
}


static uint32_t
_nats_rand4(uint32_t a, uint32_t b, uint32_t c, uint32_t d)
{
    return ((((a * 31) + b) * 31) + c) * 31 + d;
}

/* TODO: change impl when we'll get SFMT? */
ngx_int_t
ngx_nats_create_inbox(u_char *buf, size_t bufsize)
{
    ngx_time_t     *tp;
    ngx_addr_t     *local_ip;
    u_char         *pend;
    size_t          i;
    uint32_t        partA, partB, partC, partD, ipvar;
    uint32_t        r1, r2, r3, r4;

    if (bufsize < 34) {
        return NGX_ERROR;
    }

    ngx_time_update();
    tp = ngx_timeofday();

    local_ip = ngx_nats_get_local_ip();

    ipvar = 0;

    if (local_ip != NULL) {
        for (i = 0; i < local_ip->name.len; i++) {
            ipvar = (ipvar * 31) + (uint32_t)local_ip->name.data[i];
        }
    }

    ngx_nats_init_random();

    r1 = (uint32_t) ngx_nats_next_random();
    r2 = (uint32_t) ngx_nats_next_random();
    r3 = (uint32_t) ngx_nats_next_random();
    r4 = (uint32_t) ngx_nats_next_random();

    partA = _nats_rand4(ipvar, r1, (uint32_t)ngx_pid, (uint32_t)tp->msec);
    partB = _nats_rand4(ipvar, r2, (uint32_t)ngx_pid, (uint32_t)tp->sec);
    partC = _nats_rand4(ipvar, r3, (uint32_t)tp->sec, (uint32_t)tp->msec);
    partD = (uint32_t) (r4 & 0x00ff);   /* 1 byte only */

    pend = ngx_snprintf(buf, bufsize, "_INBOX.%08xD%08xD%08xD%02xD", partA, partB, partC, partD);

    *pend = 0;

    return (ngx_int_t)(pend - buf);
}


