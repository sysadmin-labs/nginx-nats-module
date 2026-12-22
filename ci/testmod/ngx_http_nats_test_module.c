/*
 * A consumer of the interface in src/ngx_nats.h, for ci/pubsub.sh only.
 *
 * The NATS module carries no request handler, so without a second module
 * nothing ever calls ngx_nats_publish() or ngx_nats_subscribe().  This
 * one turns the interface into locations that a driver can call with
 * curl:
 *
 *     nats_test pub;        ?subject=&data= or &size=, optional &reply=
 *     nats_test sub;        ?subject=, optional &max= and &keep=0
 *     nats_test unsub;      ?subject= or ?sid=
 *     nats_test flood;      ?subject=&size=&count=, and what is left
 *     nats_test state;
 *     nats_test received;   optional ?subject=
 *     nats_test buffer;     grows a buffer that is partly sent
 *     nats_test cut;        ?arm=connect or ?arm=ping, see below
 *
 * A subscription made with &cut=1 cuts the connection from inside its
 * message handler and publishes after it, so that the send fails and the
 * connection closes while the NATS module is still inside its read loop.
 * Every answer is plain text, "rc=<n>" or "sid=<n>" with what the
 * interface returned, so that the driver checks return codes and not a
 * status the module made up.  A subscription made with keep=1, the
 * default, is made again from the connected callback after the
 * connection changed, the way a real consumer has to: the NATS module
 * drops every subscription when a connection ends.
 *
 * The disconnected callback publishes, as a consumer saying goodbye
 * might, and keeps what that returned.  A second client registers with
 * neither callback; both are optional.
 *
 * State is per worker; the driver runs one.
 */

#include <ngx_config.h>
#include <ngx_core.h>
#include <ngx_http.h>

#include "ngx_nats.h"
#include "ngx_nats_comm.h"

#include <sys/socket.h>


/* the NATS module's own state, for the hooks that cut its connection */
extern ngx_nats_data_t  *ngx_nats_data;


#define NGX_HTTP_NATS_TEST_SUBS     16
#define NGX_HTTP_NATS_TEST_KEEP     1024    /* bytes kept of a payload */


typedef enum {
    NGX_HTTP_NATS_TEST_PUB = 1,
    NGX_HTTP_NATS_TEST_SUB,
    NGX_HTTP_NATS_TEST_UNSUB,
    NGX_HTTP_NATS_TEST_FLOOD,
    NGX_HTTP_NATS_TEST_STATE,
    NGX_HTTP_NATS_TEST_RECEIVED,
    NGX_HTTP_NATS_TEST_BUFFER,
    NGX_HTTP_NATS_TEST_CUT
} ngx_http_nats_test_op_e;


typedef struct {
    ngx_uint_t      used;
    ngx_uint_t      cut;
    ngx_uint_t      keep;
    ngx_int_t       max;
    ngx_int_t       sid;
    ngx_str_t       subject;            /* in the worker's pool */
} ngx_http_nats_test_sub_t;


typedef struct {
    ngx_str_t       subject;
    ngx_int_t       sid;
    size_t          len;                /* as received */
    ngx_str_t       data;               /* at most ..._KEEP bytes of it */
} ngx_http_nats_test_msg_t;


typedef struct {
    ngx_flag_t      enabled;
} ngx_http_nats_test_main_conf_t;


typedef struct {
    ngx_uint_t      op;
} ngx_http_nats_test_loc_conf_t;


static ngx_int_t ngx_http_nats_test_init_process(ngx_cycle_t *cycle);
static void ngx_http_nats_test_exit_process(ngx_cycle_t *cycle);
static void *ngx_http_nats_test_create_main_conf(ngx_conf_t *cf);
static void *ngx_http_nats_test_create_loc_conf(ngx_conf_t *cf);
static char *ngx_http_nats_test(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);


static ngx_pool_t                *ngx_http_nats_test_pool;
static ngx_array_t               *ngx_http_nats_test_msgs;
static ngx_http_nats_test_sub_t   ngx_http_nats_test_subs[NGX_HTTP_NATS_TEST_SUBS];
static ngx_nats_client_t          ngx_http_nats_test_client;
static ngx_nats_client_t          ngx_http_nats_test_bare_client;
static ngx_uint_t                 ngx_http_nats_test_registered;

static ngx_uint_t                 ngx_http_nats_test_connected_now;
static ngx_uint_t                 ngx_http_nats_test_connects;
static ngx_uint_t                 ngx_http_nats_test_disconnects;
static ngx_uint_t                 ngx_http_nats_test_resubscribed;
static ngx_uint_t                 ngx_http_nats_test_resubscribe_failed;
static ngx_uint_t                 ngx_http_nats_test_cut_on_connect;
static ngx_uint_t                 ngx_http_nats_test_cuts;
static ngx_int_t                  ngx_http_nats_test_cut_rc;
static ngx_int_t                  ngx_http_nats_test_disc_rc;
static ngx_uint_t                 ngx_http_nats_test_in_disconnected;


static ngx_command_t  ngx_http_nats_test_commands[] = {

    { ngx_string("nats_test"),
      NGX_HTTP_LOC_CONF|NGX_CONF_TAKE1,
      ngx_http_nats_test,
      NGX_HTTP_LOC_CONF_OFFSET,
      0,
      NULL },

      ngx_null_command
};


static ngx_http_module_t  ngx_http_nats_test_module_ctx = {
    NULL,                                  /* preconfiguration */
    NULL,                                  /* postconfiguration */

    ngx_http_nats_test_create_main_conf,   /* create main configuration */
    NULL,                                  /* init main configuration */

    NULL,                                  /* create server configuration */
    NULL,                                  /* merge server configuration */

    ngx_http_nats_test_create_loc_conf,    /* create location configuration */
    NULL                                   /* merge location configuration */
};


ngx_module_t  ngx_http_nats_test_module = {
    NGX_MODULE_V1,
    &ngx_http_nats_test_module_ctx,        /* module context */
    ngx_http_nats_test_commands,           /* module directives */
    NGX_HTTP_MODULE,                       /* module type */
    NULL,                                  /* init master */
    NULL,                                  /* init module */
    ngx_http_nats_test_init_process,       /* init process */
    NULL,                                  /* init thread */
    NULL,                                  /* exit thread */
    ngx_http_nats_test_exit_process,       /* exit process */
    NULL,                                  /* exit master */
    NGX_MODULE_V1_PADDING
};


/*
 * Take the connection away under the module's feet: after shutdown() the
 * next send() fails with EPIPE, and the next read finds the end.  What a
 * peer that resets the connection does, at a moment of the test's
 * choosing.
 */
static ngx_int_t
ngx_http_nats_test_cut_socket(void)
{
    ngx_connection_t  *c;

    if (ngx_nats_data == NULL || ngx_nats_data->nc == NULL) {
        return NGX_DECLINED;
    }

    c = ngx_nats_data->nc->pc.connection;

    if (c == NULL || c->fd == (ngx_socket_t) -1) {
        return NGX_DECLINED;
    }

    if (shutdown(c->fd, SHUT_RDWR) == -1) {
        return NGX_ERROR;
    }

    ngx_http_nats_test_cuts++;

    return NGX_OK;
}


/*
 * Cut, then publish, so that the flush inside the publish is what finds
 * the connection gone and closes it: from inside whichever callback this
 * runs in.  What the publish returned is kept for /state.
 */
static void
ngx_http_nats_test_cut_and_publish(ngx_nats_client_t *client)
{
    ngx_str_t  subject = ngx_string("t.after-cut");

    if (ngx_http_nats_test_cut_socket() != NGX_OK) {
        ngx_http_nats_test_cut_rc = 1;      /* nothing to cut */
        return;
    }

    ngx_http_nats_test_cut_rc = ngx_nats_publish(client, &subject, NULL,
                                                 (u_char *) "x", 1);
}


/*
 * Callbacks the NATS module calls.
 */

static void
ngx_http_nats_test_handle_msg(ngx_nats_message_t *m)
{
    ngx_http_nats_test_sub_t  *s = m->client_subscription_data;
    ngx_http_nats_test_msg_t  *msg;
    size_t                     n;

    if (ngx_http_nats_test_msgs == NULL) {
        return;
    }

    msg = ngx_array_push(ngx_http_nats_test_msgs);
    if (msg == NULL) {
        return;
    }

    msg->sid = m->sid;
    msg->len = m->data.len;

    msg->subject.len = m->subject->len;
    msg->subject.data = ngx_pstrdup(ngx_http_nats_test_pool, m->subject);

    n = ngx_min(m->data.len, NGX_HTTP_NATS_TEST_KEEP);
    msg->data.len = n;
    msg->data.data = ngx_pnalloc(ngx_http_nats_test_pool, n + 1);

    if (msg->subject.data == NULL || msg->data.data == NULL) {
        ngx_http_nats_test_msgs->nelts--;
        return;
    }

    ngx_memcpy(msg->data.data, m->data.data, n);

    ngx_log_error(NGX_LOG_INFO, ngx_cycle->log, 0,
                  "nats test: message on sid %i for \"%V\", %uz bytes",
                  m->sid, s ? &s->subject : &msg->subject, m->data.len);

    if (s != NULL && s->cut) {
        s->cut = 0;
        ngx_http_nats_test_cut_and_publish(m->client);
    }
}


static void
ngx_http_nats_test_connected(ngx_nats_client_t *client)
{
    ngx_http_nats_test_sub_t  *s;
    ngx_uint_t                 i;
    ngx_int_t                  sid;

    ngx_http_nats_test_connected_now = 1;
    ngx_http_nats_test_connects++;

    /*
     * The NATS module forgets every subscription when the connection
     * ends, so a consumer has to make them again from here.
     */

    for (i = 0; i < NGX_HTTP_NATS_TEST_SUBS; i++) {
        s = &ngx_http_nats_test_subs[i];

        if (!s->used || !s->keep) {
            continue;
        }

        sid = ngx_nats_subscribe(client, &s->subject, s->max,
                                 ngx_http_nats_test_handle_msg, s);

        if (sid > 0) {
            s->sid = sid;
            ngx_http_nats_test_resubscribed++;

        } else {
            s->sid = 0;
            ngx_http_nats_test_resubscribe_failed++;
        }
    }

    if (ngx_http_nats_test_cut_on_connect) {
        ngx_http_nats_test_cut_on_connect = 0;
        ngx_http_nats_test_cut_and_publish(client);
    }
}


static void
ngx_http_nats_test_disconnected(ngx_nats_client_t *client)
{
    ngx_http_nats_test_sub_t  *s;
    ngx_uint_t                 i;
    ngx_str_t                  bye = ngx_string("t.bye");

    ngx_http_nats_test_connected_now = 0;
    ngx_http_nats_test_disconnects++;

    /*
     * There is no connection any more, so this has to be refused.  The
     * guard keeps a module that calls back from in here again from
     * recursing without end; the count above still shows it.
     */
    if (!ngx_http_nats_test_in_disconnected) {
        ngx_http_nats_test_in_disconnected = 1;
        ngx_http_nats_test_disc_rc = ngx_nats_publish(client, &bye, NULL,
                                                      (u_char *) "bye", 3);
        ngx_http_nats_test_in_disconnected = 0;
    }

    for (i = 0; i < NGX_HTTP_NATS_TEST_SUBS; i++) {
        s = &ngx_http_nats_test_subs[i];

        if (!s->used) {
            continue;
        }

        s->sid = 0;

        if (!s->keep) {
            s->used = 0;
        }
    }
}


/*
 * Request side.
 */

static ngx_int_t
ngx_http_nats_test_arg(ngx_http_request_t *r, char *name, ngx_str_t *value)
{
    ngx_str_t   raw;
    u_char     *dst, *src;

    if (ngx_http_arg(r, (u_char *) name, ngx_strlen(name), &raw) != NGX_OK) {
        return NGX_DECLINED;
    }

    value->data = ngx_pnalloc(r->pool, raw.len + 1);
    if (value->data == NULL) {
        return NGX_ERROR;
    }

    dst = value->data;
    src = raw.data;

    ngx_unescape_uri(&dst, &src, raw.len, 0);

    value->len = dst - value->data;

    return NGX_OK;
}


static ngx_int_t
ngx_http_nats_test_int_arg(ngx_http_request_t *r, char *name, ngx_int_t dflt)
{
    ngx_str_t   v;
    ngx_int_t   n;

    if (ngx_http_nats_test_arg(r, name, &v) != NGX_OK || v.len == 0) {
        return dflt;
    }

    if (v.data[0] == '-') {
        n = ngx_atoi(v.data + 1, v.len - 1);
        return n == NGX_ERROR ? dflt : -n;
    }

    n = ngx_atoi(v.data, v.len);

    return n == NGX_ERROR ? dflt : n;
}


static u_char *
ngx_http_nats_test_payload(ngx_http_request_t *r, size_t size, u_char c)
{
    u_char  *p;

    p = ngx_pnalloc(r->pool, size ? size : 1);
    if (p == NULL) {
        return NULL;
    }

    ngx_memset(p, c, size);

    return p;
}


static ngx_int_t
ngx_http_nats_test_send(ngx_http_request_t *r, ngx_chain_t *out, off_t len)
{
    ngx_int_t  rc;

    r->headers_out.status = NGX_HTTP_OK;
    r->headers_out.content_length_n = len;
    ngx_str_set(&r->headers_out.content_type, "text/plain");

    rc = ngx_http_send_header(r);

    if (rc == NGX_ERROR || rc > NGX_OK || r->header_only) {
        return rc;
    }

    return ngx_http_output_filter(r, out);
}


static ngx_int_t
ngx_http_nats_test_reply(ngx_http_request_t *r, const char *fmt, ngx_int_t v)
{
    ngx_buf_t    *b;
    ngx_chain_t   out;

    b = ngx_create_temp_buf(r->pool, 64);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    b->last = ngx_snprintf(b->last, 64, fmt, v);
    b->last_buf = 1;
    b->last_in_chain = 1;

    out.buf = b;
    out.next = NULL;

    return ngx_http_nats_test_send(r, &out, b->last - b->pos);
}


static ngx_int_t
ngx_http_nats_test_pub(ngx_http_request_t *r)
{
    ngx_str_t   subject, reply, data;
    ngx_int_t   size, rc;

    if (ngx_http_nats_test_arg(r, "subject", &subject) != NGX_OK) {
        return NGX_HTTP_BAD_REQUEST;
    }

    size = ngx_http_nats_test_int_arg(r, "size", -1);

    if (size >= 0) {
        data.len = size;
        data.data = ngx_http_nats_test_payload(r, size, 'p');
        if (data.data == NULL) {
            return NGX_HTTP_INTERNAL_SERVER_ERROR;
        }

    } else if (ngx_http_nats_test_arg(r, "data", &data) != NGX_OK) {
        return NGX_HTTP_BAD_REQUEST;
    }

    if (data.len == 0) {
        /*
         * A length of 0 means the bytes are not read, so whatever the
         * pointer points at must not go out.  Pointing it at text that
         * would be visible on the wire makes that checkable.
         */
        data.data = (u_char *) "LEAKED";
    }

    if (ngx_http_nats_test_arg(r, "reply", &reply) == NGX_OK) {
        rc = ngx_nats_publish(&ngx_http_nats_test_client, &subject, &reply,
                              data.data, data.len);

    } else {
        rc = ngx_nats_publish(&ngx_http_nats_test_client, &subject, NULL,
                              data.data, data.len);
    }

    return ngx_http_nats_test_reply(r, "rc=%i\n", rc);
}


static ngx_int_t
ngx_http_nats_test_flood(ngx_http_request_t *r)
{
    ngx_str_t        subject;
    ngx_int_t        size, count, i, rc;
    size_t           left;
    u_char          *data;
    ngx_buf_t       *b;
    ngx_chain_t      out;
    ngx_nats_buf_t  *wbuf;

    if (ngx_http_nats_test_arg(r, "subject", &subject) != NGX_OK) {
        return NGX_HTTP_BAD_REQUEST;
    }

    size = ngx_http_nats_test_int_arg(r, "size", 1024);
    count = ngx_http_nats_test_int_arg(r, "count", 1);

    if (size < 0 || count < 0) {
        return NGX_HTTP_BAD_REQUEST;
    }

    data = ngx_http_nats_test_payload(r, size, 'f');
    if (data == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    /*
     * Publish until the interface says no, and report how far it got and
     * what it said.  The driver keeps the server from reading meanwhile,
     * so everything lands in the module's write buffer.
     */

    rc = NGX_OK;

    for (i = 0; i < count; i++) {
        rc = ngx_nats_publish(&ngx_http_nats_test_client, &subject, NULL,
                              data, size);
        if (rc != NGX_OK) {
            break;
        }
    }

    /*
     * What the write buffer can still take, read in the same call: from
     * the next one on, the kernel may have taken a few more bytes.
     */
    left = 0;

    if (ngx_nats_data != NULL && ngx_nats_data->nc_write_buf != NULL) {
        wbuf = ngx_nats_data->nc_write_buf;
        left = NGX_NATS_MAX_MESSAGE_SIZE - (wbuf->end - wbuf->pos);
    }

    b = ngx_create_temp_buf(r->pool, 64 + NGX_SIZE_T_LEN);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    b->last = ngx_snprintf(b->last, 64 + NGX_SIZE_T_LEN,
                           "sent=%i rc=%i left=%uz\n", i, rc, left);
    b->last_buf = 1;
    b->last_in_chain = 1;

    out.buf = b;
    out.next = NULL;

    return ngx_http_nats_test_send(r, &out, b->last - b->pos);
}


static ngx_int_t
ngx_http_nats_test_sub(ngx_http_request_t *r)
{
    ngx_str_t                  subject;
    ngx_http_nats_test_sub_t  *s;
    ngx_uint_t                 i;
    ngx_int_t                  sid;

    if (ngx_http_nats_test_arg(r, "subject", &subject) != NGX_OK) {
        return NGX_HTTP_BAD_REQUEST;
    }

    s = NULL;

    for (i = 0; i < NGX_HTTP_NATS_TEST_SUBS; i++) {
        if (!ngx_http_nats_test_subs[i].used) {
            s = &ngx_http_nats_test_subs[i];
            break;
        }
    }

    if (s == NULL) {
        return NGX_HTTP_SERVICE_UNAVAILABLE;
    }

    s->subject.len = subject.len;
    s->subject.data = ngx_pstrdup(ngx_http_nats_test_pool, &subject);
    if (s->subject.data == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    s->max = ngx_http_nats_test_int_arg(r, "max", 0);
    s->keep = ngx_http_nats_test_int_arg(r, "keep", 1) ? 1 : 0;
    s->cut = ngx_http_nats_test_int_arg(r, "cut", 0) ? 1 : 0;

    sid = ngx_nats_subscribe(&ngx_http_nats_test_client, &s->subject, s->max,
                             ngx_http_nats_test_handle_msg, s);

    if (sid > 0) {
        s->sid = sid;
        s->used = 1;
    }

    return ngx_http_nats_test_reply(r, "sid=%i\n", sid);
}


static ngx_int_t
ngx_http_nats_test_unsub(ngx_http_request_t *r)
{
    ngx_str_t                  subject;
    ngx_http_nats_test_sub_t  *s;
    ngx_uint_t                 i;
    ngx_int_t                  sid, rc;

    /*
     * ?sid= hands the number to the interface as it is, also one from
     * an earlier connection: what the module does with an identifier it
     * no longer knows is part of what is tested.
     */

    sid = ngx_http_nats_test_int_arg(r, "sid", 0);

    if (sid != 0) {
        rc = ngx_nats_unsubscribe(&ngx_http_nats_test_client, sid);
        return ngx_http_nats_test_reply(r, "rc=%i\n", rc);
    }

    if (ngx_http_nats_test_arg(r, "subject", &subject) != NGX_OK) {
        return NGX_HTTP_BAD_REQUEST;
    }

    for (i = 0; i < NGX_HTTP_NATS_TEST_SUBS; i++) {
        s = &ngx_http_nats_test_subs[i];

        if (s->used
            && s->subject.len == subject.len
            && ngx_strncmp(s->subject.data, subject.data, subject.len) == 0)
        {
            rc = ngx_nats_unsubscribe(&ngx_http_nats_test_client, s->sid);

            if (rc == NGX_OK) {
                s->used = 0;
                s->sid = 0;
            }

            return ngx_http_nats_test_reply(r, "rc=%i\n", rc);
        }
    }

    return NGX_HTTP_NOT_FOUND;
}


static ngx_int_t
ngx_http_nats_test_state(ngx_http_request_t *r)
{
    ngx_http_nats_test_sub_t  *s;
    ngx_uint_t                 i;
    size_t                     len;
    ngx_buf_t                 *b;
    ngx_chain_t                out;

    len = sizeof("connected= connects= disconnects= resubscribed= "
                 "resubscribe_failed= cuts= cut_rc= disc_rc=\n") - 1
          + 8 * NGX_INT_T_LEN;

    for (i = 0; i < NGX_HTTP_NATS_TEST_SUBS; i++) {
        s = &ngx_http_nats_test_subs[i];
        if (s->used) {
            len += sizeof("sub  sid= keep=\n") - 1 + s->subject.len
                   + 2 * NGX_INT_T_LEN;
        }
    }

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    b->last = ngx_sprintf(b->last,
                          "connected=%ui connects=%ui disconnects=%ui "
                          "resubscribed=%ui resubscribe_failed=%ui "
                          "cuts=%ui cut_rc=%i disc_rc=%i\n",
                          ngx_http_nats_test_connected_now,
                          ngx_http_nats_test_connects,
                          ngx_http_nats_test_disconnects,
                          ngx_http_nats_test_resubscribed,
                          ngx_http_nats_test_resubscribe_failed,
                          ngx_http_nats_test_cuts,
                          ngx_http_nats_test_cut_rc,
                          ngx_http_nats_test_disc_rc);

    for (i = 0; i < NGX_HTTP_NATS_TEST_SUBS; i++) {
        s = &ngx_http_nats_test_subs[i];
        if (s->used) {
            b->last = ngx_sprintf(b->last, "sub %V sid=%i keep=%ui\n",
                                  &s->subject, s->sid, s->keep);
        }
    }

    b->last_buf = 1;
    b->last_in_chain = 1;

    out.buf = b;
    out.next = NULL;

    return ngx_http_nats_test_send(r, &out, b->last - b->pos);
}


static ngx_int_t
ngx_http_nats_test_received(ngx_http_request_t *r)
{
    ngx_str_t                  subject;
    ngx_http_nats_test_msg_t  *msg;
    ngx_uint_t                 i, all;
    size_t                     len;
    ngx_buf_t                 *b;
    ngx_chain_t                out;

    all = ngx_http_nats_test_arg(r, "subject", &subject) != NGX_OK;

    msg = ngx_http_nats_test_msgs->elts;
    len = 0;

    for (i = 0; i < ngx_http_nats_test_msgs->nelts; i++) {
        len += msg[i].subject.len + msg[i].data.len + 3 + 2 * NGX_INT_T_LEN;
    }

    b = ngx_create_temp_buf(r->pool, len + 1);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    /* one line per message: subject, sid, length, payload */

    for (i = 0; i < ngx_http_nats_test_msgs->nelts; i++) {

        if (!all
            && (msg[i].subject.len != subject.len
                || ngx_strncmp(msg[i].subject.data, subject.data,
                               subject.len) != 0))
        {
            continue;
        }

        b->last = ngx_sprintf(b->last, "%V %i %uz %V\n", &msg[i].subject,
                              msg[i].sid, msg[i].len, &msg[i].data);
    }

    if (b->last == b->pos) {
        /* an empty buffer has to be a special one, or nginx complains */
        b->temporary = 0;
    }

    b->last_buf = 1;
    b->last_in_chain = 1;

    out.buf = b;
    out.next = NULL;

    return ngx_http_nats_test_send(r, &out, b->last - b->pos);
}


/*
 * The write buffer in the state a partial send leaves it in: some bytes
 * gone out at the front, the rest pending, and then a message that does
 * not fit.  Whether the pending bytes survive the growth depends on
 * nothing but ngx_nats_buf_ensure, so this checks it directly; through
 * a socket, it depends on how much the kernel took.
 */
static ngx_int_t
ngx_http_nats_test_buffer(ngx_http_request_t *r)
{
    ngx_nats_buf_t  *buf;
    ngx_buf_t       *b;
    ngx_chain_t      out;
    size_t           i, n;
    ngx_int_t        rc;

    buf = ngx_nats_buf_create(r->pool, 16);
    if (buf == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    ngx_memcpy(buf->buf, "0123456789", 10);
    buf->end = 10;
    buf->pos = 4;               /* "0123" was sent */

    rc = ngx_nats_buf_ensure(buf, 64, 1);

    b = ngx_create_temp_buf(r->pool, 128);
    if (b == NULL) {
        return NGX_HTTP_INTERNAL_SERVER_ERROR;
    }

    n = buf->end - buf->pos;

    b->last = ngx_sprintf(b->last, "rc=%i pending=%uz bytes=", rc, n);

    for (i = 0; i < n && i < 16; i++) {
        *b->last++ = (buf->buf[buf->pos + i] >= '0'
                      && buf->buf[buf->pos + i] <= '9')
                     ? buf->buf[buf->pos + i] : '?';
    }

    *b->last++ = LF;
    b->last_buf = 1;
    b->last_in_chain = 1;

    out.buf = b;
    out.next = NULL;

    return ngx_http_nats_test_send(r, &out, b->last - b->pos);
}


/*
 * ?arm=connect cuts the connection now, from here, and arms the connected
 * callback to cut the next one from inside: the module closes this one
 * through its read path, reconnects, and has the next one closed while it
 * is still calling its clients.
 *
 * ?arm=ping cuts the connection and runs the ping timer's handler at
 * once, as its expiry would: the PING it flushes is the send that fails.
 */
static ngx_int_t
ngx_http_nats_test_cut(ngx_http_request_t *r)
{
    ngx_str_t     arm;
    ngx_event_t  *ev;
    ngx_int_t     rc;

    if (ngx_http_nats_test_arg(r, "arm", &arm) != NGX_OK) {
        return NGX_HTTP_BAD_REQUEST;
    }

    if (arm.len == 7 && ngx_strncmp(arm.data, "connect", 7) == 0) {
        ngx_http_nats_test_cut_on_connect = 1;
        rc = ngx_http_nats_test_cut_socket();
        return ngx_http_nats_test_reply(r, "rc=%i\n", rc);
    }

    if (arm.len == 4 && ngx_strncmp(arm.data, "ping", 4) == 0) {

        if (ngx_nats_data == NULL || ngx_nats_data->nc == NULL
            || ngx_nats_data->nc->ping_timer.handler == NULL)
        {
            return ngx_http_nats_test_reply(r, "rc=%i\n", NGX_DECLINED);
        }

        ev = &ngx_nats_data->nc->ping_timer;

        rc = ngx_http_nats_test_cut_socket();
        if (rc == NGX_OK) {
            ev->handler(ev);
        }

        return ngx_http_nats_test_reply(r, "rc=%i\n", rc);
    }

    return NGX_HTTP_BAD_REQUEST;
}


static ngx_int_t
ngx_http_nats_test_handler(ngx_http_request_t *r)
{
    ngx_http_nats_test_loc_conf_t  *tlcf;
    ngx_int_t                       rc;

    if (!(r->method & (NGX_HTTP_GET|NGX_HTTP_HEAD))) {
        return NGX_HTTP_NOT_ALLOWED;
    }

    rc = ngx_http_discard_request_body(r);
    if (rc != NGX_OK) {
        return rc;
    }

    if (!ngx_http_nats_test_registered) {
        return NGX_HTTP_SERVICE_UNAVAILABLE;
    }

    tlcf = ngx_http_get_module_loc_conf(r, ngx_http_nats_test_module);

    switch (tlcf->op) {
    case NGX_HTTP_NATS_TEST_PUB:
        return ngx_http_nats_test_pub(r);
    case NGX_HTTP_NATS_TEST_SUB:
        return ngx_http_nats_test_sub(r);
    case NGX_HTTP_NATS_TEST_UNSUB:
        return ngx_http_nats_test_unsub(r);
    case NGX_HTTP_NATS_TEST_FLOOD:
        return ngx_http_nats_test_flood(r);
    case NGX_HTTP_NATS_TEST_STATE:
        return ngx_http_nats_test_state(r);
    case NGX_HTTP_NATS_TEST_BUFFER:
        return ngx_http_nats_test_buffer(r);
    case NGX_HTTP_NATS_TEST_CUT:
        return ngx_http_nats_test_cut(r);
    default:
        return ngx_http_nats_test_received(r);
    }
}


/*
 * Configuration and process life.
 */

static void *
ngx_http_nats_test_create_main_conf(ngx_conf_t *cf)
{
    return ngx_pcalloc(cf->pool, sizeof(ngx_http_nats_test_main_conf_t));
}


static void *
ngx_http_nats_test_create_loc_conf(ngx_conf_t *cf)
{
    return ngx_pcalloc(cf->pool, sizeof(ngx_http_nats_test_loc_conf_t));
}


static char *
ngx_http_nats_test(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_http_nats_test_loc_conf_t   *tlcf = conf;
    ngx_http_nats_test_main_conf_t  *tmcf;
    ngx_http_core_loc_conf_t        *clcf;
    ngx_str_t                       *value;

    static struct {
        ngx_str_t   name;
        ngx_uint_t  op;
    } ops[] = {
        { ngx_string("pub"), NGX_HTTP_NATS_TEST_PUB },
        { ngx_string("sub"), NGX_HTTP_NATS_TEST_SUB },
        { ngx_string("unsub"), NGX_HTTP_NATS_TEST_UNSUB },
        { ngx_string("flood"), NGX_HTTP_NATS_TEST_FLOOD },
        { ngx_string("state"), NGX_HTTP_NATS_TEST_STATE },
        { ngx_string("received"), NGX_HTTP_NATS_TEST_RECEIVED },
        { ngx_string("buffer"), NGX_HTTP_NATS_TEST_BUFFER },
        { ngx_string("cut"), NGX_HTTP_NATS_TEST_CUT },
        { ngx_null_string, 0 }
    };

    ngx_uint_t  i;

    if (tlcf->op) {
        return "is duplicate";
    }

    value = cf->args->elts;

    for (i = 0; ops[i].name.len; i++) {
        if (ops[i].name.len == value[1].len
            && ngx_strncmp(ops[i].name.data, value[1].data, value[1].len) == 0)
        {
            tlcf->op = ops[i].op;
            break;
        }
    }

    if (tlcf->op == 0) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "unknown nats_test operation \"%V\"", &value[1]);
        return NGX_CONF_ERROR;
    }

    tmcf = ngx_http_conf_get_module_main_conf(cf, ngx_http_nats_test_module);
    tmcf->enabled = 1;

    clcf = ngx_http_conf_get_module_loc_conf(cf, ngx_http_core_module);
    clcf->handler = ngx_http_nats_test_handler;

    return NGX_CONF_OK;
}


static ngx_int_t
ngx_http_nats_test_init_process(ngx_cycle_t *cycle)
{
    ngx_http_nats_test_main_conf_t  *tmcf;
    ngx_int_t                        rc;

    if (ngx_http_cycle_get_module_main_conf(cycle, ngx_http_core_module)
        == NULL)
    {
        return NGX_OK;
    }

    tmcf = ngx_http_cycle_get_module_main_conf(cycle,
                                               ngx_http_nats_test_module);
    if (tmcf == NULL || !tmcf->enabled) {
        return NGX_OK;
    }

    ngx_http_nats_test_pool = ngx_create_pool(4096, cycle->log);
    if (ngx_http_nats_test_pool == NULL) {
        return NGX_ERROR;
    }

    ngx_http_nats_test_msgs = ngx_array_create(ngx_http_nats_test_pool, 64,
                                            sizeof(ngx_http_nats_test_msg_t));
    if (ngx_http_nats_test_msgs == NULL) {
        return NGX_ERROR;
    }

    ngx_memzero(ngx_http_nats_test_subs, sizeof(ngx_http_nats_test_subs));

    ngx_http_nats_test_client.connected = ngx_http_nats_test_connected;
    ngx_http_nats_test_client.disconnected = ngx_http_nats_test_disconnected;
    ngx_http_nats_test_client.data = NULL;

    rc = ngx_nats_add_client(&ngx_http_nats_test_client);

    if (rc == NGX_OK) {
        ngx_memzero(&ngx_http_nats_test_bare_client,
                    sizeof(ngx_nats_client_t));
        rc = ngx_nats_add_client(&ngx_http_nats_test_bare_client);
    }

    if (rc != NGX_OK) {
        ngx_log_error(NGX_LOG_EMERG, cycle->log, 0,
                      "nats test: ngx_nats_add_client() returned %i", rc);
        return NGX_ERROR;
    }

    ngx_http_nats_test_registered = 1;

    return NGX_OK;
}


static void
ngx_http_nats_test_exit_process(ngx_cycle_t *cycle)
{
    ngx_http_nats_test_registered = 0;
    ngx_http_nats_test_msgs = NULL;

    if (ngx_http_nats_test_pool) {
        ngx_destroy_pool(ngx_http_nats_test_pool);
        ngx_http_nats_test_pool = NULL;
    }
}
