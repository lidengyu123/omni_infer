#include <ngx_config.h>
#include <ngx_core.h>
#include <ngx_http.h>
#include <ngx_http_upstream.h>
#include <ngx_atomic.h>
#include <stdlib.h>
#include <float.h>

/* ---------------- 统计 ---------------- */
typedef struct {
    ngx_atomic_uint_t  total_requests;
    ngx_atomic_uint_t  total_time;
    ngx_atomic_uint_t  max_time;
} ngx_http_req_time_stats_t;

static ngx_http_req_time_stats_t  active_stats;

/* ---------------- 配置 ---------------- */
typedef struct {
    ngx_msec_t   interval;      /* 0 表示不开启定时器 */
    ngx_str_t    log_level;
} ngx_http_req_time_check_conf_t;

/* ---------------- 请求上下文 ---------------- */
typedef struct {
    ngx_msec_t                     start_time;
    struct ngx_http_active_node_s *node;   /* 链表节点指针 */
} ngx_http_req_time_ctx_t;

/* ---------------- 活动请求链表 ---------------- */
typedef struct ngx_http_active_node_s {
    ngx_http_request_t           *r;
    ngx_msec_t                    start_time;
    struct ngx_http_active_node_s *next;
} ngx_http_active_node_t;

/* 全局头指针（每个 worker 独立） */
static ngx_http_active_node_t *active_req_head = NULL;

/* ---------------- 函数声明 ---------------- */
static void *ngx_http_req_time_check_create_conf(ngx_conf_t *cf);
static char *ngx_http_req_time_check_merge_conf(ngx_conf_t *cf,
                                                void *parent, void *child);
static ngx_int_t ngx_http_req_time_check_init(ngx_conf_t *cf);
static ngx_int_t ngx_http_req_time_init_handler(ngx_http_request_t *r);
static ngx_int_t ngx_http_req_time_log_handler(ngx_http_request_t *r);
static void ngx_http_req_time_check_timer(ngx_event_t *ev);
static void ngx_http_monitor_dump_peers(ngx_log_t *log);

/* ---------------- 获取健康状态 ---------------- */
static void
ngx_http_monitor_dump_peers(ngx_log_t *log)
{
    ngx_http_upstream_main_conf_t *umcf;
    ngx_http_upstream_srv_conf_t **uscfp;
    ngx_uint_t i;
    umcf = ngx_http_cycle_get_module_main_conf(ngx_cycle, ngx_http_upstream_module);
    if (!umcf) return;

    uscfp = umcf->upstreams.elts;
    for (i = 0; i < umcf->upstreams.nelts; i++) {
        ngx_http_upstream_srv_conf_t *us = uscfp[i];
        if (!us || !us->peer.data) continue;

        ngx_http_upstream_rr_peers_t *peers = us->peer.data;
        ngx_http_upstream_rr_peer_t *peer = peers->peer;
        while (peer) {
            ngx_log_error(NGX_LOG_WARN, log, 0,
                          "health_check: upstream=%V peer=%V status=%s",
                          &us->host, &peer->name,
                          peer->down ? "DOWN" : "UP");
            peer = peer->next;
        }
    }
}

/* ---------------- 指令 ---------------- */
static ngx_command_t  ngx_http_req_time_check_commands[] = {
    { ngx_string("req_time_check_interval"),
      NGX_HTTP_MAIN_CONF|NGX_HTTP_SRV_CONF|NGX_HTTP_LOC_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_http_req_time_check_conf_t, interval),
      NULL },

    { ngx_string("req_time_check_log_level"),
      NGX_HTTP_MAIN_CONF|NGX_HTTP_SRV_CONF|NGX_HTTP_LOC_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_http_req_time_check_conf_t, log_level),
      NULL },

      ngx_null_command
};

/* ---------------- 模块 ctx ---------------- */
static ngx_http_module_t  ngx_http_req_time_check_ctx = {
    NULL,                           /* preconfiguration */
    ngx_http_req_time_check_init,   /* postconfiguration */
    NULL,                           /* create main conf */
    NULL,                           /* init main conf */
    NULL,                           /* create srv conf */
    NULL,                           /* merge srv conf */
    ngx_http_req_time_check_create_conf,
    ngx_http_req_time_check_merge_conf
};

ngx_module_t  ngx_http_req_time_check_module = {
    NGX_MODULE_V1,
    &ngx_http_req_time_check_ctx,
    ngx_http_req_time_check_commands,
    NGX_HTTP_MODULE,
    NULL, NULL, NULL, NULL, NULL, NULL, NULL,
    NGX_MODULE_V1_PADDING
};

/* ---------------- 配置函数 ---------------- */
static void *
ngx_http_req_time_check_create_conf(ngx_conf_t *cf)
{
    ngx_http_req_time_check_conf_t  *conf;

    conf = ngx_pcalloc(cf->pool, sizeof(ngx_http_req_time_check_conf_t));
    if (conf == NULL) return NULL;

    conf->interval = 0;
    conf->log_level.data = (u_char *)"notice";
    conf->log_level.len  = sizeof("notice") - 1;
    return conf;
}

static char *
ngx_http_req_time_check_merge_conf(ngx_conf_t *cf, void *parent, void *child)
{
    ngx_http_req_time_check_conf_t *prev = parent;
    ngx_http_req_time_check_conf_t *conf = child;

    ngx_conf_merge_msec_value(conf->interval, prev->interval, 0);
    ngx_conf_merge_str_value(conf->log_level, prev->log_level, "notice");
    return NGX_CONF_OK;
}

/* ---------------- 请求开始 ---------------- */
static ngx_int_t
ngx_http_req_time_init_handler(ngx_http_request_t *r)
{
    if (r->uri.len < 12 ||
        (ngx_strncmp(r->uri.data, "/v1/completions", 15) != 0 &&
         ngx_strncmp(r->uri.data, "/v1/chat/completions", 20) != 0))
        return NGX_DECLINED;

    ngx_http_req_time_ctx_t *ctx = ngx_pcalloc(r->pool, sizeof(*ctx));
    if (ctx == NULL) return NGX_HTTP_INTERNAL_SERVER_ERROR;

    ctx->start_time = ngx_current_msec;

    ngx_http_active_node_t *node = ngx_pcalloc(r->pool, sizeof(*node));
    if (node == NULL) return NGX_HTTP_INTERNAL_SERVER_ERROR;

    node->r          = r;
    node->start_time = ctx->start_time;

    node->next   = active_req_head;
    active_req_head = node;

    ctx->node = node;
    ngx_http_set_ctx(r, ctx, ngx_http_req_time_check_module);
    return NGX_DECLINED;
}

/* ---------------- 请求结束 ---------------- */
static ngx_int_t
ngx_http_req_time_log_handler(ngx_http_request_t *r)
{
    ngx_http_req_time_ctx_t *ctx;
    ctx = ngx_http_get_module_ctx(r, ngx_http_req_time_check_module);
    if (ctx == NULL) return NGX_OK;

    /* 从链表删除本节点 */
    ngx_http_active_node_t **cur = &active_req_head;
    while (*cur) {
        if (*cur == ctx->node) {
            *cur = ctx->node->next;
            break;
        }
        cur = &(*cur)->next;
    }

    ngx_msec_t req_time = ngx_current_msec - ctx->start_time;

    // if (req_time > 60000) {
    //     ngx_log_error(NGX_LOG_WARN, r->connection->log, 0,
    //                   "Abnormal request time: %M ms", req_time);
    // }

    ngx_atomic_fetch_add(&active_stats.total_requests, 1);
    ngx_atomic_fetch_add(&active_stats.total_time, req_time);

    ngx_uint_t old, new;
    do {
        old = active_stats.max_time;
        new = (req_time > old) ? req_time : old;
    } while (!ngx_atomic_cmp_set(&active_stats.max_time, old, new));

    return NGX_OK;
}

/* ---------------- 不熔断定时器 ---------------- */
static void
ngx_http_req_time_check_timer(ngx_event_t *ev)
{
    ngx_http_req_time_check_conf_t *rtcf = ev->data;

    ngx_uint_t total_active = 0;
    ngx_msec_t total_elapsed = 0, max_elapsed = 0, now = ngx_current_msec;
    ngx_flag_t has_timeout = 0; 

    for (ngx_http_active_node_t *cur = active_req_head; cur; cur = cur->next) {
        ngx_msec_t el = now - cur->start_time;
        total_active++;
        total_elapsed += el;
        if (el > max_elapsed) max_elapsed = el;

        /* 打印超过 60 s 的慢请求及其 upstream 节点 */
        if (el > 6000) {
            has_timeout = 1
            ngx_str_t peer = ngx_string("unknown");
            if (cur->r->upstream && cur->r->upstream->peer.name)
                peer = *cur->r->upstream->peer.name;

            ngx_log_error(NGX_LOG_WARN, ev->log, 0,
                          "req_time_check: still running %M ms, peer=%V",
                          el, &peer);
        }
    }
        /* 只要出现一次 60 s+ 就打印一次集群健康快照 */
    if (has_timeout) {
        ngx_http_monitor_dump_peers(ev->log);
    }

    double avg = total_active ? (double)total_elapsed / total_active : 0.0;
    ngx_log_error(NGX_LOG_INFO, ev->log, 0,
                  "vLLM Active Requests: %ui, Avg Elapsed: %.2fms, Max Elapsed: %Mms",
                  total_active, avg, max_elapsed);

    ngx_add_timer(ev, rtcf->interval);
}

/* ---------------- 初始化 ---------------- */
static ngx_event_t  req_time_ev;

static ngx_int_t
ngx_http_req_time_check_init(ngx_conf_t *cf)
{
    ngx_http_handler_pt        *h;
    ngx_http_core_main_conf_t  *cmcf;

    cmcf = ngx_http_conf_get_module_main_conf(cf, ngx_http_core_module);
    h = ngx_array_push(&cmcf->phases[NGX_HTTP_LOG_PHASE].handlers);
    if (h == NULL) return NGX_ERROR;
    *h = ngx_http_req_time_log_handler;
    return NGX_OK;
}

static ngx_int_t
ngx_http_req_time_check_init_process(ngx_cycle_t *cycle)
{
    ngx_http_handler_pt        *h;
    ngx_http_core_main_conf_t  *cmcf;

    cmcf = ngx_http_cycle_get_module_main_conf(cycle, ngx_http_core_module);

    h = ngx_array_push(&cmcf->phases[NGX_HTTP_POST_READ_PHASE].handlers);
    if (h == NULL) return NGX_ERROR;
    *h = ngx_http_req_time_init_handler;

    h = ngx_array_push(&cmcf->phases[NGX_HTTP_LOG_PHASE].handlers);
    if (h == NULL) return NGX_ERROR;
    *h = ngx_http_req_time_log_handler;

    ngx_http_conf_ctx_t *ctx = (ngx_http_conf_ctx_t *)cycle->conf_ctx;
    ngx_http_req_time_check_conf_t *rtcf =
        ngx_http_get_module_loc_conf(ctx, ngx_http_req_time_check_module);

    if (rtcf->interval > 0) {
        ngx_memzero(&req_time_ev, sizeof(req_time_ev));
        req_time_ev.handler = ngx_http_req_time_check_timer;
        req_time_ev.data    = rtcf;
        req_time_ev.log     = cycle->log;
        ngx_add_timer(&req_time_ev, rtcf->interval);
    }

    return NGX_OK;
}