#define _GNU_SOURCE
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>



static int listen_on(int port) {			// create a listener on the requested port
    int fd = socket(AF_INET, SOCK_STREAM, 0);			// create an ipv4 streaming socket
    if (fd < 0) { perror("socket"); exit(1); }		// handle the failure or mismatch case
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((unsigned short)port);
    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0 || listen(fd, 1024) < 0) {			// bind the listening socket to the configured address
        perror("listen");		// advance the routine state
        exit(1);
    }
    return fd;		// return the resulting value to the caller
}

static int accept_client(int listen_fd) {			// accept an available client connection
    struct pollfd p = { listen_fd, POLLIN, 0 };			// initialize the value used below
    if (poll(&p, 1, 0) <= 0) return -1;			// check whether data or a connection is ready
    for (;;) {			// iterate through the applicable entries
        int fd = accept(listen_fd, NULL, NULL);		// accept the next pending client connection
        if (fd >= 0) return fd;			// check whether this state applies
        if (errno != EINTR) return -1;		// handle the failure or mismatch case
    }
}





#define MAXLINE   16384
#define MAXTEXT   16000
#define MAXFSIZE  268435456ULL
#define WLIMIT    1048576
#define CHUNK     65536
#define INCAP     65536
#define DATA_HDR  21
#define DRAIN_MS  2000


enum { M_CMD = 1, M_DATA, M_CANCEL, M_DISC };

enum { W_READY = 1, W_REPLY, W_EVENT, W_REPLYEV };

enum { OP_NONE = 0, OP_ADD, OP_DEL, OP_ACCEPT, OP_GETOK };

enum { CMD_NONE = 0, CMD_NICK, CMD_JOIN, CMD_LEAVE, CMD_SAY, CMD_TELL, CMD_PUT, CMD_GET, CMD_QUIT };
static const char *cmd_names[] = { "?", "NICK", "JOIN", "LEAVE", "SAY", "TELL", "PUT", "GET", "QUIT" };

static int g_port = 0, g_W = 1, g_T = 1, g_Q = 1, g_delay = 0;
static size_t g_O = 1048576;
static const char *g_dir = ".";

static void *xmalloc(size_t n) {		// allocate memory and stop the process on failure
    void *p = malloc(n ? n : 1);		// grow or allocate the required storage
    if (!p) { perror("malloc"); _exit(1); }		// check whether this state applies
    return p;		// return the resulting value to the caller
}
static void *xrealloc(void *p, size_t n) {		// resize memory and stop the process on failure
    void *q = realloc(p, n ? n : 1);		// grow or allocate the required storage
    if (!q) { perror("realloc"); _exit(1); }		// check whether this state applies
    return q;			// return the resulting value to the caller
}
static char *xstrndup(const char *s, size_t n) {		// copy a bounded string with a terminal null
    char *p = xmalloc(n + 1);			// grow or allocate the required storage
    memcpy(p, s, n);			// copy the frame or buffer bytes
    p[n] = 0;
    return p;			// return the resulting value to the caller
}

typedef struct { char *p; size_t len, cap; } Buf;

static void buf_reserve(Buf *b, size_t extra) {		// implement the buf reserve routine
    if (b->len + extra > b->cap) {		// check whether this state applies
        size_t nc = b->cap ? b->cap : 256;
        while (nc < b->len + extra) nc *= 2;		// continue while the condition remains true
        b->p = xrealloc(b->p, nc);		// grow or allocate the required storage
        b->cap = nc;
    }
}
static void buf_put(Buf *b, const void *d, size_t n) {			// implement the buf put routine
    if (!n) return;		// check whether this state applies
    buf_reserve(b, n);			// ensure the buffer has enough capacity
    memcpy(b->p + b->len, d, n);			// copy the frame or buffer bytes
    b->len += n;
}
static void buf_u8(Buf *b, unsigned v) { unsigned char c = (unsigned char)v; buf_put(b, &c, 1); }		// implement the buf put routine
static void buf_u32(Buf *b, uint32_t v) { buf_put(b, &v, 4); }		// implement the buf put routine
static void buf_u64(Buf *b, uint64_t v) { buf_put(b, &v, 8); }			// implement the buf put routine
static void buf_str8(Buf *b, const char *s, size_t n) { buf_u8(b, (unsigned)n); buf_put(b, s, n); }		// implement the buf put routine
static size_t frame_begin(Buf *b, int type) {		// implement the frame begin routine
    size_t s = b->len;
    buf_u32(b, 0);			                        // advance the routine state
    buf_u8(b, (unsigned)type);	                	// advance the routine state
    return s;			                            // return the resulting value to the caller
}
static void frame_end(Buf *b, size_t s) {			// implement the frame end routine
    uint32_t l = (uint32_t)(b->len - s - 4);
    memcpy(b->p + s, &l, 4);			            // copy the frame or buffer bytes
}

typedef struct { const unsigned char *p; size_t n; int bad; } Rd;

static unsigned rd_u8(Rd *r) {		// implement the rd u8 routine
    if (r->n < 1) { r->bad = 1; return 0; }			// check whether this state applies
    unsigned v = r->p[0];
    r->p++; r->n--;
    return v;			// return the resulting value to the caller
}
static uint32_t rd_u32(Rd *r) {		// implement the rd u32 routine
    uint32_t v = 0;
    if (r->n < 4) { r->bad = 1; r->n = 0; return 0; }			// check whether this state applies
    memcpy(&v, r->p, 4); r->p += 4; r->n -= 4;		// copy the frame or buffer bytes
    return v;		// return the resulting value to the caller
}
static uint64_t rd_u64(Rd *r) {		// implement the rd u64 routine
    uint64_t v = 0;
    if (r->n < 8) { r->bad = 1; r->n = 0; return 0; }		// check whether this state applies
    memcpy(&v, r->p, 8); r->p += 8; r->n -= 8;		// copy the frame or buffer bytes
    return v;		// return the resulting value to the caller
}
static const char *rd_bytes(Rd *r, size_t l) {			// implement the rd bytes routine
    if (r->n < l) { r->bad = 1; r->n = 0; return ""; }			// check whether this state applies
    const char *s = (const char *)r->p;
    r->p += l; r->n -= l;
    return s;		// return the resulting value to the caller
}

static void rd_str8(Rd *r, char *out, size_t cap) {		// implement the rd str8 routine
    size_t l = rd_u8(r);			// decode data from the incoming buffer
    const char *s = rd_bytes(r, l);		// decode data from the incoming buffer
    if (r->bad || l >= cap) { out[0] = 0; return; }			// check whether this state applies
    memcpy(out, s, l);			// copy the frame or buffer bytes
    out[l] = 0;
}

static unsigned hstr(const char *s, size_t n) {		// implement the hstr routine
    unsigned h = 2166136261u;
    for (size_t i = 0; i < n; i++) { h ^= (unsigned char)s[i]; h *= 16777619u; }		// iterate through the applicable entries
    return h;			// return the resulting value to the caller
}

static bool is_alnum_(char ch) {		// implement the is alnum  routine
    return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_';			// return the resulting value to the caller
}
static bool valid_name(const char *s, size_t n) {			// implement the valid name routine
    if (n < 1 || n > 16) return false;		// check whether this state applies
    for (size_t i = 0; i < n; i++) if (!is_alnum_(s[i])) return false;		// iterate through the applicable entries
    return true;			// return the resulting value to the caller
}
static bool valid_file(const char *s, size_t n) {			// implement the valid file routine
    if (n < 1 || n > 32 || s[0] == '.') return false;		// handle the failure or mismatch case
    for (size_t i = 0; i < n; i++)		// iterate through the applicable entries
        if (!is_alnum_(s[i]) && s[i] != '.' && s[i] != '-') return false;			// handle the failure or mismatch case
    return true;			// return the resulting value to the caller
}

static int64_t now_ms(void) {			// read elapsed time in milliseconds
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);			// obtain the current monotonic timestamp
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;			// return the resulting value to the caller
}

static void set_nonblock(int fd) {			// enable nonblocking socket operations
    int f = fcntl(fd, F_GETFL);
    if (f >= 0) fcntl(fd, F_SETFL, f | O_NONBLOCK);			// check whether this state applies
}





typedef struct { char name[17]; int worker; int hnext; } MRoom;
#define RH 4096
static MRoom *g_rooms;
static int g_nrooms, g_caprooms;
static int g_roomhash[RH];





typedef struct Pend { uint64_t seq; char *p; size_t len; struct Pend *next; } Pend;
typedef struct FileEnt { char name[33]; uint64_t size; struct FileEnt *next; } FileEnt;

typedef struct WRoom {
    char name[17];
    pthread_mutex_t mu;		// advance the routine state
    uint64_t *mem;
    size_t nmem, capmem;
    uint64_t next_seq, next_emit;
    Pend *pend;
    FileEnt *files;
    FileEnt *busy;
    struct WRoom *next;
} WRoom;

typedef struct Upload {
    uint64_t cid;
    WRoom *room;
    char file[33], user[17];
    uint64_t size, written;
    int fd, active;
    bool cancelled, err;
    char tmp[PATH_MAX];
    struct Upload *next;
} Upload;

#define WRH 1024
static int wk_id, wk_req = -1, wk_rep = -1;
static pthread_mutex_t wk_outmu = PTHREAD_MUTEX_INITIALIZER;		// advance the routine state
static pthread_mutex_t wk_roomsmu = PTHREAD_MUTEX_INITIALIZER;		// advance the routine state
static WRoom *wk_rooms[WRH];
static pthread_mutex_t wk_upmu = PTHREAD_MUTEX_INITIALIZER;		// advance the routine state
static Upload *wk_ups;
static pthread_mutex_t wk_qmu = PTHREAD_MUTEX_INITIALIZER;		// advance the routine state
static pthread_cond_t wk_qne = PTHREAD_COND_INITIALIZER;			// wake or signal workers waiting for work
static pthread_cond_t wk_qnf = PTHREAD_COND_INITIALIZER;			// wake or signal workers waiting for work
static pthread_cond_t wk_qidle = PTHREAD_COND_INITIALIZER;		// wake or signal workers waiting for work
static void **wk_q;
static int wk_qh, wk_qn, wk_active;
static bool wk_stop;

static void wk_write(const char *p, size_t n) {		// write all worker output while holding the output mutex
    if (!n) return;			// check whether this state applies
    pthread_mutex_lock(&wk_outmu);		// enter the mutex-protected section
    while (n > 0) {			// continue while the condition remains true
        ssize_t r = write(wk_rep, p, n);			// write data to the worker pipe
        if (r > 0) { p += r; n -= (size_t)r; }		// check whether this state applies
        else if (r < 0 && errno == EINTR) continue;
        else break;
    }
    pthread_mutex_unlock(&wk_outmu);			// release the mutex after updating shared state
}

static void put_reply(Buf *b, uint64_t cid, int op, const char *room, const char *file,			// implement the put reply routine
                      const char *line, size_t ll) {
    size_t s = frame_begin(b, W_REPLY);		// reserve and identify the protocol frame
    buf_u64(b, cid);		// advance the routine state
    buf_u8(b, (unsigned)op);		// advance the routine state
    buf_str8(b, room, strlen(room));		// advance the routine state
    buf_str8(b, file, strlen(file));		// advance the routine state
    buf_put(b, line, ll);		// append bytes to the output buffer
    frame_end(b, s);			// update the frame length before sending
}

static void put_event(Buf *b, const uint64_t *rc, size_t n, const char *line, size_t ll) {		// implement the put event routine
    size_t s = frame_begin(b, W_EVENT);			// reserve and identify the protocol frame
    buf_u32(b, (uint32_t)n);			// advance the routine state
    buf_put(b, rc, n * 8);		// append bytes to the output buffer
    buf_put(b, line, ll);		// append bytes to the output buffer
    frame_end(b, s);			// update the frame length before sending
}


static void put_reply_event(Buf *b, uint64_t cid, int op, const char *room, const char *file,		// implement the put reply event routine
                            const char *line, size_t ll, const uint64_t *rc, size_t n,
                            const char *eline, size_t el) {
    size_t s = frame_begin(b, W_REPLYEV);			// reserve and identify the protocol frame
    buf_u64(b, cid);			// advance the routine state
    buf_u8(b, (unsigned)op);		// advance the routine state
    buf_str8(b, room, strlen(room));		// advance the routine state
    buf_str8(b, file, strlen(file));		// advance the routine state
    buf_u32(b, (uint32_t)ll);		// advance the routine state
    buf_put(b, line, ll);			// append bytes to the output buffer
    buf_u32(b, (uint32_t)n);			// advance the routine state
    buf_put(b, rc, n * 8);			// append bytes to the output buffer
    buf_put(b, eline, el);			// append bytes to the output buffer
    frame_end(b, s);			// update the frame length before sending
}

static void wk_send_reply(uint64_t cid, int op, const char *room, const char *file, const char *line) {			// build and transmit a reply frame
    Buf b = {0};
    put_reply(&b, cid, op, room, file, line, strlen(line));
    wk_write(b.p, b.len);			// write data to the worker pipe
    free(b.p);		// release memory owned by this object
}

static WRoom *wk_room(const char *name, bool create) {			// find or create a room in the worker hash table
    unsigned h = hstr(name, strlen(name)) % WRH;
    pthread_mutex_lock(&wk_roomsmu);		// enter the mutex-protected section
    WRoom *r;
    for (r = wk_rooms[h]; r; r = r->next) if (!strcmp(r->name, name)) break;		// iterate through the applicable entries
    if (!r && create) {		// check whether this state applies
        r = xmalloc(sizeof *r);		// grow or allocate the required storage
        memset(r, 0, sizeof *r);
        snprintf(r->name, sizeof r->name, "%s", name);
        pthread_mutex_init(&r->mu, NULL);
        r->next_seq = r->next_emit = 1;
        r->next = wk_rooms[h];
        wk_rooms[h] = r;
    }
    pthread_mutex_unlock(&wk_roomsmu);
    return r;			// return the resulting value to the caller
}

static bool wk_member(WRoom *r, uint64_t cid, size_t *idx) {		// check whether a client belongs to a room
    for (size_t i = 0; i < r->nmem; i++)		// iterate through the applicable entries
        if (r->mem[i] == cid) { if (idx) *idx = i; return true; }		// handle the failure or mismatch case
    return false;		// return the resulting value to the caller
}
static void wk_add_member(WRoom *r, uint64_t cid) {			// append a client to the room member list
    if (r->nmem == r->capmem) {		// handle the failure or mismatch case
        r->capmem = r->capmem ? r->capmem * 2 : 8;
        r->mem = xrealloc(r->mem, r->capmem * sizeof(uint64_t));
    }
    r->mem[r->nmem++] = cid;
}
static FileEnt *fl_find(FileEnt *h, const char *n) {		// find a file entry by name
    for (; h; h = h->next) if (!strcmp(h->name, n)) return h;			// iterate through the applicable entries
    return NULL;			// return the resulting value to the caller
}
static void fl_add(FileEnt **h, const char *n, uint64_t sz) {		// insert a file entry at the head of the list
    FileEnt *e = xmalloc(sizeof *e);
    snprintf(e->name, sizeof e->name, "%s", n);
    e->size = sz;
    e->next = *h;
    *h = e;
}
static void fl_del(FileEnt **h, const char *n) {		// remove a matching file entry
    for (FileEnt **pp = h; *pp; pp = &(*pp)->next)			// iterate through the applicable entries
        if (!strcmp((*pp)->name, n)) { FileEnt *e = *pp; *pp = e->next; free(e); return; }		// release memory owned by this object
}



static void wk_emit(WRoom *r, uint64_t seq, Buf *b) {			// queue and emit pending events in sequence order
    Pend *p = xmalloc(sizeof *p);
    p->seq = seq; p->p = b->p; p->len = b->len;
    p->next = r->pend;
    r->pend = p;
    b->p = NULL; b->len = b->cap = 0;
    for (;;) {		// iterate through the applicable entries
        Pend **pp = &r->pend;
        while (*pp && (*pp)->seq != r->next_emit) pp = &(*pp)->next;			// continue while the condition remains true
        if (!*pp) break;		// check whether this state applies
        Pend *q = *pp;
        *pp = q->next;
        wk_write(q->p, q->len);
        free(q->p);
        free(q);
        r->next_emit++;
    }
}

static void sleep_ms(int ms) {		// implement the sleep ms routine
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    while (nanosleep(&ts, &ts) < 0 && errno == EINTR) {}		// wait for the requested delay interval
}

static void wk_upload_cancel(Upload *u) {			// cancel an upload and release its resources
    if (u->fd >= 0) close(u->fd);			// close the descriptor and report errors
    unlink(u->tmp);
    pthread_mutex_lock(&u->room->mu);
    fl_del(&u->room->busy, u->file);
    pthread_mutex_unlock(&u->room->mu);
    wk_send_reply(u->cid, OP_NONE, u->room->name, u->file, "ERR PUT failed");
    free(u);
}

static void wk_upload_complete(Upload *u) {			// finish an upload and publish success or failure
    WRoom *r = u->room;
    bool ok = !u->err;
    if (u->fd >= 0 && close(u->fd) != 0) ok = false;			// close the descriptor and report errors
    u->fd = -1;
    char fin[PATH_MAX];
    snprintf(fin, sizeof fin, "%s/%s/%s", g_dir, r->name, u->file);
    if (ok && rename(u->tmp, fin) != 0) ok = false;		// move the completed upload into place
    if (!ok) {			// check whether this state applies
        unlink(u->tmp);
        pthread_mutex_lock(&r->mu);
        fl_del(&r->busy, u->file);
        pthread_mutex_unlock(&r->mu);
        wk_send_reply(u->cid, OP_NONE, r->name, u->file, "ERR PUT failed");
        free(u);
        return;			// return the resulting value to the caller
    }
    pthread_mutex_lock(&r->mu);
    fl_del(&r->busy, u->file);
    fl_add(&r->files, u->file, u->size);
    uint64_t seq = r->next_seq++;
    Buf b = {0};
    char line[256], eline[256];
    int ll = snprintf(line, sizeof line, "OK PUT %s %s", r->name, u->file);
    int el = snprintf(eline, sizeof eline, "EVENT %s %llu FILE %s %s %llu", r->name,
                      (unsigned long long)seq, u->user, u->file, (unsigned long long)u->size);
    put_reply_event(&b, u->cid, OP_NONE, r->name, u->file, line, (size_t)ll, r->mem, r->nmem,
                    eline, (size_t)el);
    wk_emit(r, seq, &b);
    pthread_mutex_unlock(&r->mu);
    free(u);
}

static void wk_do_cmd(Rd *rd) {		// dispatch and execute a worker command
    uint64_t cid = rd_u64(rd);
    int cmd = (int)rd_u8(rd);
    char rn[17], un[17], fn[33];
    rd_str8(rd, rn, sizeof rn);
    rd_str8(rd, un, sizeof un);
    rd_str8(rd, fn, sizeof fn);
    uint64_t size = rd_u64(rd);
    const char *text = (const char *)rd->p;
    size_t tl = rd->n;
    if (rd->bad || !rn[0]) return;		// check whether this state applies
    WRoom *r = wk_room(rn, true);
    char line[256];
    int ll;
    Buf b = {0};

    switch (cmd) {			// dispatch according to the operation value
    case CMD_JOIN: {
        pthread_mutex_lock(&r->mu);
        if (wk_member(r, cid, NULL)) {		// check whether this state applies
            pthread_mutex_unlock(&r->mu);
            wk_send_reply(cid, OP_NONE, rn, "", "ERR JOIN already_member");
            return;			// return the resulting value to the caller
        }
        wk_add_member(r, cid);
        uint64_t seq = r->next_seq++;
        char eline[128];
        ll = snprintf(line, sizeof line, "OK JOIN %s %d", rn, wk_id);
        int el = snprintf(eline, sizeof eline, "EVENT %s %llu JOIN %s", rn, (unsigned long long)seq, un);
        put_reply_event(&b, cid, OP_ADD, rn, "", line, (size_t)ll, r->mem, r->nmem, eline, (size_t)el);
        wk_emit(r, seq, &b);
        pthread_mutex_unlock(&r->mu);
        return;		// return the resulting value to the caller
    }
    case CMD_LEAVE: {
        size_t idx;
        pthread_mutex_lock(&r->mu);
        if (!wk_member(r, cid, &idx)) {		// check whether this state applies
            pthread_mutex_unlock(&r->mu);
            wk_send_reply(cid, OP_NONE, rn, "", "ERR LEAVE not_member");
            return;			// return the resulting value to the caller
        }
        uint64_t seq = r->next_seq++;
        char eline[128];
        ll = snprintf(line, sizeof line, "OK LEAVE %s", rn);
        int el = snprintf(eline, sizeof eline, "EVENT %s %llu LEAVE %s", rn, (unsigned long long)seq, un);
        put_reply_event(&b, cid, OP_DEL, rn, "", line, (size_t)ll, r->mem, r->nmem, eline, (size_t)el);
        r->mem[idx] = r->mem[--r->nmem];
        wk_emit(r, seq, &b);
        pthread_mutex_unlock(&r->mu);
        return;		// return the resulting value to the caller
    }
    case CMD_SAY: {
        pthread_mutex_lock(&r->mu);
        if (!wk_member(r, cid, NULL)) {		// check whether this state applies
            pthread_mutex_unlock(&r->mu);
            wk_send_reply(cid, OP_NONE, rn, "", "ERR SAY not_member");
            return;			// return the resulting value to the caller
        }
        uint64_t seq = r->next_seq++;
        Buf lb = {0};
        char eline[128];
        int el = snprintf(eline, sizeof eline, "EVENT %s %llu MSG %s ", rn, (unsigned long long)seq, un);
        buf_put(&lb, eline, (size_t)el);
        buf_put(&lb, text, tl);
        ll = snprintf(line, sizeof line, "OK SAY %s %llu", rn, (unsigned long long)seq);
        put_reply_event(&b, cid, OP_NONE, rn, "", line, (size_t)ll, r->mem, r->nmem, lb.p, lb.len);
        free(lb.p);
        if (g_delay > 0) {			// check whether this state applies
            pthread_mutex_unlock(&r->mu);
            sleep_ms(g_delay);
            pthread_mutex_lock(&r->mu);
        }
        wk_emit(r, seq, &b);
        pthread_mutex_unlock(&r->mu);
        return;			// return the resulting value to the caller
    }
    case CMD_GET: {
        const char *err = NULL;
        pthread_mutex_lock(&r->mu);
        if (!wk_member(r, cid, NULL)) err = "ERR GET not_member";		// check whether this state applies
        else if (!fl_find(r->files, fn)) err = "ERR GET no_such_file";
        pthread_mutex_unlock(&r->mu);
        if (err) { wk_send_reply(cid, OP_NONE, rn, fn, err); return; }		// check whether this state applies
        ll = snprintf(line, sizeof line, "OK GET %s %s", rn, fn);
        put_reply(&b, cid, OP_GETOK, rn, fn, line, (size_t)ll);
        wk_write(b.p, b.len);
        free(b.p);
        return;			// return the resulting value to the caller
    }
    case CMD_PUT: {
        const char *err = NULL;
        pthread_mutex_lock(&r->mu);
        if (!wk_member(r, cid, NULL)) err = "ERR PUT not_member";		// check whether this state applies
        else if (fl_find(r->files, fn)) err = "ERR PUT exists";
        else if (fl_find(r->busy, fn)) err = "ERR PUT busy";
        else fl_add(&r->busy, fn, size);
        pthread_mutex_unlock(&r->mu);
        if (err) { wk_send_reply(cid, OP_NONE, rn, fn, err); return; }			// check whether this state applies
        Upload *u = xmalloc(sizeof *u);
        memset(u, 0, sizeof *u);
        u->cid = cid; u->room = r; u->size = size; u->fd = -1;
        snprintf(u->file, sizeof u->file, "%s", fn);
        snprintf(u->user, sizeof u->user, "%s", un);
        char dpath[PATH_MAX];
        snprintf(dpath, sizeof dpath, "%s/%s", g_dir, rn);
        mkdir(dpath, 0777);
        snprintf(u->tmp, sizeof u->tmp, "%s/%s/.up.%llx.%s", g_dir, rn, (unsigned long long)cid, fn);
        u->fd = open(u->tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (u->fd < 0) {			// handle the failure or mismatch case
            pthread_mutex_lock(&r->mu);
            fl_del(&r->busy, fn);
            pthread_mutex_unlock(&r->mu);
            wk_send_reply(cid, OP_NONE, rn, fn, "ERR PUT failed");
            free(u);
            return;		// return the resulting value to the caller
        }
        if (size == 0) { wk_upload_complete(u); return; }		// handle the failure or mismatch case
        pthread_mutex_lock(&wk_upmu);
        u->next = wk_ups;
        wk_ups = u;
        pthread_mutex_unlock(&wk_upmu);
        wk_send_reply(cid, OP_ACCEPT, rn, fn, "");
        return;			// return the resulting value to the caller
    }
    default:
        return;			// return the resulting value to the caller
    }
}


static void wk_unlink_upload(Upload *u) {		// implement the wk unlink upload routine
    for (Upload **pp = &wk_ups; *pp; pp = &(*pp)->next)		// iterate through the applicable entries
        if (*pp == u) { *pp = u->next; return; }			// handle the failure or mismatch case
}
static Upload *wk_find_upload(uint64_t cid) {			// implement the wk find upload routine
    for (Upload *u = wk_ups; u; u = u->next) if (u->cid == cid) return u;		// iterate through the applicable entries
    return NULL;			// return the resulting value to the caller
}

static void wk_do_data(Rd *rd) {		// implement the wk do data routine
    uint64_t cid = rd_u64(rd);
    uint64_t off = rd_u64(rd);
    if (rd->bad) return;			// check whether this state applies
    const char *data = (const char *)rd->p;
    size_t n = rd->n;
    pthread_mutex_lock(&wk_upmu);
    Upload *u = wk_find_upload(cid);
    if (!u || u->cancelled) { pthread_mutex_unlock(&wk_upmu); return; }			// release the mutex after updating shared state
    u->active++;
    int fd = u->fd;
    pthread_mutex_unlock(&wk_upmu);

    bool err = false;
    size_t done = 0;
    while (done < n) {			// continue while the condition remains true
        ssize_t w = pwrite(fd, data + done, n - done, (off_t)(off + done));
        if (w > 0) done += (size_t)w;			// check whether this state applies
        else if (w < 0 && errno == EINTR) continue;
        else { err = true; break; }
    }

    int action = 0;
    pthread_mutex_lock(&wk_upmu);
    u->active--;
    u->written += n;
    if (err) u->err = true;		// check whether this state applies
    if (u->active == 0) {		// handle the failure or mismatch case
        if (u->cancelled) { wk_unlink_upload(u); action = 1; }		// check whether this state applies
        else if (u->written >= u->size) { wk_unlink_upload(u); action = 2; }
    }
    pthread_mutex_unlock(&wk_upmu);
    if (action == 1) wk_upload_cancel(u);			// handle the failure or mismatch case
    else if (action == 2) wk_upload_complete(u);
}

static void wk_do_cancel(Rd *rd) {		// implement the wk do cancel routine
    uint64_t cid = rd_u64(rd);
    if (rd->bad) return;		// check whether this state applies
    pthread_mutex_lock(&wk_upmu);
    Upload *u = wk_find_upload(cid);
    bool act = false;
    if (u) {		// check whether this state applies
        u->cancelled = true;
        if (u->active == 0) { wk_unlink_upload(u); act = true; }		// handle the failure or mismatch case
    }
    pthread_mutex_unlock(&wk_upmu);
    if (act) wk_upload_cancel(u);			// check whether this state applies
}

static void wk_do_disc(Rd *rd) {		// implement the wk do disc routine
    uint64_t cid = rd_u64(rd);
    char un[17];
    rd_str8(rd, un, sizeof un);
    uint32_t n = rd_u32(rd);
    for (uint32_t i = 0; i < n && !rd->bad; i++) {		// iterate through the applicable entries
        char rn[17];
        rd_str8(rd, rn, sizeof rn);
        if (rd->bad || !rn[0]) break;			// check whether this state applies
        WRoom *r = wk_room(rn, false);
        if (!r) continue;			// check whether this state applies
        size_t idx;
        pthread_mutex_lock(&r->mu);
        if (wk_member(r, cid, &idx)) {		// check whether this state applies
            r->mem[idx] = r->mem[--r->nmem];
            uint64_t seq = r->next_seq++;
            char line[128];
            int ll = snprintf(line, sizeof line, "EVENT %s %llu LEAVE %s", rn, (unsigned long long)seq, un);
            Buf b = {0};
            put_event(&b, r->mem, r->nmem, line, (size_t)ll);
            wk_emit(r, seq, &b);
        }
        pthread_mutex_unlock(&r->mu);
    }
}

static void wk_handle(unsigned char *t, size_t len) {		// implement the wk handle routine
    Rd rd = { t, len, 0 };
    int type = (int)rd_u8(&rd);
    switch (type) {		// dispatch according to the operation value
    case M_CMD: wk_do_cmd(&rd); break;		// handle this operation case
    case M_DATA: wk_do_data(&rd); break;			// handle this operation case
    case M_CANCEL: wk_do_cancel(&rd); break;			// handle this operation case
    case M_DISC: wk_do_disc(&rd); break;		// handle this operation case
    default: break;
    }
}

typedef struct { size_t len; unsigned char data[]; } Task;

static void *wk_pool(void *arg) {		// implement the wk pool routine
    (void)arg;
    for (;;) {			// iterate through the applicable entries
        pthread_mutex_lock(&wk_qmu);
        while (wk_qn == 0 && !wk_stop) pthread_cond_wait(&wk_qne, &wk_qmu);		// wait until the worker queue changes
        if (wk_qn == 0) { pthread_mutex_unlock(&wk_qmu); break; }			// release the mutex after updating shared state
        Task *t = wk_q[wk_qh];
        wk_qh = (wk_qh + 1) % g_Q;
        wk_qn--;
        wk_active++;
        pthread_cond_signal(&wk_qnf);
        pthread_mutex_unlock(&wk_qmu);

        wk_handle(t->data, t->len);
        free(t);

        pthread_mutex_lock(&wk_qmu);
        wk_active--;
        if (wk_qn == 0 && wk_active == 0) pthread_cond_broadcast(&wk_qidle);		// wake or signal workers waiting for work
        pthread_mutex_unlock(&wk_qmu);
    }
    return NULL;		// return the resulting value to the caller
}

static void wk_push(Task *t) {			// implement the wk push routine
    pthread_mutex_lock(&wk_qmu);
    while (wk_qn == g_Q) pthread_cond_wait(&wk_qnf, &wk_qmu);		// wait until the worker queue changes
    wk_q[(wk_qh + wk_qn) % g_Q] = t;
    wk_qn++;
    pthread_cond_signal(&wk_qne);
    pthread_mutex_unlock(&wk_qmu);
}


static void clean_room_dir(const char *room) {		// implement the clean room dir routine
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/%s", g_dir, room);
    for (int pass = 0; pass < 8; pass++) {			// iterate through the applicable entries
        DIR *d = opendir(path);
        if (!d) return;			// check whether this state applies
        char **names = NULL;
        size_t n = 0, cap = 0;
        struct dirent *e;
        while ((e = readdir(d))) {		// continue while the condition remains true
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;			// check whether this state applies
            if (n == cap) { cap = cap ? cap * 2 : 16; names = xrealloc(names, cap * sizeof *names); }		// grow or allocate the required storage
            names[n++] = xstrndup(e->d_name, strlen(e->d_name));
        }
        closedir(d);
        for (size_t i = 0; i < n; i++) {		// iterate through the applicable entries
            char fp[2 * PATH_MAX];
            snprintf(fp, sizeof fp, "%s/%s", path, names[i]);
            unlink(fp);
            free(names[i]);
        }
        free(names);
        if (n == 0) return;		// handle the failure or mismatch case
    }
}

static void close_fds_except(int a, int b) {		// implement the close fds except routine
    int *fds = NULL;
    size_t n = 0, cap = 0;
    DIR *d = opendir("/proc/self/fd");
    if (d) {		// check whether this state applies
        int dfd = dirfd(d);
        struct dirent *e;
        while ((e = readdir(d))) {		// continue while the condition remains true
            if (e->d_name[0] < '0' || e->d_name[0] > '9') continue;		// check whether this state applies
            int fd = atoi(e->d_name);
            if (fd <= 2 || fd == a || fd == b || fd == dfd) continue;			// handle the failure or mismatch case
            if (n == cap) { cap = cap ? cap * 2 : 64; fds = xrealloc(fds, cap * sizeof *fds); }		// grow or allocate the required storage
            fds[n++] = fd;
        }
        closedir(d);
        for (size_t i = 0; i < n; i++) close(fds[i]);		// close the descriptor and report errors
        free(fds);
    } else {
        long m = sysconf(_SC_OPEN_MAX);
        if (m < 0 || m > 65536) m = 65536;			// handle the failure or mismatch case
        for (int fd = 3; fd < m; fd++) if (fd != a && fd != b) close(fd);		// close the descriptor and report errors
    }
}

static void worker_main(int id, int req, int rep) {			// implement the worker main routine
    wk_id = id;
    wk_req = req;
    wk_rep = rep;
    for (int i = 0; i < g_nrooms; i++)		// iterate through the applicable entries
        if (g_rooms[i].worker == id) clean_room_dir(g_rooms[i].name);		// handle the failure or mismatch case

    wk_q = xmalloc(sizeof(void *) * (size_t)g_Q);
    pthread_t *th = xmalloc(sizeof(pthread_t) * (size_t)g_T);
    for (int i = 0; i < g_T; i++) {		// iterate through the applicable entries
        if (pthread_create(&th[i], NULL, wk_pool, NULL) != 0) { perror("pthread_create"); _exit(1); }			// handle the failure or mismatch case
    }
    {
        Buf b = {0};
        size_t s = frame_begin(&b, W_READY);
        frame_end(&b, s);
        wk_write(b.p, b.len);
        free(b.p);
    }

    Buf rb = {0};
    size_t roff = 0;
    for (;;) {			// iterate through the applicable entries
        buf_reserve(&rb, 65536);
        ssize_t n = read(req, rb.p + rb.len, rb.cap - rb.len);
        if (n < 0 && errno == EINTR) continue;		// handle the failure or mismatch case
        if (n <= 0) break;			// check whether this state applies
        rb.len += (size_t)n;
        while (rb.len - roff >= 4) {		// continue while the condition remains true
            uint32_t fl;
            memcpy(&fl, rb.p + roff, 4);
            if (rb.len - roff - 4 < fl) break;		// check whether this state applies
            Task *t = xmalloc(sizeof(Task) + fl);
            t->len = fl;
            memcpy(t->data, rb.p + roff + 4, fl);
            roff += 4 + (size_t)fl;
            wk_push(t);
        }
        if (roff > 0) {			// check whether this state applies
            memmove(rb.p, rb.p + roff, rb.len - roff);
            rb.len -= roff;
            roff = 0;
        }
    }
    free(rb.p);


    pthread_mutex_lock(&wk_qmu);
    while (wk_qn > 0 || wk_active > 0) pthread_cond_wait(&wk_qidle, &wk_qmu);			// wait until the worker queue changes
    wk_stop = true;
    pthread_cond_broadcast(&wk_qne);
    pthread_mutex_unlock(&wk_qmu);
    for (int i = 0; i < g_T; i++) pthread_join(th[i], NULL);		// iterate through the applicable entries


    pthread_mutex_lock(&wk_upmu);
    Upload *u = wk_ups;
    wk_ups = NULL;
    pthread_mutex_unlock(&wk_upmu);
    while (u) {		// continue while the condition remains true
        Upload *nx = u->next;
        wk_upload_cancel(u);
        u = nx;
    }
    close(req);
    close(rep);
    _exit(0);
}





enum { ST_IDLE, ST_WAIT, ST_PUT_STREAM, ST_PUT_FINAL, ST_DISCARD, ST_DOWNLOAD };
enum { K_CMD = 1, K_DATA, K_CANCEL, K_DISC };

typedef struct { char *p; size_t len, off; int kind; uint64_t cid; } WMsg;

typedef struct Worker {
    int id;
    pid_t pid;
    int req_fd, rep_fd;
    WMsg *q;
    size_t qh, qn, qcap;
    size_t backlog;
    char *rb;
    size_t rlen, rcap;
    bool alive, ready, eof, reaped, killed, req_broken, has_blocked;
    int nrooms;
} Worker;

typedef struct Client {
    uint64_t id;
    int slot, fd;
    bool registered;
    char name[17];
    struct Client *nnext;
    char *in;
    size_t in_off, in_len, in_cap;
    bool in_eof, hup, sock_dead;
    char *out;
    size_t out_off, out_len, out_cap;
    int *rooms;
    int nrooms, caprooms;
    int st, cmd, cw;
    bool passed;
    char *held;
    size_t held_len;
    int blocked_on;
    uint64_t up_rem, up_off;
    char *stash;
    int dl_fd;
    uint64_t dl_off, dl_size;
    char dl_room[17], dl_file[33];
    bool gone, disc_done, bye;
    int64_t last_progress;
    uint64_t stream_pos;            // bytes of client input consumed so far
    uint64_t fail_cut[16];          // commands starting before this input position ...
    int fail_rooms[16];             // ... for rooms that existed when that worker crashed get "failed"
} Client;

#define NH 4096
static Worker g_workers[16];
static Client **g_clients;
static int g_ncl;
static uint64_t g_gen = 1;
static Client *g_names[NH];
static int g_sigpipe[2] = { -1, -1 };
static int g_listen = -1;
static bool g_shutdown, g_ready_printed;
static int64_t g_shutdown_at, g_last_cont;
static char g_dlbuf[CHUNK];

static void logical_disconnect(Client *c, bool keep_output);			// implement the logical disconnect routine
static void client_progress(Client *c);			// implement the client progress routine
static void client_finalize(Client *c);		// implement the client finalize routine
static void spawn_worker(Worker *w);			// implement the spawn worker routine



static Client *client_lookup(uint64_t id) {			// implement the client lookup routine
    uint64_t slot = id & 0xFFFFFF;
    if (slot >= (uint64_t)g_ncl) return NULL;		// check whether this state applies
    Client *c = g_clients[slot];
    return (c && c->id == id) ? c : NULL;		// return the resulting value to the caller
}

static Client *name_find(const char *s, size_t n) {		// implement the name find routine
    for (Client *c = g_names[hstr(s, n) % NH]; c; c = c->nnext)		// iterate through the applicable entries
        if (strlen(c->name) == n && !memcmp(c->name, s, n)) return c;		// handle the failure or mismatch case
    return NULL;		// return the resulting value to the caller
}
static void name_add(Client *c) {		// implement the name add routine
    unsigned h = hstr(c->name, strlen(c->name)) % NH;
    c->nnext = g_names[h];
    g_names[h] = c;
}
static void name_del(Client *c) {		// implement the name del routine
    unsigned h = hstr(c->name, strlen(c->name)) % NH;
    for (Client **pp = &g_names[h]; *pp; pp = &(*pp)->nnext)		// iterate through the applicable entries
        if (*pp == c) { *pp = c->nnext; return; }		// handle the failure or mismatch case
}

static int room_find(const char *s, size_t n) {			// implement the room find routine
    for (int i = g_roomhash[hstr(s, n) % RH]; i >= 0; i = g_rooms[i].hnext)		// iterate through the applicable entries
        if (strlen(g_rooms[i].name) == n && !memcmp(g_rooms[i].name, s, n)) return i;		// handle the failure or mismatch case
    return -1;			// return the resulting value to the caller
}
static int room_create(const char *s, size_t n) {		// implement the room create routine
    int best = 0;
    for (int i = 1; i < g_W; i++) if (g_workers[i].nrooms < g_workers[best].nrooms) best = i;		// iterate through the applicable entries
    if (g_nrooms == g_caprooms) {			// handle the failure or mismatch case
        g_caprooms = g_caprooms ? g_caprooms * 2 : 64;
        g_rooms = xrealloc(g_rooms, sizeof(MRoom) * (size_t)g_caprooms);
    }
    int idx = g_nrooms++;
    memcpy(g_rooms[idx].name, s, n);
    g_rooms[idx].name[n] = 0;
    g_rooms[idx].worker = best;
    unsigned h = hstr(s, n) % RH;
    g_rooms[idx].hnext = g_roomhash[h];
    g_roomhash[h] = idx;
    g_workers[best].nrooms++;
    return idx;		// return the resulting value to the caller
}



static void view_add(Client *c, int ri) {		// implement the view add routine
    for (int i = 0; i < c->nrooms; i++) if (c->rooms[i] == ri) return;		// iterate through the applicable entries
    if (c->nrooms == c->caprooms) {		// handle the failure or mismatch case
        c->caprooms = c->caprooms ? c->caprooms * 2 : 8;
        c->rooms = xrealloc(c->rooms, sizeof(int) * (size_t)c->caprooms);
    }
    c->rooms[c->nrooms++] = ri;
}
static void view_del(Client *c, int ri) {		// implement the view del routine
    for (int i = 0; i < c->nrooms; i++)		// iterate through the applicable entries
        if (c->rooms[i] == ri) { c->rooms[i] = c->rooms[--c->nrooms]; return; }			// handle the failure or mismatch case
}



static void wq_push(Worker *w, char *p, size_t len, int kind, uint64_t cid) {			// implement the wq push routine
    if (g_shutdown && w->req_fd < 0) { free(p); return; }			// release memory owned by this object
    if (w->qn == w->qcap) {			// handle the failure or mismatch case
        size_t nc = w->qcap ? w->qcap * 2 : 64;
        WMsg *nq = xmalloc(sizeof(WMsg) * nc);
        for (size_t i = 0; i < w->qn; i++) nq[i] = w->q[(w->qh + i) % w->qcap];			// iterate through the applicable entries
        free(w->q);
        w->q = nq;
        w->qh = 0;
        w->qcap = nc;
    }
    WMsg m = { p, len, 0, kind, cid };
    w->q[(w->qh + w->qn) % w->qcap] = m;
    w->qn++;
    w->backlog += len;
}

static void wake_blocked(Worker *w) {			// implement the wake blocked routine
    if (!w->has_blocked || w->backlog >= WLIMIT) return;		// check whether this state applies
    w->has_blocked = false;
    for (int i = 0; i < g_ncl; i++) {			// iterate through the applicable entries
        Client *c = g_clients[i];
        if (c && c->blocked_on == w->id) {			// handle the failure or mismatch case
            c->blocked_on = -1;
            client_progress(c);
        }
    }
}

static void worker_flush(Worker *w) {		// implement the worker flush routine
    while (w->qn > 0 && w->req_fd >= 0 && !w->req_broken) {		// continue while the condition remains true
        WMsg *m = &w->q[w->qh];
        ssize_t n = write(w->req_fd, m->p + m->off, m->len - m->off);
        if (n < 0) {		// handle the failure or mismatch case
            if (errno == EINTR) continue;			// handle the failure or mismatch case
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;		// handle the failure or mismatch case
            w->req_broken = true;
            break;
        }
        m->off += (size_t)n;
        w->backlog -= (size_t)n;
        if (m->off == m->len) {		// handle the failure or mismatch case
            if (m->kind == K_CMD) {		// handle the failure or mismatch case
                Client *c = client_lookup(m->cid);
                if (c && c->cw == w->id) c->passed = true;			// handle the failure or mismatch case
            }
            free(m->p);
            w->qh = (w->qh + 1) % w->qcap;
            w->qn--;
        }
    }
    wake_blocked(w);
}



static bool can_send(Client *c) { return !c->gone && c->fd >= 0 && !c->sock_dead; }		// implement the can send routine

static char *out_reserve(Client *c, size_t n) {		// implement the out reserve routine
    if (c->out_off + c->out_len + n > c->out_cap) {		// check whether this state applies
        if (c->out_off > 0) {		// check whether this state applies
            memmove(c->out, c->out + c->out_off, c->out_len);
            c->out_off = 0;
        }
        if (c->out_len + n > c->out_cap) {		// check whether this state applies
            size_t nc = c->out_cap ? c->out_cap : 1024;
            while (nc < c->out_len + n) nc *= 2;			// continue while the condition remains true
            c->out = xrealloc(c->out, nc);
            c->out_cap = nc;
        }
    }
    return c->out + c->out_off + c->out_len;		// return the resulting value to the caller
}


static void out_line2(Client *c, const char *a, size_t al, const char *b, size_t bl) {			// implement the out line2 routine
    if (!can_send(c)) return;		// send the response to the peer
    size_t n = al + bl + 1;
    if (c->out_len + n > g_O) { logical_disconnect(c, false); return; }		// check whether this state applies
    if (c->out_len == 0) c->last_progress = now_ms();		// handle the failure or mismatch case
    char *p = out_reserve(c, n);
    memcpy(p, a, al);
    memcpy(p + al, b, bl);
    p[al + bl] = '\n';
    c->out_len += n;
}
static void out_line(Client *c, const char *s) { out_line2(c, s, strlen(s), "", 0); }			// implement the strlen routine

static void client_flush(Client *c) {			// implement the client flush routine
    while (c->fd >= 0 && c->out_len > 0 && !c->sock_dead) {			// continue while the condition remains true
        ssize_t n = send(c->fd, c->out + c->out_off, c->out_len, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {			// check whether this state applies
            c->out_off += (size_t)n;
            c->out_len -= (size_t)n;
            c->last_progress = now_ms();
            if (c->out_len == 0) c->out_off = 0;		// handle the failure or mismatch case
            continue;
        }
        if (n < 0 && errno == EINTR) continue;			// handle the failure or mismatch case
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;			// handle the failure or mismatch case
        c->sock_dead = true;
        c->out_len = 0;
        c->out_off = 0;
    }
    if (c->out_len == 0 && c->out_cap > 262144) {			// handle the failure or mismatch case
        free(c->out);
        c->out = NULL;
        c->out_cap = 0;
        c->out_off = 0;
    }
}

static void close_client_fd(Client *c) {			// implement the close client fd routine
    if (c->fd < 0) return;		// handle the failure or mismatch case
    char tmp[4096];
    for (int i = 0; i < 64; i++) {			// iterate through the applicable entries
        ssize_t r = recv(c->fd, tmp, sizeof tmp, MSG_DONTWAIT);
        if (r <= 0) break;		// check whether this state applies
    }
    close(c->fd);
    c->fd = -1;
    c->out_len = 0;
    c->out_off = 0;
}



static void send_disc(Client *c) {			// implement the send disc routine
    for (int wi = 0; wi < g_W; wi++) {			// iterate through the applicable entries
        int cnt = 0;
        for (int i = 0; i < c->nrooms; i++) if (g_rooms[c->rooms[i]].worker == wi) cnt++;			// iterate through the applicable entries
        if (!cnt) continue;			// check whether this state applies
        Buf b = {0};
        size_t s = frame_begin(&b, M_DISC);
        buf_u64(&b, c->id);
        buf_str8(&b, c->name, strlen(c->name));
        buf_u32(&b, (uint32_t)cnt);
        for (int i = 0; i < c->nrooms; i++)			// iterate through the applicable entries
            if (g_rooms[c->rooms[i]].worker == wi)			// handle the failure or mismatch case
                buf_str8(&b, g_rooms[c->rooms[i]].name, strlen(g_rooms[c->rooms[i]].name));
        frame_end(&b, s);
        wq_push(&g_workers[wi], b.p, b.len, K_DISC, c->id);
    }
    c->nrooms = 0;
}


static void client_finalize(Client *c) {		// implement the client finalize routine
    if (!c->gone || c->st != ST_IDLE || c->disc_done) return;		// handle the failure or mismatch case
    c->disc_done = true;
    if (!g_shutdown && c->registered) send_disc(c);		// check whether this state applies
    c->nrooms = 0;
}

static void push_cancel(Client *c) {			// implement the push cancel routine
    Buf b = {0};
    size_t s = frame_begin(&b, M_CANCEL);
    buf_u64(&b, c->id);
    frame_end(&b, s);
    wq_push(&g_workers[c->cw], b.p, b.len, K_CANCEL, c->id);
}

static void logical_disconnect(Client *c, bool keep_output) {			// implement the logical disconnect routine
    if (c->gone) return;		// check whether this state applies
    c->gone = true;
    if (c->registered) name_del(c);		// check whether this state applies
    if (c->held) {		// check whether this state applies
        free(c->held);
        c->held = NULL;
        c->st = ST_IDLE;
        c->cw = -1;
    }
    c->blocked_on = -1;
    switch (c->st) {			// dispatch according to the operation value
    case ST_DOWNLOAD:
        if (c->dl_fd >= 0) close(c->dl_fd);		// close the descriptor and report errors
        c->dl_fd = -1;
        c->st = ST_IDLE;
        break;
    case ST_DISCARD:
        free(c->stash);
        c->stash = NULL;
        c->st = ST_IDLE;
        c->cw = -1;
        break;
    case ST_PUT_STREAM:
        if (!g_shutdown) push_cancel(c);			// check whether this state applies
        c->st = ST_PUT_FINAL;
        break;
    default:
        break;
    }
    if (!keep_output) close_client_fd(c);			// check whether this state applies
    else c->last_progress = now_ms();
    client_finalize(c);
}



static void dispatch(Client *c, int cmd, int ri, const char *file, size_t fl, uint64_t size,			// implement the dispatch routine
                     const char *text, size_t tl) {
    Buf b = {0};
    size_t s = frame_begin(&b, M_CMD);
    buf_u64(&b, c->id);
    buf_u8(&b, (unsigned)cmd);
    buf_str8(&b, g_rooms[ri].name, strlen(g_rooms[ri].name));
    buf_str8(&b, c->name, strlen(c->name));
    buf_str8(&b, file, fl);
    buf_u64(&b, size);
    buf_put(&b, text, tl);
    frame_end(&b, s);
    c->st = ST_WAIT;
    c->cmd = cmd;
    c->cw = g_rooms[ri].worker;
    c->passed = false;
    Worker *w = &g_workers[c->cw];
    if (w->backlog + b.len <= WLIMIT) {			// check whether this state applies
        wq_push(w, b.p, b.len, K_CMD, c->id);
    } else {
        c->held = b.p;
        c->held_len = b.len;
        c->blocked_on = c->cw;
        w->has_blocked = true;
    }
}

static void start_discard(Client *c, uint64_t size, const char *err) {		// implement the start discard routine
    c->cmd = CMD_PUT;
    c->cw = -1;
    if (size == 0) { c->st = ST_IDLE; out_line(c, err); return; }		// handle the failure or mismatch case
    c->st = ST_DISCARD;
    c->up_rem = size;
    free(c->stash);
    c->stash = xstrndup(err, strlen(err));
}

static void reply_err(Client *c, int cmd, const char *reason) {		// implement the reply err routine
    char line[64];
    snprintf(line, sizeof line, "ERR %s %s", cmd_names[cmd], reason);
    out_line(c, line);
}

/* true if a command that started at input position pos was received before the crash of
   the worker that owns room ri, and must therefore be answered with ERR <CMD> failed */
static bool failed_by_crash(Client *c, int ri, uint64_t pos) {
    int w = g_rooms[ri].worker;
    return ri < c->fail_rooms[w] && pos < c->fail_cut[w];
}

static void process_line(Client *c, const char *line, size_t len, uint64_t pos) {			// implement the process line routine
    size_t sp[3];
    int ns = 0;
    size_t nw = 1;
    for (size_t i = 0; i < len; i++)		// iterate through the applicable entries
        if (line[i] == ' ') { if (ns < 3) sp[ns] = i; ns++; nw++; }			// handle the failure or mismatch case
    size_t w0l = ns ? sp[0] : len;
    int cmd = CMD_NONE;
    for (int k = 1; k <= CMD_QUIT; k++)			// iterate through the applicable entries
        if (strlen(cmd_names[k]) == w0l && !memcmp(line, cmd_names[k], w0l)) { cmd = k; break; }			// handle the failure or mismatch case
    if (cmd == CMD_NONE) { out_line(c, "ERR ? unknown"); return; }		// handle the failure or mismatch case


    const char *w1 = NULL, *w2 = NULL, *w3 = NULL;
    size_t w1l = 0, w2l = 0, w3l = 0;
    if (nw >= 2) { w1 = line + sp[0] + 1; w1l = (nw >= 3 ? sp[1] : len) - sp[0] - 1; }		// check whether this state applies
    if (nw >= 3) { w2 = line + sp[1] + 1; w2l = (nw >= 4 ? sp[2] : len) - sp[1] - 1; }		// check whether this state applies
    if (nw >= 4) { w3 = line + sp[2] + 1; w3l = len - sp[2] - 1; }			// check whether this state applies

    if (cmd == CMD_PUT && nw == 4) {		// handle the failure or mismatch case
        if (w3l == 0) { logical_disconnect(c, true); return; }			// handle the failure or mismatch case
        uint64_t size = 0;
        for (size_t i = 0; i < w3l; i++) {		// iterate through the applicable entries
            if (w3[i] < '0' || w3[i] > '9') { logical_disconnect(c, true); return; }		// check whether this state applies
            unsigned d = (unsigned)(w3[i] - '0');
            if (size > (UINT64_MAX - d) / 10) size = UINT64_MAX;		// check whether this state applies
            else size = size * 10 + d;
        }
        if (!c->registered) { start_discard(c, size, "ERR PUT not_registered"); return; }		// check whether this state applies
        if (!valid_name(w1, w1l) || !valid_file(w2, w2l)) { start_discard(c, size, "ERR PUT invalid"); return; }		// check whether this state applies
        if (size > MAXFSIZE) { start_discard(c, size, "ERR PUT too_large"); return; }		// check whether this state applies
        int ri = room_find(w1, w1l);
        if (ri < 0) { start_discard(c, size, "ERR PUT not_member"); return; }		// handle the failure or mismatch case
        if (failed_by_crash(c, ri, pos)) { start_discard(c, size, "ERR PUT failed"); return; }
        c->up_rem = size;
        c->up_off = 0;
        dispatch(c, CMD_PUT, ri, w2, w2l, size, "", 0);
        return;		// return the resulting value to the caller
    }

    if (!c->registered && cmd != CMD_NICK && cmd != CMD_QUIT) { reply_err(c, cmd, "not_registered"); return; }			// handle the failure or mismatch case

    switch (cmd) {		// dispatch according to the operation value
    case CMD_NICK:
        if (nw != 2 || !valid_name(w1, w1l)) { reply_err(c, cmd, "invalid"); return; }			// handle the failure or mismatch case
        if (c->registered) { reply_err(c, cmd, "already_registered"); return; }			// check whether this state applies
        if (name_find(w1, w1l)) { reply_err(c, cmd, "taken"); return; }		// check whether this state applies
        memcpy(c->name, w1, w1l);
        c->name[w1l] = 0;
        c->registered = true;
        name_add(c);
        out_line(c, "OK NICK");
        return;			// return the resulting value to the caller
    case CMD_QUIT:
        if (nw != 1) { reply_err(c, cmd, "invalid"); return; }			// handle the failure or mismatch case
        out_line(c, "OK QUIT");
        logical_disconnect(c, true);
        return;			// return the resulting value to the caller
    case CMD_TELL: {
        if (nw < 3) { reply_err(c, cmd, "invalid"); return; }		// check whether this state applies
        const char *text = line + sp[1] + 1;
        size_t tl = len - sp[1] - 1;
        if (!valid_name(w1, w1l) || tl < 1 || tl > MAXTEXT) { reply_err(c, cmd, "invalid"); return; }			// check whether this state applies
        Client *t = name_find(w1, w1l);
        if (!t) { reply_err(c, cmd, "no_such_user"); return; }		// check whether this state applies
        out_line(c, "OK TELL");
        char pre[64];
        int pl = snprintf(pre, sizeof pre, "PRIV %s ", c->name);
        out_line2(t, pre, (size_t)pl, text, tl);
        return;		// return the resulting value to the caller
    }
    case CMD_JOIN: {
        if (nw != 2 || !valid_name(w1, w1l)) { reply_err(c, cmd, "invalid"); return; }		// handle the failure or mismatch case
        int ri = room_find(w1, w1l);
        if (ri >= 0 && failed_by_crash(c, ri, pos)) { reply_err(c, cmd, "failed"); return; }
        if (ri < 0) ri = room_create(w1, w1l);		// handle the failure or mismatch case
        dispatch(c, cmd, ri, "", 0, 0, "", 0);
        return;			// return the resulting value to the caller
    }
    case CMD_LEAVE: {
        if (nw != 2 || !valid_name(w1, w1l)) { reply_err(c, cmd, "invalid"); return; }		// handle the failure or mismatch case
        int ri = room_find(w1, w1l);
        if (ri < 0) { reply_err(c, cmd, "not_member"); return; }
        if (failed_by_crash(c, ri, pos)) { reply_err(c, cmd, "failed"); return; }		// handle the failure or mismatch case
        dispatch(c, cmd, ri, "", 0, 0, "", 0);
        return;			// return the resulting value to the caller
    }
    case CMD_SAY: {
        if (nw < 3) { reply_err(c, cmd, "invalid"); return; }			// check whether this state applies
        const char *text = line + sp[1] + 1;
        size_t tl = len - sp[1] - 1;
        if (!valid_name(w1, w1l) || tl < 1 || tl > MAXTEXT) { reply_err(c, cmd, "invalid"); return; }		// check whether this state applies
        int ri = room_find(w1, w1l);
        if (ri < 0) { reply_err(c, cmd, "not_member"); return; }
        if (failed_by_crash(c, ri, pos)) { reply_err(c, cmd, "failed"); return; }		// handle the failure or mismatch case
        dispatch(c, cmd, ri, "", 0, 0, text, tl);
        return;		// return the resulting value to the caller
    }
    case CMD_GET: {
        if (nw != 3 || !valid_name(w1, w1l) || !valid_file(w2, w2l)) { reply_err(c, cmd, "invalid"); return; }			// handle the failure or mismatch case
        int ri = room_find(w1, w1l);
        if (ri < 0) { reply_err(c, cmd, "not_member"); return; }
        if (failed_by_crash(c, ri, pos)) { reply_err(c, cmd, "failed"); return; }			// handle the failure or mismatch case
        dispatch(c, cmd, ri, w2, w2l, 0, "", 0);
        return;		// return the resulting value to the caller
    }
    case CMD_PUT:
        reply_err(c, cmd, "invalid");
        return;		// return the resulting value to the caller
    default:
        out_line(c, "ERR ? unknown");
        return;			// return the resulting value to the caller
    }
}


static void client_progress(Client *c) {		// implement the client progress routine
    for (;;) {			// iterate through the applicable entries
        if (c->gone) return;			// check whether this state applies
        if (c->held) {			// check whether this state applies
            Worker *w = &g_workers[c->cw];
            if (w->backlog + c->held_len <= WLIMIT) {		// check whether this state applies
                wq_push(w, c->held, c->held_len, K_CMD, c->id);
                c->held = NULL;
                c->blocked_on = -1;
            } else {
                c->blocked_on = c->cw;
                w->has_blocked = true;
                return;			// return the resulting value to the caller
            }
        }
        switch (c->st) {			// dispatch according to the operation value
        case ST_IDLE: {
            if (g_shutdown) return;		// check whether this state applies
            char *base = c->in + c->in_off;
            size_t lim = c->in_len < MAXLINE ? c->in_len : MAXLINE;
            char *nl = lim ? memchr(base, '\n', lim) : NULL;
            if (!nl) {		// check whether this state applies
                if (c->in_len >= MAXLINE || c->in_eof) {		// check whether this state applies
                    c->in_len = 0;
                    c->in_off = 0;
                    logical_disconnect(c, true);
                }
                return;		// return the resulting value to the caller
            }
            size_t ll = (size_t)(nl - base);
            c->in_off += ll + 1;
            c->in_len -= ll + 1;
            c->stream_pos += ll + 1;
            process_line(c, base, ll, c->stream_pos - ll - 1);
            break;
        }
        case ST_PUT_STREAM: {
            if (g_shutdown) return;			// check whether this state applies
            Worker *w = &g_workers[c->cw];
            while (c->up_rem > 0 && c->in_len > 0) {		// continue while the condition remains true
                size_t avail = w->backlog < WLIMIT ? WLIMIT - w->backlog : 0;
                if (avail <= DATA_HDR) {			// check whether this state applies
                    c->blocked_on = c->cw;
                    w->has_blocked = true;
                    return;			// return the resulting value to the caller
                }
                size_t n = c->in_len;
                if (n > c->up_rem) n = (size_t)c->up_rem;		// check whether this state applies
                if (n > CHUNK) n = CHUNK;			// check whether this state applies
                if (n > avail - DATA_HDR) n = avail - DATA_HDR;		// check whether this state applies
                Buf b = {0};
                buf_reserve(&b, DATA_HDR + n);
                size_t s = frame_begin(&b, M_DATA);
                buf_u64(&b, c->id);
                buf_u64(&b, c->up_off);
                buf_put(&b, c->in + c->in_off, n);
                frame_end(&b, s);
                wq_push(w, b.p, b.len, K_DATA, c->id);
                c->in_off += n;
                c->in_len -= n;
                c->stream_pos += n;
                c->up_rem -= n;
                c->up_off += n;
            }
            if (c->up_rem == 0) { c->st = ST_PUT_FINAL; return; }			// handle the failure or mismatch case
            if (c->in_eof) { logical_disconnect(c, true); return; }		// check whether this state applies
            return;			// return the resulting value to the caller
        }
        case ST_DISCARD: {
            if (g_shutdown) return;		// check whether this state applies
            size_t n = c->in_len;
            if (n > c->up_rem) n = (size_t)c->up_rem;			// check whether this state applies
            c->in_off += n;
            c->in_len -= n;
            c->stream_pos += n;
            c->up_rem -= n;
            if (c->up_rem == 0) {		// handle the failure or mismatch case
                char *s = c->stash;
                c->stash = NULL;
                c->st = ST_IDLE;
                c->cw = -1;
                if (s) { out_line(c, s); free(s); }		// release memory owned by this object
                break;
            }
            if (c->in_eof) { logical_disconnect(c, true); return; }		// check whether this state applies
            return;			// return the resulting value to the caller
        }
        default:
            return;		// return the resulting value to the caller
        }
    }
}



static bool want_read(Client *c) {			// implement the want read routine
    if (c->fd < 0 || c->gone || c->in_eof || g_shutdown) return false;		// handle the failure or mismatch case
    if (c->held || c->blocked_on >= 0) return false;		// check whether this state applies
    if (c->in_len >= INCAP) return false;			// check whether this state applies
    if (c->st == ST_PUT_STREAM && c->in_len > 0) return false;		// handle the failure or mismatch case
    return true;		// return the resulting value to the caller
}


static ssize_t client_read(Client *c) {		// implement the client read routine
    if (c->in_off > 0) {		// check whether this state applies
        if (c->in_len) memmove(c->in, c->in + c->in_off, c->in_len);		// check whether this state applies
        c->in_off = 0;
    }
    if (c->in_len == c->in_cap && c->in_cap < INCAP) {		// handle the failure or mismatch case
        c->in_cap = c->in_cap * 2 > INCAP ? INCAP : c->in_cap * 2;
        c->in = xrealloc(c->in, c->in_cap);
    }
    size_t space = c->in_cap - c->in_len;
    if (!space) return 0;		// check whether this state applies
    ssize_t n = recv(c->fd, c->in + c->in_len, space, MSG_DONTWAIT);
    if (n > 0) { c->in_len += (size_t)n; return n; }		// check whether this state applies
    if (n == 0) { c->in_eof = true; return 0; }		// handle the failure or mismatch case
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return -1;		// handle the failure or mismatch case
    c->in_eof = true;
    return 0;		// return the resulting value to the caller
}



static void download_step(Client *c) {		// implement the download step routine
    while (c->st == ST_DOWNLOAD) {		// continue while the condition remains true
        if (!can_send(c)) {			// send the response to the peer
            close(c->dl_fd);
            c->dl_fd = -1;
            c->st = ST_IDLE;
            return;			// return the resulting value to the caller
        }
        if (c->dl_off >= c->dl_size) {			// check whether this state applies
            close(c->dl_fd);
            c->dl_fd = -1;
            c->st = ST_IDLE;
            char line[128];
            snprintf(line, sizeof line, "OK GET %s %s", c->dl_room, c->dl_file);
            out_line(c, line);
            client_progress(c);
            return;			// return the resulting value to the caller
        }
        if (c->out_len >= CHUNK) return;		// check whether this state applies
        size_t want = c->dl_size - c->dl_off > CHUNK ? (size_t)CHUNK : (size_t)(c->dl_size - c->dl_off);
        if (want > sizeof g_dlbuf) want = sizeof g_dlbuf;		// check whether this state applies
        size_t got = 0;
        while (got < want) {		// continue while the condition remains true
            size_t left = want - got;
            if (left > sizeof g_dlbuf - got) left = sizeof g_dlbuf - got;		// check whether this state applies
            ssize_t r = pread(c->dl_fd, g_dlbuf + got, left, (off_t)(c->dl_off + got));
            if (r > 0) got += (size_t)r;			// check whether this state applies
            else if (r < 0 && errno == EINTR) continue;
            else break;
        }
        if (got == 0) { c->dl_size = c->dl_off; continue; }		// handle the failure or mismatch case
        char hdr[128];
        int hl = snprintf(hdr, sizeof hdr, "DATA %s %s %llu %zu\n", c->dl_room, c->dl_file,
                          (unsigned long long)c->dl_off, got);
        if (c->out_len == 0) c->last_progress = now_ms();		// handle the failure or mismatch case
        char *p = out_reserve(c, (size_t)hl + got);
        memcpy(p, hdr, (size_t)hl);
        memcpy(p + hl, g_dlbuf, got);
        c->out_len += (size_t)hl + got;
        c->dl_off += got;
    }
}



static void on_ready(Worker *w) {			// implement the on ready routine
    w->ready = true;
    if (g_shutdown) return;			// check whether this state applies
    if (g_ready_printed) {		// check whether this state applies
        printf("WORKER %d %ld\n", w->id, (long)w->pid);
        fflush(stdout);
        return;		// return the resulting value to the caller
    }
    for (int i = 0; i < g_W; i++) if (!g_workers[i].ready) return;		// iterate through the applicable entries
    for (int i = 0; i < g_W; i++) {		// iterate through the applicable entries
        printf("WORKER %d %ld\n", i, (long)g_workers[i].pid);
        fflush(stdout);
    }
    printf("READY\n");
    fflush(stdout);
    g_ready_printed = true;
}

static void on_event(Rd *rd);			// implement the on event routine

static void on_reply(Worker *w, Rd *rd, bool with_event) {			// implement the on reply routine
    uint64_t cid = rd_u64(rd);
    int op = (int)rd_u8(rd);
    char room[17], file[33];
    rd_str8(rd, room, sizeof room);
    rd_str8(rd, file, sizeof file);
    const char *line;
    size_t ll;
    if (with_event) {			// check whether this state applies
        ll = rd_u32(rd);
        line = rd_bytes(rd, ll);
    } else {
        line = (const char *)rd->p;
        ll = rd->n;
    }
    if (rd->bad) return;			// check whether this state applies
    Client *c = client_lookup(cid);
    if (!c || c->cw != w->id ||		// handle the failure or mismatch case
        (c->st != ST_WAIT && c->st != ST_PUT_STREAM && c->st != ST_PUT_FINAL)) {
        if (with_event) on_event(rd);			// check whether this state applies
        return;			// return the resulting value to the caller
    }

    if (op == OP_ACCEPT) {			// handle the failure or mismatch case
        if (c->st != ST_WAIT) return;		// handle the failure or mismatch case
        if (c->gone) { push_cancel(c); c->st = ST_PUT_FINAL; return; }		// check whether this state applies
        if (g_shutdown) { c->st = ST_PUT_FINAL; return; }		// check whether this state applies
        c->st = ST_PUT_STREAM;
        client_progress(c);
        return;		// return the resulting value to the caller
    }
    if (op == OP_GETOK) {			// handle the failure or mismatch case
        c->cw = -1;
        if (c->gone) { c->st = ST_IDLE; client_finalize(c); return; }		// check whether this state applies
        char path[PATH_MAX];
        snprintf(path, sizeof path, "%s/%s/%s", g_dir, room, file);
        int fd = open(path, O_RDONLY);
        struct stat stt;
        if (fd < 0 || fstat(fd, &stt) < 0) {			// handle the failure or mismatch case
            if (fd >= 0) close(fd);			// close the descriptor and report errors
            c->st = ST_IDLE;
            out_line(c, "ERR GET failed");
            client_progress(c);
            return;		// return the resulting value to the caller
        }
        c->st = ST_DOWNLOAD;
        c->dl_fd = fd;
        c->dl_off = 0;
        c->dl_size = (uint64_t)stt.st_size;
        snprintf(c->dl_room, sizeof c->dl_room, "%s", room);
        snprintf(c->dl_file, sizeof c->dl_file, "%s", file);
        download_step(c);
        return;		// return the resulting value to the caller
    }
    if (op == OP_ADD || op == OP_DEL) {			// handle the failure or mismatch case
        int ri = room_find(room, strlen(room));
        if (ri >= 0) { if (op == OP_ADD) view_add(c, ri); else view_del(c, ri); }			// handle the failure or mismatch case
    }
    if (c->cmd == CMD_PUT && c->up_rem > 0) {			// handle the failure or mismatch case
        if (c->gone) { c->st = ST_IDLE; c->cw = -1; }			// check whether this state applies
        else if (g_shutdown) { c->st = ST_IDLE; c->cw = -1; out_line(c, "ERR PUT failed"); }
        else {

            c->st = ST_DISCARD;
            c->blocked_on = -1;
            free(c->stash);
            c->stash = xstrndup(line, ll);
        }
    } else {
        c->st = ST_IDLE;
        c->cw = -1;
        out_line2(c, line, ll, "", 0);
    }

    if (with_event) on_event(rd);			// check whether this state applies
    if (c->gone) client_finalize(c);			// check whether this state applies
    else client_progress(c);
}

static void on_event(Rd *rd) {		// implement the on event routine
    uint32_t n = rd_u32(rd);
    const char *ids = rd_bytes(rd, (size_t)n * 8);
    if (rd->bad) return;		// check whether this state applies
    const char *line = (const char *)rd->p;
    size_t ll = rd->n;
    for (uint32_t i = 0; i < n; i++) {		// iterate through the applicable entries
        uint64_t id;
        memcpy(&id, ids + (size_t)i * 8, 8);
        Client *c = client_lookup(id);
        if (c && !c->gone) out_line2(c, line, ll, "", 0);			// check whether this state applies
    }
}

static void worker_frame(Worker *w, const unsigned char *p, size_t n) {			// implement the worker frame routine
    Rd rd = { p, n, 0 };
    int type = (int)rd_u8(&rd);
    if (type == W_READY) on_ready(w);			// handle the failure or mismatch case
    else if (type == W_REPLY) on_reply(w, &rd, false);
    else if (type == W_REPLYEV) on_reply(w, &rd, true);
    else if (type == W_EVENT) on_event(&rd);
}



static void fail_inflight(Client *c) {			// implement the fail inflight routine
    if (c->held) { free(c->held); c->held = NULL; }		// release memory owned by this object
    c->blocked_on = -1;
    if (g_shutdown && c->st == ST_WAIT && !c->passed) { c->st = ST_IDLE; c->cw = -1; return; }		// handle the failure or mismatch case
    if (c->cmd == CMD_PUT && c->up_rem > 0 && !c->gone && !g_shutdown && c->st != ST_PUT_FINAL) {			// handle the failure or mismatch case
        free(c->stash);
        c->stash = xstrndup("ERR PUT failed", 14);
        c->st = ST_DISCARD;
        c->cw = -1;
        return;			// return the resulting value to the caller
    }
    free(c->stash);
    c->stash = NULL;
    c->st = ST_IDLE;
    c->cw = -1;
    reply_err(c, c->cmd, "failed");
}

static void worker_dead(Worker *w) {		// implement the worker dead routine
    bool killed = w->killed;
    int id = w->id;
    if (w->req_fd >= 0) { close(w->req_fd); w->req_fd = -1; }			// close the descriptor and report errors
    if (w->rep_fd >= 0) { close(w->rep_fd); w->rep_fd = -1; }			// close the descriptor and report errors
    for (size_t i = 0; i < w->qn; i++) free(w->q[(w->qh + i) % w->qcap].p);			// release memory owned by this object
    w->qn = 0;
    w->qh = 0;
    w->backlog = 0;
    w->rlen = 0;
    w->alive = false;
    w->ready = false;
    w->has_blocked = false;

    if (!g_shutdown || killed) {			// check whether this state applies

        for (int i = 0; i < g_ncl; i++) {		// iterate through the applicable entries
            Client *c = g_clients[i];
            if (!c) continue;			// check whether this state applies
            int lost[64];
            int nl = 0, k = 0;
            int *extra = NULL;
            int ne = 0;
            for (int j = 0; j < c->nrooms; j++) {		// iterate through the applicable entries
                int ri = c->rooms[j];
                if (g_rooms[ri].worker == id) {		// handle the failure or mismatch case
                    if (nl < 64) lost[nl++] = ri;		// check whether this state applies
                    else { extra = xrealloc(extra, sizeof(int) * (size_t)(ne + 1)); extra[ne++] = ri; }
                } else {
                    c->rooms[k++] = ri;
                }
            }
            c->nrooms = k;
            /* complete commands already received from this client (up to the last newline
               in its input buffer) for this worker's rooms will get "failed" */
            {
                uint64_t cut = c->stream_pos;
                for (size_t q = c->in_len; q > 0; q--)
                    if (c->in[c->in_off + q - 1] == '\n') { cut = c->stream_pos + q; break; }
                c->fail_cut[id] = cut;
                c->fail_rooms[id] = g_nrooms;
            }
            for (int j = 0; j < nl + ne; j++) {		// iterate through the applicable entries
                int ri = j < nl ? lost[j] : extra[j - nl];
                char line[64];
                snprintf(line, sizeof line, "RESET %s", g_rooms[ri].name);
                out_line(c, line);
            }
            free(extra);
        }

        for (int i = 0; i < g_ncl; i++) {			// iterate through the applicable entries
            Client *c = g_clients[i];
            if (!c || c->cw != id) continue;		// handle the failure or mismatch case
            if (c->st == ST_IDLE || c->st == ST_DOWNLOAD) continue;		// handle the failure or mismatch case
            fail_inflight(c);
        }
    } else {

        for (int i = 0; i < g_ncl; i++) {		// iterate through the applicable entries
            Client *c = g_clients[i];
            if (!c || c->cw != id) continue;		// handle the failure or mismatch case
            if (c->st == ST_IDLE || c->st == ST_DOWNLOAD) continue;			// handle the failure or mismatch case
            if (c->held) { free(c->held); c->held = NULL; }		// release memory owned by this object
            c->st = ST_IDLE;
            c->cw = -1;
        }
    }
    if (!g_shutdown) spawn_worker(w);		// check whether this state applies
    for (int i = 0; i < g_ncl; i++) {		// iterate through the applicable entries
        Client *c = g_clients[i];
        if (!c) continue;			// check whether this state applies
        if (c->gone) client_finalize(c);			// check whether this state applies
        else client_progress(c);
    }
}

static void worker_read(Worker *w) {		// implement the worker read routine
    size_t total = 0;
    while (w->rep_fd >= 0 && total < 1048576) {			// continue while the condition remains true
        if (w->rcap - w->rlen < 65536) {		// check whether this state applies
            w->rcap = w->rcap ? w->rcap * 2 : 131072;
            while (w->rcap - w->rlen < 65536) w->rcap *= 2;			// continue while the condition remains true
            w->rb = xrealloc(w->rb, w->rcap);
        }
        ssize_t n = read(w->rep_fd, w->rb + w->rlen, w->rcap - w->rlen);
        if (n < 0) {			// handle the failure or mismatch case
            if (errno == EINTR) continue;		// handle the failure or mismatch case
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;		// handle the failure or mismatch case
            n = 0;
        }
        if (n == 0) {		// handle the failure or mismatch case
            close(w->rep_fd);
            w->rep_fd = -1;
            w->eof = true;
            break;
        }
        w->rlen += (size_t)n;
        total += (size_t)n;
        size_t off = 0;
        while (w->rlen - off >= 4) {			// continue while the condition remains true
            uint32_t fl;
            memcpy(&fl, w->rb + off, 4);
            if (w->rlen - off - 4 < fl) break;		// check whether this state applies
            worker_frame(w, (const unsigned char *)w->rb + off + 4, fl);
            off += 4 + (size_t)fl;
        }
        if (off) {		// check whether this state applies
            memmove(w->rb, w->rb + off, w->rlen - off);
            w->rlen -= off;
        }
    }
    if (w->eof && w->reaped && w->alive) worker_dead(w);			// check whether this state applies
}

static void reap_children(void) {			// implement the reap children routine
    int status;
    pid_t p;
    while ((p = waitpid(-1, &status, WNOHANG)) > 0) {		// continue while the condition remains true
        for (int i = 0; i < g_W; i++) {			// iterate through the applicable entries
            Worker *w = &g_workers[i];
            if (w->alive && w->pid == p && !w->reaped) {		// handle the failure or mismatch case
                w->reaped = true;
                w->killed = !(WIFEXITED(status) && WEXITSTATUS(status) == 0);
                if (w->eof) worker_dead(w);			// check whether this state applies
                break;
            }
        }
    }
}

static void on_signal(int sig) {		// implement the on signal routine
    int e = errno;
    unsigned char b = (unsigned char)sig;
    ssize_t r = write(g_sigpipe[1], &b, 1);
    (void)r;
    errno = e;
}

static void spawn_worker(Worker *w) {			// implement the spawn worker routine
    int req[2], rep[2];
    if (pipe(req) < 0 || pipe(rep) < 0) { perror("pipe"); exit(1); }			// handle the failure or mismatch case
    sigset_t blk, old;
    sigemptyset(&blk);
    sigaddset(&blk, SIGINT);
    sigaddset(&blk, SIGTERM);
    sigaddset(&blk, SIGCHLD);
    sigprocmask(SIG_BLOCK, &blk, &old);
    fflush(stdout);
    pid_t pid = fork();
    if (pid < 0) { perror("fork"); exit(1); }			// handle the failure or mismatch case
    if (pid == 0) {			// handle the failure or mismatch case
        signal(SIGINT, SIG_IGN);
        signal(SIGTERM, SIG_IGN);
        signal(SIGCHLD, SIG_DFL);
        signal(SIGPIPE, SIG_IGN);
        sigset_t none;
        sigemptyset(&none);
        sigprocmask(SIG_SETMASK, &none, NULL);
        close_fds_except(req[0], rep[1]);
        worker_main(w->id, req[0], rep[1]);
        _exit(0);
    }
    sigprocmask(SIG_SETMASK, &old, NULL);
    close(req[0]);
    close(rep[1]);
    set_nonblock(req[1]);
    set_nonblock(rep[0]);
    w->pid = pid;
    w->req_fd = req[1];
    w->rep_fd = rep[0];
    w->alive = true;
    w->ready = w->eof = w->reaped = w->killed = w->req_broken = false;
    w->rlen = 0;
}



static void new_client(int fd) {			// implement the new client routine
    set_nonblock(fd);
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    int slot = -1;
    for (int i = 0; i < g_ncl; i++) if (!g_clients[i]) { slot = i; break; }			// iterate through the applicable entries
    if (slot < 0) {			// handle the failure or mismatch case
        int nc = g_ncl ? g_ncl * 2 : 64;
        g_clients = xrealloc(g_clients, sizeof(Client *) * (size_t)nc);
        for (int i = g_ncl; i < nc; i++) g_clients[i] = NULL;		// iterate through the applicable entries
        slot = g_ncl;
        g_ncl = nc;
    }
    Client *c = xmalloc(sizeof *c);
    memset(c, 0, sizeof *c);
    c->id = (g_gen++ << 24) | (uint64_t)slot;
    c->slot = slot;
    c->fd = fd;
    c->in_cap = 4096;
    c->in = xmalloc(c->in_cap);
    c->st = ST_IDLE;
    c->cw = -1;
    c->blocked_on = -1;
    c->dl_fd = -1;
    c->last_progress = now_ms();
    g_clients[slot] = c;
}

static void free_client(Client *c) {			// implement the free client routine
    g_clients[c->slot] = NULL;
    if (c->fd >= 0) close(c->fd);			// close the descriptor and report errors
    if (c->dl_fd >= 0) close(c->dl_fd);		// close the descriptor and report errors
    free(c->in);
    free(c->out);
    free(c->rooms);
    free(c->held);
    free(c->stash);
    free(c);
}



static void start_shutdown(void) {		// implement the start shutdown routine
    if (g_shutdown) return;			// check whether this state applies
    g_shutdown = true;
    g_shutdown_at = g_last_cont = now_ms();
    if (g_listen >= 0) { close(g_listen); g_listen = -1; }		// close the descriptor and report errors

    for (int wi = 0; wi < g_W; wi++) {			// iterate through the applicable entries
        Worker *w = &g_workers[wi];
        size_t keep = 0;
        WMsg *nq = w->qcap ? xmalloc(sizeof(WMsg) * w->qcap) : NULL;
        size_t nb = 0;
        for (size_t i = 0; i < w->qn; i++) {			// iterate through the applicable entries
            WMsg m = w->q[(w->qh + i) % w->qcap];
            bool k = (i == 0 && m.off > 0) || m.kind == K_DISC || m.kind == K_CANCEL;
            if (k) { nq[keep++] = m; nb += m.len - m.off; continue; }			// check whether this state applies
            if (m.kind == K_CMD) {			// handle the failure or mismatch case
                Client *c = client_lookup(m.cid);
                if (c && c->cw == wi && c->st == ST_WAIT && !c->passed) { c->st = ST_IDLE; c->cw = -1; }			// handle the failure or mismatch case
            }
            free(m.p);
        }
        free(w->q);
        w->q = nq;
        w->qh = 0;
        w->qn = keep;
        w->backlog = nb;
        w->has_blocked = false;
        if (w->alive) kill(w->pid, SIGCONT);		// check whether this state applies
    }
    for (int i = 0; i < g_ncl; i++) {		// iterate through the applicable entries
        Client *c = g_clients[i];
        if (!c) continue;		// check whether this state applies
        if (c->held) { free(c->held); c->held = NULL; c->st = ST_IDLE; c->cw = -1; }		// release memory owned by this object
        c->blocked_on = -1;
        if (c->st == ST_DISCARD) {		// handle the failure or mismatch case
            bool worker_rejected = c->cw >= 0;
            free(c->stash);
            c->stash = NULL;
            c->st = ST_IDLE;
            c->cw = -1;
            if (worker_rejected) out_line(c, "ERR PUT failed");		// check whether this state applies
        } else if (c->st == ST_PUT_STREAM) {
            c->st = ST_PUT_FINAL;
        }
        if (c->gone) client_finalize(c);			// check whether this state applies
    }
}

static bool all_workers_gone(void) {			// implement the all workers gone routine
    for (int i = 0; i < g_W; i++) if (g_workers[i].alive) return false;		// iterate through the applicable entries
    return true;		// return the resulting value to the caller
}

static void shutdown_tick(int64_t now) {		// implement the shutdown tick routine
    for (int i = 0; i < g_W; i++) {		// iterate through the applicable entries
        Worker *w = &g_workers[i];
        if (w->req_fd >= 0 && (w->qn == 0 || w->req_broken)) { close(w->req_fd); w->req_fd = -1; }			// close the descriptor and report errors
    }
    if (now - g_last_cont >= 1000) {			// check whether this state applies
        g_last_cont = now;
        for (int i = 0; i < g_W; i++) {			// iterate through the applicable entries
            Worker *w = &g_workers[i];
            if (w->alive && !w->reaped) {			// check whether this state applies
                kill(w->pid, SIGCONT);
                if (now - g_shutdown_at > 30000) kill(w->pid, SIGKILL);		// check whether this state applies
            }
        }
    }
    if (!all_workers_gone()) return;		// check whether this state applies
    for (int i = 0; i < g_ncl; i++) {			// iterate through the applicable entries
        Client *c = g_clients[i];
        if (!c || c->gone || c->bye) continue;			// check whether this state applies
        if (c->st == ST_DOWNLOAD) continue;			// handle the failure or mismatch case
        if (c->held) { free(c->held); c->held = NULL; }		// release memory owned by this object
        free(c->stash);
        c->stash = NULL;
        c->st = ST_IDLE;
        c->cw = -1;
        c->bye = true;
        out_line(c, "BYE");
        logical_disconnect(c, true);
    }
}



enum { PK_SIG, PK_LISTEN, PK_WREP, PK_WREQ, PK_CLIENT };

static void main_loop(void) {			// implement the main loop routine
    struct pollfd *pf = NULL;		// initialize the value used below
    int *pk = NULL, *pi = NULL;
    int pcap = 0;
    for (;;) {		// iterate through the applicable entries
        int64_t now = now_ms();
        if (g_shutdown) {			// check whether this state applies
            shutdown_tick(now);
            bool open = false;
            for (int i = 0; i < g_ncl; i++) if (g_clients[i] && g_clients[i]->fd >= 0) { open = true; break; }		// iterate through the applicable entries
            if (!open && all_workers_gone()) break;			// check whether this state applies
        }

        int need = 2 + 2 * g_W + g_ncl;
        if (need > pcap) {			// check whether this state applies
            pcap = need * 2;
            pf = xrealloc(pf, sizeof *pf * (size_t)pcap);
            pk = xrealloc(pk, sizeof *pk * (size_t)pcap);
            pi = xrealloc(pi, sizeof *pi * (size_t)pcap);
        }
        int n = 0;
        int timeout = -1;
        pf[n] = (struct pollfd){ g_sigpipe[0], POLLIN, 0 }; pk[n] = PK_SIG; pi[n] = 0; n++;
        if (g_listen >= 0 && g_ready_printed && !g_shutdown) {		// check whether this state applies
            pf[n] = (struct pollfd){ g_listen, POLLIN, 0 }; pk[n] = PK_LISTEN; pi[n] = 0; n++;
        }
        for (int i = 0; i < g_W; i++) {			// iterate through the applicable entries
            Worker *w = &g_workers[i];
            if (w->rep_fd >= 0) { pf[n] = (struct pollfd){ w->rep_fd, POLLIN, 0 }; pk[n] = PK_WREP; pi[n] = i; n++; }			// check whether this state applies
            if (w->req_fd >= 0 && w->qn > 0 && !w->req_broken) {		// check whether this state applies
                pf[n] = (struct pollfd){ w->req_fd, POLLOUT, 0 }; pk[n] = PK_WREQ; pi[n] = i; n++;
            }
        }
        for (int i = 0; i < g_ncl; i++) {			// iterate through the applicable entries
            Client *c = g_clients[i];
            if (!c || c->fd < 0) continue;			// handle the failure or mismatch case
            if (c->gone || g_shutdown) {		// check whether this state applies
                int64_t left = DRAIN_MS - (now - c->last_progress);
                if (c->out_len > 0 || c->gone) {			// check whether this state applies
                    if (left < 0) left = 0;			// handle the failure or mismatch case
                    if (timeout < 0 || left < timeout) timeout = (int)left;		// handle the failure or mismatch case
                }
            }
            if (c->st == ST_DOWNLOAD && c->out_len < CHUNK) timeout = 0;		// handle the failure or mismatch case
            if (c->hup) {			// check whether this state applies
                if (want_read(c)) timeout = 0;		// read the next worker input bytes
                continue;
            }
            short ev = 0;
            if (c->gone) { if (!c->in_eof) ev |= POLLIN; }			// check whether this state applies
            else if (want_read(c)) ev |= POLLIN;
            if (c->out_len > 0 && !c->sock_dead) ev |= POLLOUT;			// check whether this state applies
            if (!ev) continue;		// check whether this state applies
            pf[n] = (struct pollfd){ c->fd, ev, 0 }; pk[n] = PK_CLIENT; pi[n] = i; n++;
        }
        if (g_shutdown && (timeout < 0 || timeout > 1000)) timeout = 1000;		// handle the failure or mismatch case

        int r = poll(pf, (nfds_t)n, timeout);
        if (r < 0 && errno != EINTR) { perror("poll"); }		// handle the failure or mismatch case
        if (r < 0) continue;			// handle the failure or mismatch case

        for (int k = 0; k < n; k++) {			// iterate through the applicable entries
            short re = pf[k].revents;
            if (!re) continue;		// check whether this state applies
            switch (pk[k]) {		// dispatch according to the operation value
            case PK_SIG: {
                unsigned char buf[64];
                ssize_t m;
                while ((m = read(g_sigpipe[0], buf, sizeof buf)) > 0) {		// read the next worker input bytes
                    for (ssize_t j = 0; j < m; j++) {		// iterate through the applicable entries
                        if (buf[j] == SIGCHLD) reap_children();		// handle the failure or mismatch case
                        else if (buf[j] == SIGINT || buf[j] == SIGTERM) start_shutdown();
                    }
                }
                break;
            }
            case PK_LISTEN:
                for (int j = 0; j < 128 && g_listen >= 0; j++) {			// iterate through the applicable entries
                    int fd = accept_client(g_listen);
                    if (fd < 0) break;		// handle the failure or mismatch case
                    new_client(fd);
                }
                break;
            case PK_WREP:
                worker_read(&g_workers[pi[k]]);
                break;
            case PK_WREQ:
                worker_flush(&g_workers[pi[k]]);
                break;
            case PK_CLIENT: {
                Client *c = g_clients[pi[k]];
                if (!c || c->fd < 0 || c->fd != pf[k].fd) break;			// handle the failure or mismatch case
                if (re & (POLLERR | POLLHUP)) c->hup = true;			// check whether this state applies
                if (c->gone) {		// check whether this state applies
                    if (re & (POLLIN | POLLERR | POLLHUP)) {			// check whether this state applies
                        char tmp[4096];
                        for (int j = 0; j < 16; j++) {			// iterate through the applicable entries
                            ssize_t m = recv(c->fd, tmp, sizeof tmp, MSG_DONTWAIT);
                            if (m > 0) continue;			// check whether this state applies
                            if (m == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) c->in_eof = true;		// handle the failure or mismatch case
                            break;
                        }
                    }
                    break;
                }
                if ((re & (POLLIN | POLLERR | POLLHUP)) && want_read(c)) {		// read the next worker input bytes
                    client_read(c);
                    client_progress(c);
                }
                break;
            }
            }
        }


        for (int i = 0; i < g_W; i++) worker_flush(&g_workers[i]);		// iterate through the applicable entries
        now = now_ms();
        for (int i = 0; i < g_ncl; i++) {			// iterate through the applicable entries
            Client *c = g_clients[i];
            if (!c) continue;		// check whether this state applies
            for (int guard = 0; c->hup && want_read(c) && guard < 64; guard++) {		// read the next worker input bytes
                ssize_t m = client_read(c);
                if (m < 0) c->in_eof = true;			// handle the failure or mismatch case
                client_progress(c);
            }
            if (c->st == ST_DOWNLOAD) {			// handle the failure or mismatch case
                for (int j = 0; j < 32 && c->st == ST_DOWNLOAD; j++) {			// iterate through the applicable entries
                    download_step(c);
                    size_t before = c->out_len;
                    client_flush(c);
                    if (c->out_len == before && c->out_len >= CHUNK) break;			// handle the failure or mismatch case
                }
            }
            client_flush(c);
            if (c->fd >= 0 && c->sock_dead && !c->gone && c->in_eof && c->st == ST_IDLE) client_progress(c);			// handle the failure or mismatch case
            if (c->fd >= 0 && (c->gone || g_shutdown) && c->out_len > 0 &&		// check whether this state applies
                now - c->last_progress > DRAIN_MS) {
                if (!c->gone) logical_disconnect(c, false);			// check whether this state applies
                else close_client_fd(c);
            }
            if (c->fd >= 0 && c->gone && (c->out_len == 0 || c->sock_dead)) close_client_fd(c);			// handle the failure or mismatch case
            if (c->gone && c->fd < 0 && c->disc_done && c->st == ST_IDLE) free_client(c);			// handle the failure or mismatch case
        }
        for (int i = 0; i < g_W; i++) worker_flush(&g_workers[i]);			// iterate through the applicable entries
    }
    free(pf);
    free(pk);
    free(pi);
}

int main(int argc, char **argv) {
    for (int i = 1; i + 1 < argc; i += 2) {		// iterate through the applicable entries
        const char *o = argv[i], *v = argv[i + 1];
        if (!strcmp(o, "-p")) g_port = atoi(v);			// check whether this state applies
        else if (!strcmp(o, "-w")) g_W = atoi(v);
        else if (!strcmp(o, "-t")) g_T = atoi(v);
        else if (!strcmp(o, "-q")) g_Q = atoi(v);
        else if (!strcmp(o, "-o")) g_O = (size_t)strtoull(v, NULL, 10);
        else if (!strcmp(o, "-d")) g_dir = v;
        else if (!strcmp(o, "-s")) g_delay = atoi(v);
    }
    if (g_W < 1) g_W = 1;		// check whether this state applies
    if (g_W > 16) g_W = 16;		// check whether this state applies
    if (g_T < 1) g_T = 1;		// check whether this state applies
    if (g_Q < 1) g_Q = 1;		// check whether this state applies
    for (int i = 0; i < RH; i++) g_roomhash[i] = -1;		// iterate through the applicable entries

    signal(SIGPIPE, SIG_IGN);
    if (pipe(g_sigpipe) < 0) { perror("pipe"); return 1; }		// handle the failure or mismatch case
    set_nonblock(g_sigpipe[0]);
    set_nonblock(g_sigpipe[1]);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);

    g_listen = listen_on(g_port);
    set_nonblock(g_listen);

    for (int i = 0; i < g_W; i++) {			// iterate through the applicable entries
        Worker *w = &g_workers[i];
        memset(w, 0, sizeof *w);
        w->id = i;
        w->req_fd = w->rep_fd = -1;
        spawn_worker(w);
    }
    main_loop();
    return 0;		// return the resulting value to the caller
}
