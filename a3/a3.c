
#ifndef _GNU_SOURCE
#define _GNU_SOURCE 1
#endif

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>

#include "myalloc.h"

#define HDR_SIZE        32u
#define MIN_BLOCK       128u
#define MIN_SPLIT       128u
#define GUARD_SIZE      8u
#define GUARD_BYTE      0xCAu
#define DEAD_BYTE       0xDEu
#define REGION_UNIT     65536u
#define FIRST_REGION    65536u
#define MAX_REQUEST     ((size_t)1 << 30)
#define MAX_DELAY       64

#define BLOCK_MAGIC     0xB10CC0DEu
#define ST_ALLOC        1u
#define ST_FREE         2u
#define ST_DELAYED      3u

#define BUDDY_SIZE      1048576u
#define BUDDY_HDR       16u
#define BUDDY_MIN_ORD   5u
#define BUDDY_MAX_ORD   20u
#define BUDDY_MAGIC     0xBDDB10C5u
#define NIL32           0xFFFFFFFFu

typedef struct block {
    uint32_t magic;
    uint32_t size;
    uint32_t prev_size;
    uint32_t req;
    uint32_t region;
    uint32_t off_state;
    struct block *qnext;
} block_t;

_Static_assert(sizeof(block_t) == 32, "block header must be 32 bytes");

typedef struct region {
    struct region *left, *right;
    struct region *next;
    uint32_t size;
    uint32_t number;
} region_t;

_Static_assert(sizeof(region_t) == 32, "region header must be 32 bytes");

typedef struct fnode {
    block_t *l[2], *r[2], *p[2];
    uint32_t maxsz;
    uint32_t pad;
} fnode_t;

#define T_POS  0
#define T_SIZE 1

typedef struct bblock {
    uint32_t magic;
    uint32_t req;
    uint8_t  order;
    uint8_t  state;
    uint16_t pad;
    uint32_t pad2;
} bblock_t;

typedef struct bnode {
    uint32_t l, r, p, pad;
} bnode_t;

_Static_assert(sizeof(bblock_t) == 16, "buddy header must be 16 bytes");
_Static_assert(sizeof(bnode_t) == 16, "buddy node must fit the smallest payload");

static region_t *reg_root, *reg_first, *reg_last;
static uint32_t  reg_count;

static block_t  *tree_root[2];
static uint64_t  nf_pos;

static int       cur_policy;
static int       delay_k;
static block_t  *dq_head, *dq_tail;
static int       dq_count;

static unsigned char *bd_base;
static uint32_t       bd_root[BUDDY_MAX_ORD + 1];

static inline uint32_t mix32(uint64_t x)
{
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return (uint32_t)x;
}

static inline uint32_t b_off(const block_t *b)   { return b->off_state & ~15u; }
static inline uint32_t b_state(const block_t *b) { return b->off_state & 15u; }
static inline void     b_set_state(block_t *b, uint32_t s)
{
    b->off_state = (b->off_state & ~15u) | s;
}
static inline uint64_t b_pos(const block_t *b)
{
    return ((uint64_t)b->region << 32) | b_off(b);
}
static inline uint64_t b_end(const block_t *b)   { return b_pos(b) + b->size; }
static inline uint32_t b_prio(const block_t *b)  { return mix32(b_pos(b)); }
static inline unsigned char *b_data(block_t *b)  { return (unsigned char *)b + HDR_SIZE; }

static uint32_t block_size(size_t n)
{
    uint64_t s = ((uint64_t)n + HDR_SIZE + GUARD_SIZE + 15u) & ~(uint64_t)15u;
    return s < MIN_BLOCK ? MIN_BLOCK : (uint32_t)s;
}

static inline region_t *region_of(const block_t *b)
{
    return (region_t *)((char *)b - b_off(b));
}

static inline block_t *next_blk(const block_t *b)
{
    uint32_t end = b_off(b) + b->size;
    return end < region_of(b)->size ? (block_t *)((char *)b + b->size) : NULL;
}

static inline block_t *prev_blk(const block_t *b)
{
    return b->prev_size ? (block_t *)((char *)b - b->prev_size) : NULL;
}

static void init_header(block_t *b, uint32_t size, uint32_t prev_size,
                        uint32_t region, uint32_t off, uint32_t state)
{
    b->magic = BLOCK_MAGIC;
    b->size = size;
    b->prev_size = prev_size;
    b->req = 0;
    b->region = region;
    b->off_state = off | state;
    b->qnext = NULL;
}

#define FN(b) ((fnode_t *)((char *)(b) + (b)->size - sizeof(fnode_t)))

static inline int t_less(int t, const block_t *a, const block_t *b)
{
    if (t == T_SIZE && a->size != b->size)
        return a->size < b->size;
    return b_pos(a) < b_pos(b);
}

static inline void t_upd(int t, block_t *x)
{
    if (t == T_POS) {
        fnode_t *n = FN(x);
        uint32_t m = x->size;
        if (n->l[0] && FN(n->l[0])->maxsz > m) m = FN(n->l[0])->maxsz;
        if (n->r[0] && FN(n->r[0])->maxsz > m) m = FN(n->r[0])->maxsz;
        n->maxsz = m;
    }
}

static void t_rot_up(int t, block_t *x)
{
    block_t *q = FN(x)->p[t];
    block_t *g = FN(q)->p[t];
    block_t *m;

    if (FN(q)->l[t] == x) {
        m = FN(x)->r[t];
        FN(q)->l[t] = m;
        if (m) FN(m)->p[t] = q;
        FN(x)->r[t] = q;
    } else {
        m = FN(x)->l[t];
        FN(q)->r[t] = m;
        if (m) FN(m)->p[t] = q;
        FN(x)->l[t] = q;
    }
    FN(q)->p[t] = x;
    FN(x)->p[t] = g;
    if (g) {
        if (FN(g)->l[t] == q) FN(g)->l[t] = x;
        else                  FN(g)->r[t] = x;
    } else {
        tree_root[t] = x;
    }
    t_upd(t, q);
    t_upd(t, x);
}

static void t_insert(int t, block_t *b)
{
    fnode_t *n = FN(b);
    block_t *cur = tree_root[t];

    n->l[t] = n->r[t] = n->p[t] = NULL;
    if (t == T_POS) n->maxsz = b->size;
    if (!cur) {
        tree_root[t] = b;
        return;
    }
    for (;;) {
        if (t_less(t, b, cur)) {
            if (FN(cur)->l[t]) cur = FN(cur)->l[t];
            else { FN(cur)->l[t] = b; break; }
        } else {
            if (FN(cur)->r[t]) cur = FN(cur)->r[t];
            else { FN(cur)->r[t] = b; break; }
        }
    }
    n->p[t] = cur;
    {
        uint32_t pr = b_prio(b);
        while (n->p[t] && pr > b_prio(n->p[t]))
            t_rot_up(t, b);
    }
    if (t == T_POS)
        for (block_t *x = b; x; x = FN(x)->p[t]) t_upd(t, x);
}

static void t_remove(int t, block_t *b)
{
    block_t *q;

    for (;;) {
        block_t *l = FN(b)->l[t], *r = FN(b)->r[t], *c;
        if (!l && !r) break;
        if (!l)       c = r;
        else if (!r)  c = l;
        else          c = (b_prio(l) > b_prio(r)) ? l : r;
        t_rot_up(t, c);
    }
    q = FN(b)->p[t];
    if (q) {
        if (FN(q)->l[t] == b) FN(q)->l[t] = NULL;
        else                  FN(q)->r[t] = NULL;
    } else {
        tree_root[t] = NULL;
    }
    if (t == T_POS)
        for (; q; q = FN(q)->p[t]) t_upd(t, q);
}

static inline void free_set_add(block_t *b)
{
    t_insert(T_POS, b);
    t_insert(T_SIZE, b);
}

static inline void free_set_del(block_t *b)
{
    t_remove(T_POS, b);
    t_remove(T_SIZE, b);
}

static block_t *find_pos(block_t *n, uint32_t need, uint64_t P)
{
    block_t *r;
    if (!n || FN(n)->maxsz < need) return NULL;
    if (b_end(n) <= P) return find_pos(FN(n)->r[0], need, P);
    r = find_pos(FN(n)->l[0], need, P);
    if (r) return r;
    if (n->size >= need) return n;
    return find_pos(FN(n)->r[0], need, P);
}

static block_t *find_best(uint32_t need)
{
    block_t *n = tree_root[T_SIZE], *res = NULL;
    while (n) {
        if (n->size >= need) { res = n; n = FN(n)->l[T_SIZE]; }
        else                 { n = FN(n)->r[T_SIZE]; }
    }
    return res;
}

static block_t *find_worst(uint32_t need)
{
    block_t *n = tree_root[T_SIZE];
    if (!n) return NULL;
    while (FN(n)->r[T_SIZE]) n = FN(n)->r[T_SIZE];
    if (n->size < need) return NULL;
    return find_best(n->size);
}

static block_t *choose_block(uint32_t need)
{
    block_t *b;
    switch (cur_policy) {
    case BEST_FIT:
        return find_best(need);
    case WORST_FIT:
        return find_worst(need);
    case NEXT_FIT:
        b = find_pos(tree_root[T_POS], need, nf_pos);
        if (!b) b = find_pos(tree_root[T_POS], need, 0);
        return b;
    default:
        return find_pos(tree_root[T_POS], need, 0);
    }
}

static inline uint32_t r_prio(const region_t *r) { return mix32((uint64_t)r->number + 0x9e3779b97f4a7c15ULL); }

static region_t *rt_insert(region_t *root, region_t *r)
{
    if (!root) return r;
    if ((uintptr_t)r < (uintptr_t)root) {
        root->left = rt_insert(root->left, r);
        if (r_prio(root->left) > r_prio(root)) {
            region_t *l = root->left;
            root->left = l->right;
            l->right = root;
            return l;
        }
    } else {
        root->right = rt_insert(root->right, r);
        if (r_prio(root->right) > r_prio(root)) {
            region_t *rr = root->right;
            root->right = rr->left;
            rr->left = root;
            return rr;
        }
    }
    return root;
}

static region_t *region_find(const void *p)
{
    uintptr_t a = (uintptr_t)p;
    region_t *r = reg_root;
    while (r) {
        uintptr_t base = (uintptr_t)r;
        if (a < base)                    r = r->left;
        else if (a >= base + r->size)    r = r->right;
        else                             return r;
    }
    return NULL;
}

static region_t *region_new(uint64_t size)
{
    void *m = mmap(NULL, (size_t)size, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    region_t *r;
    block_t *b;

    if (m == MAP_FAILED) return NULL;
    r = (region_t *)m;
    r->left = r->right = r->next = NULL;
    r->size = (uint32_t)size;
    r->number = reg_count++;
    reg_root = rt_insert(reg_root, r);
    if (reg_last) reg_last->next = r; else reg_first = r;
    reg_last = r;

    b = (block_t *)((char *)m + HDR_SIZE);
    init_header(b, (uint32_t)size - HDR_SIZE, 0, r->number, HDR_SIZE, ST_FREE);
    free_set_add(b);
    return r;
}

static void settle(block_t *b, uint32_t total, uint32_t B)
{
    block_t *rem, *nn;
    if (total - B >= MIN_SPLIT) {
        b->size = B;
        rem = (block_t *)((char *)b + B);
        init_header(rem, total - B, B, b->region, b_off(b) + B, ST_FREE);
        nn = next_blk(rem);
        if (nn) nn->prev_size = rem->size;
        free_set_add(rem);
    } else {
        b->size = total;
        nn = next_blk(b);
        if (nn) nn->prev_size = total;
    }
}

static inline void guard_set(block_t *b)
{
    memset(b_data(b) + b->req, GUARD_BYTE, GUARD_SIZE);
}

static inline int guard_intact(block_t *b)
{
    const unsigned char *g = b_data(b) + b->req;
    for (unsigned i = 0; i < GUARD_SIZE; i++)
        if (g[i] != GUARD_BYTE) return 0;
    return 1;
}

static block_t *alloc_block(size_t n)
{
    uint32_t B = block_size(n);
    block_t *b;

    if (reg_count == 0 && !region_new(FIRST_REGION))
        return NULL;
    b = choose_block(B);
    if (!b) {
        uint64_t rs = ((uint64_t)B + HDR_SIZE + REGION_UNIT - 1) / REGION_UNIT * REGION_UNIT;
        region_t *r = region_new(rs);
        if (!r) return NULL;
        b = (block_t *)((char *)r + HDR_SIZE);
    }
    free_set_del(b);
    settle(b, b->size, B);
    b_set_state(b, ST_ALLOC);
    b->req = (uint32_t)n;
    b->qnext = NULL;
    guard_set(b);
    nf_pos = b_end(b);
    return b;
}

static void coalesce_insert(block_t *b)
{
    block_t *start = b, *nx = next_blk(b), *pv = prev_blk(b), *after;
    uint32_t total = b->size;

    if (nx && b_state(nx) == ST_FREE) {
        free_set_del(nx);
        total += nx->size;
        nx->magic = 0;
    }
    if (pv && b_state(pv) == ST_FREE) {
        free_set_del(pv);
        total += pv->size;
        b->magic = 0;
        start = pv;
    }
    start->size = total;
    start->req = 0;
    start->qnext = NULL;
    b_set_state(start, ST_FREE);
    after = next_blk(start);
    if (after) after->prev_size = total;
    free_set_add(start);
}

static void delay_pop(void)
{
    block_t *b = dq_head;
    const unsigned char *d = b_data(b);

    dq_head = b->qnext;
    if (!dq_head) dq_tail = NULL;
    dq_count--;
    for (uint32_t i = 0; i < b->req; i++) {
        if (d[i] != DEAD_BYTE) {
            printf("error: write after free (block %u:%u)\n", b->region, b_off(b));
            break;
        }
    }
    coalesce_insert(b);
}

static void release_valid(block_t *b)
{
    if (delay_k > 0) {
        memset(b_data(b), DEAD_BYTE, b->req);
        b_set_state(b, ST_DELAYED);
        b->qnext = NULL;
        if (dq_tail) dq_tail->qnext = b; else dq_head = b;
        dq_tail = b;
        dq_count++;
        while (dq_count > delay_k) delay_pop();
    } else {
        coalesce_insert(b);
    }
}

#define V_INVALID 0
#define V_ALLOC   1
#define V_DOUBLE  2

static int validate(void *ptr, block_t **out)
{
    region_t *rg = region_find(ptr);
    uint64_t off;
    uint32_t boff, st, sz;
    block_t *b;

    if (!rg) return V_INVALID;
    off = (uint64_t)((uintptr_t)ptr - (uintptr_t)rg);
    if (off < 2 * HDR_SIZE || (off & 15u)) return V_INVALID;
    boff = (uint32_t)(off - HDR_SIZE);
    b = (block_t *)((char *)ptr - HDR_SIZE);
    if (b->magic != BLOCK_MAGIC || b_off(b) != boff || b->region != rg->number)
        return V_INVALID;
    st = b_state(b);
    if (st != ST_ALLOC && st != ST_FREE && st != ST_DELAYED) return V_INVALID;
    sz = b->size;
    if (sz < MIN_BLOCK || (sz & 15u) || (uint64_t)boff + sz > rg->size)
        return V_INVALID;
    if (boff == HDR_SIZE) {
        if (b->prev_size != 0) return V_INVALID;
    } else {
        const block_t *pv;
        if (b->prev_size < MIN_BLOCK || b->prev_size > boff - HDR_SIZE) return V_INVALID;
        pv = (const block_t *)((char *)b - b->prev_size);
        if (pv->magic != BLOCK_MAGIC || pv->size != b->prev_size) return V_INVALID;
    }
    if (boff + sz < rg->size) {
        const block_t *nx = (const block_t *)((char *)b + sz);
        if (nx->magic != BLOCK_MAGIC || nx->prev_size != sz) return V_INVALID;
    }
    *out = b;
    return st == ST_ALLOC ? V_ALLOC : V_DOUBLE;
}

static void report_bad_pointer(int v, const block_t *b)
{
    if (v == V_DOUBLE)
        printf("error: double free (block %u:%u)\n", b->region, b_off(b));
    else
        printf("error: invalid pointer\n");
}

#define BH(o) ((bblock_t *)(bd_base + (o)))
#define BN(o) ((bnode_t *)(bd_base + (o) + BUDDY_HDR))

static inline uint32_t bd_prio(uint32_t o) { return mix32((uint64_t)o * 0x9e3779b97f4a7c15ULL + 7u); }

static void bt_rot_up(unsigned k, uint32_t x)
{
    uint32_t q = BN(x)->p, g = BN(q)->p, m;

    if (BN(q)->l == x) {
        m = BN(x)->r;
        BN(q)->l = m;
        if (m != NIL32) BN(m)->p = q;
        BN(x)->r = q;
    } else {
        m = BN(x)->l;
        BN(q)->r = m;
        if (m != NIL32) BN(m)->p = q;
        BN(x)->l = q;
    }
    BN(q)->p = x;
    BN(x)->p = g;
    if (g != NIL32) {
        if (BN(g)->l == q) BN(g)->l = x;
        else               BN(g)->r = x;
    } else {
        bd_root[k] = x;
    }
}

static void bt_insert(unsigned k, uint32_t o)
{
    bnode_t *n = BN(o);
    uint32_t cur = bd_root[k];

    n->l = n->r = n->p = NIL32;
    if (cur == NIL32) { bd_root[k] = o; return; }
    for (;;) {
        if (o < cur) {
            if (BN(cur)->l != NIL32) cur = BN(cur)->l;
            else { BN(cur)->l = o; break; }
        } else {
            if (BN(cur)->r != NIL32) cur = BN(cur)->r;
            else { BN(cur)->r = o; break; }
        }
    }
    n->p = cur;
    while (n->p != NIL32 && bd_prio(o) > bd_prio(n->p))
        bt_rot_up(k, o);
}

static void bt_remove(unsigned k, uint32_t o)
{
    uint32_t q;
    for (;;) {
        uint32_t l = BN(o)->l, r = BN(o)->r, c;
        if (l == NIL32 && r == NIL32) break;
        if (l == NIL32)      c = r;
        else if (r == NIL32) c = l;
        else                 c = (bd_prio(l) > bd_prio(r)) ? l : r;
        bt_rot_up(k, c);
    }
    q = BN(o)->p;
    if (q != NIL32) {
        if (BN(q)->l == o) BN(q)->l = NIL32;
        else               BN(q)->r = NIL32;
    } else {
        bd_root[k] = NIL32;
    }
}

static uint32_t bt_min(unsigned k)
{
    uint32_t c = bd_root[k];
    if (c == NIL32) return NIL32;
    while (BN(c)->l != NIL32) c = BN(c)->l;
    return c;
}

static void bd_set_header(uint32_t o, unsigned order, unsigned state, uint32_t req)
{
    bblock_t *h = BH(o);
    h->magic = BUDDY_MAGIC;
    h->req = req;
    h->order = (uint8_t)order;
    h->state = (uint8_t)state;
    h->pad = 0;
    h->pad2 = 0;
}

static int buddy_init(void)
{
    void *m = mmap(NULL, BUDDY_SIZE, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (m == MAP_FAILED) return 0;
    bd_base = (unsigned char *)m;
    for (unsigned k = 0; k <= BUDDY_MAX_ORD; k++) bd_root[k] = NIL32;
    bd_set_header(0, BUDDY_MAX_ORD, ST_FREE, 0);
    bt_insert(BUDDY_MAX_ORD, 0);
    return 1;
}

static inline int in_buddy(const void *p)
{
    return bd_base && (const unsigned char *)p >= bd_base &&
           (const unsigned char *)p < bd_base + BUDDY_SIZE;
}

static void *buddy_alloc(size_t n)
{
    unsigned want = BUDDY_MIN_ORD, j;
    uint32_t o;

    if (n + BUDDY_HDR > BUDDY_SIZE) return NULL;
    if (!bd_base && !buddy_init()) return NULL;
    while (((size_t)1 << want) < n + BUDDY_HDR) want++;
    for (j = want; j <= BUDDY_MAX_ORD && bd_root[j] == NIL32; j++) { }
    if (j > BUDDY_MAX_ORD) return NULL;

    o = bt_min(j);
    bt_remove(j, o);
    while (j > want) {
        j--;
        bd_set_header(o + (1u << j), j, ST_FREE, 0);
        bt_insert(j, o + (1u << j));
    }
    bd_set_header(o, want, ST_ALLOC, (uint32_t)n);
    return bd_base + o + BUDDY_HDR;
}

static int bd_validate(const void *ptr, uint32_t *o_out)
{
    uintptr_t off = (uintptr_t)((const unsigned char *)ptr - bd_base);
    uint32_t o;
    const bblock_t *h;

    if (off < BUDDY_HDR || off >= BUDDY_SIZE) return 0;
    o = (uint32_t)(off - BUDDY_HDR);
    if (o & ((1u << BUDDY_MIN_ORD) - 1u)) return 0;
    h = BH(o);
    if (h->magic != BUDDY_MAGIC || h->order < BUDDY_MIN_ORD || h->order > BUDDY_MAX_ORD ||
        (o & ((1u << h->order) - 1u)))
        return 0;
    *o_out = o;
    return h->state == ST_ALLOC ? 1 : (h->state == ST_FREE ? 2 : 0);
}

static void buddy_release(uint32_t o)
{
    unsigned k = BH(o)->order;

    while (k < BUDDY_MAX_ORD) {
        uint32_t ob = o ^ (1u << k);
        const bblock_t *bh = BH(ob);
        uint32_t lo, hi;
        if (bh->magic != BUDDY_MAGIC || bh->state != ST_FREE || bh->order != k) break;
        bt_remove(k, ob);
        lo = o < ob ? o : ob;
        hi = o < ob ? ob : o;
        BH(hi)->magic = 0;
        o = lo;
        k++;
    }
    bd_set_header(o, k, ST_FREE, 0);
    bt_insert(k, o);
}

static void buddy_free(void *ptr)
{
    uint32_t o = 0;
    int v = bd_validate(ptr, &o);
    if (v == 0)      { printf("error: invalid pointer\n"); return; }
    if (v == 2)      { printf("error: double free (block 0:%u)\n", o); return; }
    buddy_release(o);
}

static void *buddy_realloc(void *ptr, size_t n)
{
    uint32_t o = 0;
    int v = bd_validate(ptr, &o);
    void *np;
    uint32_t cap, req;

    if (v == 0) { printf("error: invalid pointer\n"); return NULL; }
    if (v == 2) { printf("error: double free (block 0:%u)\n", o); return NULL; }
    if (n == 0) { buddy_release(o); return NULL; }
    if (n > MAX_REQUEST) return NULL;
    cap = 1u << BH(o)->order;
    req = BH(o)->req;
    if (n + BUDDY_HDR <= cap) { BH(o)->req = (uint32_t)n; return ptr; }
    np = buddy_alloc(n);
    if (!np) return NULL;
    memcpy(np, ptr, req < n ? req : n);
    buddy_release(o);
    return np;
}

static void buddy_dump(void)
{
    uint32_t o = 0;
    if (!bd_base) return;
    printf("buddy %u\n", BUDDY_SIZE);
    while (o < BUDDY_SIZE) {
        const bblock_t *h = BH(o);
        uint32_t sz = 1u << h->order;
        if (h->state == ST_ALLOC) printf("  %u A %u %u\n", o, sz, h->req);
        else                      printf("  %u F %u\n", o, sz);
        o += sz;
    }
}

static void buddy_leaks(void)
{
    unsigned long blocks = 0, bytes = 0;
    uint32_t o = 0;
    while (bd_base && o < BUDDY_SIZE) {
        const bblock_t *h = BH(o);
        if (h->state == ST_ALLOC) {
            printf("leak: block 0:%u (%u bytes)\n", o, h->req);
            blocks++;
            bytes += h->req;
        }
        o += 1u << h->order;
    }
    printf("leak summary: %lu blocks, %lu bytes\n", blocks, bytes);
}

void *my_malloc(size_t n)
{
    block_t *b;
    if (n == 0 || n > MAX_REQUEST) return NULL;
    if (cur_policy == BUDDY) return buddy_alloc(n);
    b = alloc_block(n);
    return b ? (void *)b_data(b) : NULL;
}

void my_free(void *ptr)
{
    block_t *b = NULL;
    int v;

    if (!ptr) return;
    if (in_buddy(ptr)) { buddy_free(ptr); return; }
    v = validate(ptr, &b);
    if (v != V_ALLOC) { report_bad_pointer(v, b); return; }
    if (!guard_intact(b))
        printf("error: overflow detected (block %u:%u)\n", b->region, b_off(b));
    release_valid(b);
}

void *my_calloc(size_t nmemb, size_t size)
{
    size_t total;
    void *p;

    if (__builtin_mul_overflow(nmemb, size, &total)) return NULL;
    if (total == 0 || total > MAX_REQUEST) return NULL;
    p = my_malloc(total);
    if (p) memset(p, 0, total);
    return p;
}

void *my_realloc(void *ptr, size_t n)
{
    block_t *b = NULL, *nx, *nb;
    uint32_t S, B;
    int v;

    if (!ptr) return my_malloc(n);
    if (in_buddy(ptr)) return buddy_realloc(ptr, n);

    v = validate(ptr, &b);
    if (v != V_ALLOC) { report_bad_pointer(v, b); return NULL; }
    if (!guard_intact(b))
        printf("error: overflow detected (block %u:%u)\n", b->region, b_off(b));
    if (n == 0) { release_valid(b); return NULL; }
    if (n > MAX_REQUEST) return NULL;

    S = b->size;
    B = block_size(n);

    if (B <= S) {
        if (S - B >= MIN_SPLIT) {
            block_t *rem = (block_t *)((char *)b + B), *nn;
            b->size = B;
            init_header(rem, S - B, B, b->region, b_off(b) + B, ST_ALLOC);
            nn = next_blk(rem);
            if (nn) nn->prev_size = rem->size;
            coalesce_insert(rem);
        }
        b->req = (uint32_t)n;
        guard_set(b);
        return ptr;
    }

    nx = next_blk(b);
    if (nx && b_state(nx) == ST_FREE && (uint64_t)S + nx->size >= B) {
        uint32_t total = S + nx->size;
        free_set_del(nx);
        nx->magic = 0;
        settle(b, total, B);
        b->req = (uint32_t)n;
        guard_set(b);
        return ptr;
    }

    nb = alloc_block(n);
    if (!nb) return NULL;
    memcpy(b_data(nb), ptr, b->req < n ? b->req : (uint32_t)n);
    release_valid(b);
    return b_data(nb);
}

void my_set_policy(int policy)
{
    if (policy >= FIRST_FIT && policy <= BUDDY)
        cur_policy = policy;
}

void my_set_delay(int k)
{
    if (k < 0) k = 0;
    if (k > MAX_DELAY) k = MAX_DELAY;
    delay_k = k;
    while (dq_count > delay_k) delay_pop();
}

void my_heap_dump(void)
{
    if (cur_policy == BUDDY) { buddy_dump(); return; }
    for (region_t *r = reg_first; r; r = r->next) {
        uint32_t off = HDR_SIZE;
        printf("region %u %u\n", r->number, r->size);
        while (off < r->size) {
            const block_t *b = (const block_t *)((char *)r + off);
            switch (b_state(b)) {
            case ST_ALLOC:   printf("  %u A %u %u\n", off, b->size, b->req); break;
            case ST_DELAYED: printf("  %u D %u %u\n", off, b->size, b->req); break;
            default:         printf("  %u F %u\n", off, b->size);            break;
            }
            off += b->size;
        }
    }
}

void my_leak_report(void)
{
    unsigned long blocks = 0, bytes = 0;

    if (cur_policy == BUDDY) { buddy_leaks(); return; }
    for (region_t *r = reg_first; r; r = r->next) {
        uint32_t off = HDR_SIZE;
        while (off < r->size) {
            const block_t *b = (const block_t *)((char *)r + off);
            if (b_state(b) == ST_ALLOC) {
                printf("leak: block %u:%u (%u bytes)\n", r->number, off, b->req);
                blocks++;
                bytes += b->req;
            }
            off += b->size;
        }
    }
    printf("leak summary: %lu blocks, %lu bytes\n", blocks, bytes);
}
