// Buffers, calls into Blood, and what Blood has no words for: a process-wide pointer, a
// thread-local, and the shared header of an object that host threads hold by address. Nothing here
// touches what Blood owns.
#include "boundary.h"
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#if !defined(__APPLE__) && !defined(__ANDROID__)
#include <sys/mman.h>
#include <sys/random.h>
#include <unistd.h>
#endif

struct object {
    _Atomic uint64_t refs;
    pthread_mutex_t lock;
    uint64_t value;       // the std.hot box with the Blood value, or 0 for a document without a call yet
    uint32_t client;      // the client id of such a document
    int poisoned;         // guarded by `lock`
    struct object *below; // the same
    int is_engine;
};

// An app can have thousands of documents, which need none of this.
struct engine {
    struct object object;
    // As the last call left them: 0 and 1 once it is poisoned.
    _Atomic uint64_t head_seq, schema_version;
    // Guarded by `lock`: how many local writes it has, the number of the last one, and
    // the `MARK_` bits of what else there is to tell.
    uint64_t pending, last_write;
    int marks;
    // The answer of `partitionSeqs`, or none if it is long.
    uint32_t partitions_len;
    char partitions[256];
};

static _Atomic(uint64_t) handlers; // the host's callback table
static _Atomic(uint32_t) running;  // command handlers on any thread
static _Thread_local struct {
    struct object *held; // the locks this thread holds, last first
    int32_t in_handler;
} mine;

// Few apps have command handlers, and a thread's own state takes longer to find than `running`.
static int in_handler(void) { return atomic_load_explicit(&running, memory_order_relaxed) && mine.in_handler; }

uint64_t sbffi_handlers(void) { return atomic_load_explicit(&handlers, memory_order_acquire); }
void sbffi_handler_scope(int32_t inside) {
    mine.in_handler = inside;
    atomic_fetch_add_explicit(&running, inside ? 1 : -1, memory_order_relaxed);
}

// A random number for a client id of Yjs, and 0 if the system has none. Two documents may not get
// the same, also not after a `fork`.
#if defined(__APPLE__) || defined(__ANDROID__)
uint32_t sbffi_random(void) {
    uint32_t n = arc4random();
    return n ? n : 1;
}
#else
static pthread_once_t once = PTHREAD_ONCE_INIT;
static _Atomic(uint64_t) *process; // a random number for this process: the kernel clears it in a child

static int ask(void *to, size_t bytes) {
    ssize_t n;
    while ((n = getrandom(to, bytes, 0)) < 0 && errno == EINTR) {}
    return n == (ssize_t)bytes;
}

static void watch_forks(void) {
    size_t page = (size_t)sysconf(_SC_PAGESIZE);
    void *p = mmap(NULL, page, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED) return;
    if (madvise(p, page, MADV_WIPEONFORK)) munmap(p, page);
    else process = p;
}

// Each thread asks for some numbers at once, for a system call costs more than the rest of a new
// document. A child does not use those that it has from its parent.
uint32_t sbffi_random(void) {
    static _Thread_local struct {
        uint64_t process;
        uint32_t left, numbers[31];
    } pool;
    uint32_t n;
    pthread_once(&once, watch_forks);
    if (!process) return ask(&n, sizeof n) ? n ? n : 1 : 0;
    uint64_t now = atomic_load_explicit(process, memory_order_relaxed);
    if (!now) {
        uint64_t own;
        if (!ask(&own, sizeof own)) return 0;
        own |= 1;
        if (atomic_compare_exchange_strong(process, &now, own)) now = own;
    }
    if (!pool.left || pool.process != now) {
        pool.left = 0;
        if (!ask(pool.numbers, sizeof pool.numbers)) return 0;
        pool.left = sizeof pool.numbers / sizeof *pool.numbers;
        pool.process = now;
    }
    n = pool.numbers[--pool.left];
    return n ? n : 1;
}
#endif

void sbffi_copy_out(uint8_t *to, uint64_t n, const uint8_t *from) { memcpy(to, from, n); }

static struct object *object_new(uint64_t value, uint32_t client, int is_engine) {
    struct object *o = calloc(1, is_engine ? sizeof(struct engine) : sizeof *o);
    if (!o) return NULL;
    atomic_init(&o->refs, 1);
    pthread_mutex_init(&o->lock, NULL);
    o->value = value;
    o->client = client;
    o->is_engine = is_engine;
    if (is_engine) atomic_init(&((struct engine *)o)->schema_version, 1);
    return o;
}
uint64_t sbffi_object_new(uint64_t value, int32_t is_engine) { return (uint64_t)(uintptr_t)object_new(value, 0, is_engine); }
uint64_t sbffi_object_keep(uint64_t p) { return (uint64_t)(uintptr_t)sbffi_clone((void *)(uintptr_t)p); }
void sbffi_engine_free(uint64_t p) { sbffi_free((void *)(uintptr_t)p, OP_DROP_ENGINE); }
void sbffi_object_end(uint64_t p) {
    struct object *o = (struct object *)(uintptr_t)p;
    pthread_mutex_destroy(&o->lock);
    free(o);
}

// 0 with the lock held, 1 if a call broke off while it held it, 2 in a command handler of this
// thread if `outside` is set: the engine that called it is locked.
int32_t sbffi_object_lock(uint64_t p, int32_t outside) {
    struct object *o = (struct object *)(uintptr_t)p;
    if (outside && in_handler()) return 2;
    pthread_mutex_lock(&o->lock);
    if (o->poisoned) {
        pthread_mutex_unlock(&o->lock);
        return 1;
    }
    o->below = mine.held;
    mine.held = o;
    return 0;
}

// The value of a locked object.
uint64_t sbffi_object_value(uint64_t p) { return ((struct object *)(uintptr_t)p)->value; }
uint32_t sbffi_object_client(uint64_t p) { return ((struct object *)(uintptr_t)p)->client; }
void sbffi_object_made(uint64_t p, uint64_t value) { ((struct object *)(uintptr_t)p)->value = value; }

// What an engine's calls tell of it, for `sbffi_number` and `sbffi_call_short`. The object is locked, or new.
void sbffi_object_note(uint64_t p, uint64_t head_seq, uint64_t schema_version, uint64_t pending, uint64_t last_write, int32_t marks) {
    struct engine *o = (struct engine *)(uintptr_t)p;
    atomic_store_explicit(&o->head_seq, head_seq, memory_order_release);
    atomic_store_explicit(&o->schema_version, schema_version, memory_order_release);
    o->pending = pending;
    o->last_write = last_write;
    o->marks = marks;
}

void sbffi_object_partitions(uint64_t p, const uint8_t *json, size_t n) {
    struct engine *o = (struct engine *)(uintptr_t)p;
    o->partitions_len = n <= sizeof o->partitions ? (uint32_t)n : 0;
    if (o->partitions_len) memcpy(o->partitions, json, n);
}

// A call broke off while it had the lock.
static void poison(struct object *o) {
    o->poisoned = 1;
    if (o->is_engine) sbffi_object_note((uint64_t)(uintptr_t)o, 0, 1, 0, 0, 0);
}

void sbffi_object_unlock(uint64_t p, int32_t broken) {
    struct object *o = (struct object *)(uintptr_t)p;
    mine.held = o->below;
    if (broken) poison(o);
    pthread_mutex_unlock(&o->lock);
}

// A trap is a `longjmp` out of `sbffi_run`, which leaves `out` as it was. The buffers go as
// address and length, the numbers and `out` too.
void sbffi_run(uint32_t op, uint64_t object, const uint64_t *n, size_t nn, const uint8_t *a, size_t an, const uint8_t *b, size_t bn,
               const uint8_t *c, size_t cn, const uint8_t *d, size_t dn, const uint8_t *e, size_t en, uint64_t *out, size_t outn);
// The same for the box of a locked engine.
void sbffi_get(uint64_t value, const uint8_t *model, size_t mn, const uint8_t *id, size_t in, uint64_t *out, size_t outn);
// The same for the box of a locked document.
void sbffi_state_vector(uint64_t value, uint64_t *out, size_t outn);
void sbffi_encode_diff(uint64_t value, const uint8_t *vector, size_t n, uint64_t *out, size_t outn);
// Blood's runtime defines this in a library, in place of ours, but leaves it out of its tests.
__attribute__((weak)) const char *blood_last_trap_msg(void) { return ""; }

#define UNSET 255
#define BYTES(b) (b).len ? (b).data : NULL, (b).len

static const RustBuffer NONE;

// Kotlin refuses a null pointer even for no bytes.
static RustBuffer room(uint64_t n, int zeroed) {
    if (!n) n = 1;
    RustBuffer b = {n, 0, zeroed ? calloc(n, 1) : malloc(n)};
    return b;
}

static RustBuffer copied(const void *from, uint64_t n) {
    RustBuffer b = room(n, 0);
    if (!b.data) return NONE;
    if (n) memcpy(b.data, from, n);
    b.len = n;
    return b;
}

void *sbffi_clone(void *object) {
    atomic_fetch_add_explicit(&((struct object *)object)->refs, 1, memory_order_relaxed);
    return object;
}

// Let go of a reference; the last one drops the value.
void sbffi_free(void *object, uint32_t drop_op) {
    struct object *o = object;
    if (atomic_fetch_sub_explicit(&o->refs, 1, memory_order_acq_rel) != 1) return;
    uint64_t value = o->value, out[5];
    pthread_mutex_destroy(&o->lock);
    free(o);
    if (value) sbffi_run(drop_op, value, NULL, 0, NULL, 0, NULL, 0, NULL, 0, NULL, 0, NULL, 0, out, 5);
}

// The engine's head sequence, or else its schema version, as the last call that ended left it.
// Where the engine cannot be locked these are 0 and 1, so also for a command handler of this thread.
uint64_t sbffi_number(void *object, int head) {
    struct engine *o = object;
    if (in_handler()) return head ? 0 : 1;
    return atomic_load_explicit(head ? &o->head_seq : &o->schema_version, memory_order_acquire);
}

// End a call that left `out`, or trapped and left it unset.
static struct reply finish(uint32_t op, void *object, const struct args *x, uint64_t out[5], RustCallStatus *status) {
    RustBuffer b = {out[2], out[3], (uint8_t *)(uintptr_t)out[4]};
    if (out[0] == UNSET) {
        const char *why = blood_last_trap_msg();
        out[0] = 2;
        b = copied(why, strlen(why));
    }
    free(x->a.data);
    free(x->b.data);
    free(x->c.data);
    free(x->d.data);
    free(x->e.data);
    if (object) sbffi_free(object, op < FIRST_ENGINE_OP ? OP_DROP_DOC : OP_DROP_ENGINE);
    status->code = (int8_t)out[0];
    if (out[0]) {
        status->error = b;
        return (struct reply){0, NONE};
    }
    return (struct reply){out[1], b};
}

// A call that broke off leaves its locks to the thread: those it took since `before`.
static void unlock_all(struct object *before) {
    while (mine.held != before) sbffi_object_unlock((uint64_t)(uintptr_t)mine.held, 1);
}

// Run `op`, consuming the arguments and a reference to `object`.
struct reply sbffi_call(uint32_t op, void *object, const struct args *x, RustCallStatus *status) {
    struct object *before = mine.held;
    uint64_t out[5] = {UNSET};
    sbffi_run(op, (uint64_t)(uintptr_t)object, x->n, 3, BYTES(x->a), BYTES(x->b), BYTES(x->c), BYTES(x->d), BYTES(x->e), out, 5);
    if (out[0] == UNSET) unlock_all(before);
    return finish(op, object, x, out, status);
}

// `get`, the shortest call and the one that apps make most. It calls nothing of the host, so no
// other call of this thread can meet its lock. An engine that cannot be locked gives its reason
// the usual way.
RustBuffer sbffi_call_get(void *object, RustBuffer model, RustBuffer id, RustCallStatus *status) {
    struct object *o = object;
    struct args x = {.a = model, .b = id};
    if (in_handler()) return sbffi_call(OP_GET, object, &x, status).buffer;
    pthread_mutex_lock(&o->lock);
    if (o->poisoned) {
        pthread_mutex_unlock(&o->lock);
        return sbffi_call(OP_GET, object, &x, status).buffer;
    }
    struct object *before = mine.held;
    uint64_t out[5] = {UNSET, 0, 0, 0, 0};
    sbffi_get(o->value, BYTES(model), BYTES(id), out, 5);
    if (out[0] == UNSET) {
        unlock_all(before);
        poison(o);
    }
    pthread_mutex_unlock(&o->lock);
    if (out[0]) return finish(OP_GET, object, &x, out, status).buffer;
    free(model.data);
    free(id.data);
    sbffi_free(object, OP_DROP_ENGINE);
    status->code = 0;
    return out[4] ? (RustBuffer){out[2], out[3], (uint8_t *)(uintptr_t)out[4]} : copied("", 1);
}

// The calls that clients make after each page, which mostly have nothing to tell: answered from what
// the last call left, or by a short export. Whatever takes more goes the usual way.
struct reply sbffi_call_short(uint32_t op, void *object, const struct args *x, RustCallStatus *status) {
    struct engine *e = object;
    struct object *o = object;
    struct reply r = {0, NONE};
    if (in_handler()) return sbffi_call(op, object, x, status);
    pthread_mutex_lock(&o->lock);
    int done = !o->poisoned;
    if (done) switch (op) {
        case OP_PENDING_COUNT: r.n = e->pending; break;
        case OP_IS_COMPLETE: r.n = (e->marks & MARK_COMPLETE) != 0; break;
        case OP_TAKE_ID_CLASHES: done = !(e->marks & MARK_CLASHES); break;
        case OP_TAKE_DROPPED_WRITES: done = !(e->marks & MARK_DROPPED); break;
        case OP_NEXT_WRITES: done = e->last_write <= x->n[0]; break;
        case OP_PARTITION_SEQS:
            done = e->partitions_len != 0;
            if (done) r.buffer = copied(e->partitions, e->partitions_len);
            break;
    }
    pthread_mutex_unlock(&o->lock);
    if (!done) return sbffi_call(op, object, x, status);
    if (op == OP_TAKE_ID_CLASHES || op == OP_TAKE_DROPPED_WRITES) r.buffer = copied("[]", 2);
    if (op == OP_NEXT_WRITES) {
        static const char start[] = "{\"mutations\":[],\"rows\":[],\"through\":";
        char all[sizeof start + 21], *end = all + sizeof all, *p = end;
        uint64_t n = x->n[0];
        *--p = '}';
        do *--p = (char)('0' + n % 10); while (n /= 10);
        p -= sizeof start - 1;
        memcpy(p, start, sizeof start - 1);
        r.buffer = copied(p, (uint64_t)(end - p));
    }
    free(x->a.data);
    sbffi_free(object, OP_DROP_ENGINE);
    status->code = 0;
    return r;
}

// A new document. Its first call makes the Blood value, so that both enter Blood once.
void *sbffi_new_document(RustCallStatus *status) {
    uint32_t client = sbffi_random();
    void *o = client ? object_new(0, client, 0) : NULL;
    if (!o) {
        const char *why = client ? "no memory for another object" : "the system has no random numbers";
        *status = (RustCallStatus){2, copied(why, strlen(why))};
    }
    return o;
}

// A read of a document that is as short as `get`, with `a` of the arguments or none.
RustBuffer sbffi_call_vector(uint32_t op, void *object, RustBuffer a, RustCallStatus *status) {
    struct object *o = object;
    struct args x = {.a = a};
    uint64_t out[5] = {UNSET, 0, 0, 0, 0};
    pthread_mutex_lock(&o->lock);
    if (o->poisoned || (!o->value && op != OP_DOC_ENCODE_STATE_VECTOR)) {
        pthread_mutex_unlock(&o->lock);
        return sbffi_call(op, object, &x, status).buffer;
    }
    int empty = !o->value;
    if (!empty) {
        if (op == OP_DOC_ENCODE_DIFF) sbffi_encode_diff(o->value, BYTES(a), out, 5);
        else sbffi_state_vector(o->value, out, 5);
        if (out[0] == UNSET) poison(o);
    }
    pthread_mutex_unlock(&o->lock);
    if (!empty && out[0]) return finish(op, object, &x, out, status).buffer;
    free(a.data);
    sbffi_free(object, OP_DROP_DOC);
    status->code = 0;
    // For no clients one byte, which says so.
    return empty ? copied("\0\0\0\1\0", 5) : (RustBuffer){out[2], out[3], (uint8_t *)(uintptr_t)out[4]};
}

EXPORT uint32_t ffi_syncbase_ffi_uniffi_contract_version(void) { return 26; }

// All of it counts as used, so it is zeroed. Kotlin writes within `len`.
EXPORT RustBuffer ffi_syncbase_ffi_rustbuffer_alloc(uint64_t size, RustCallStatus *status) {
    RustBuffer b = room(size, 1);
    if (!b.data) {
        status->code = 2;
        return NONE;
    }
    b.len = size;
    return b;
}

EXPORT RustBuffer ffi_syncbase_ffi_rustbuffer_from_bytes(ForeignBytes bytes, RustCallStatus *status) {
    RustBuffer b = copied(bytes.data, bytes.len > 0 ? (uint64_t)bytes.len : 0);
    if (!b.data) status->code = 2;
    return b;
}

EXPORT void ffi_syncbase_ffi_rustbuffer_free(RustBuffer buf, RustCallStatus *status) {
    (void)status;
    free(buf.data);
}

EXPORT RustBuffer ffi_syncbase_ffi_rustbuffer_reserve(RustBuffer buf, uint64_t additional, RustCallStatus *status) {
    if (buf.capacity - buf.len >= additional) return buf;
    uint64_t want = buf.len + additional, twice = buf.capacity * 2;
    RustBuffer b = {want > twice ? want : twice, buf.len, NULL};
    if (want >= additional) b.data = realloc(buf.data, b.capacity);
    if (!b.data) {
        free(buf.data);
        status->code = 2;
        return NONE;
    }
    return b;
}

// The host's callback table, which stays where it is.
EXPORT void uniffi_syncbase_ffi_fn_init_callback_vtable_nativecommandhandler(void *table) {
    atomic_store_explicit(&handlers, (uint64_t)(uintptr_t)table, memory_order_release);
}

// A handler of ours in the host's hands. No function answers one, so none of these is called.
EXPORT void *uniffi_syncbase_ffi_fn_clone_nativecommandhandler(void *ptr, RustCallStatus *status) {
    (void)status;
    return ptr;
}
EXPORT void uniffi_syncbase_ffi_fn_free_nativecommandhandler(void *ptr, RustCallStatus *status) { (void)ptr, (void)status; }
EXPORT RustBuffer uniffi_syncbase_ffi_fn_method_nativecommandhandler_apply(void *ptr, RustBuffer name, RustBuffer model, RustBuffer id,
                                                                           RustBuffer current_json, RustBuffer payload_json, RustCallStatus *status) {
    static const char why[] = "the library has no command handler of its own";
    (void)ptr;
    free(name.data);
    free(model.data);
    free(id.data);
    free(current_json.data);
    free(payload_json.data);
    *status = (RustCallStatus){2, copied(why, sizeof why - 1)};
    return NONE;
}
