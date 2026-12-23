// What Blood has no words for: a process-wide pointer, a thread-local, and the shared header of an
// object that host threads hold by address. Nothing here touches what Blood owns.
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

struct object {
    _Atomic uint64_t refs;
    pthread_mutex_t lock;
    uint64_t value; // the std.hot box with the Blood value
    // Guarded by `lock`:
    int poisoned;
    uint64_t head_seq, schema_version; // the engine's, as the last call left them
    struct object *below;
};

static _Atomic(uint64_t) handlers;       // the host's callback table
static _Thread_local struct object *held; // the locks this thread holds, last first
static _Thread_local int32_t in_handler;

uint64_t sbffi_handlers(void) { return atomic_load_explicit(&handlers, memory_order_acquire); }
void sbffi_set_handlers(uint64_t table) { atomic_store_explicit(&handlers, table, memory_order_release); }
void sbffi_handler_scope(int32_t inside) { in_handler = inside; }

void sbffi_copy_out(uint8_t *to, uint64_t n, const uint8_t *from) { memcpy(to, from, n); }

uint64_t sbffi_object_new(uint64_t value) {
    struct object *o = malloc(sizeof *o);
    if (!o) return 0;
    atomic_init(&o->refs, 1);
    pthread_mutex_init(&o->lock, NULL);
    o->value = value;
    o->poisoned = 0;
    o->head_seq = 0;
    o->schema_version = 1;
    return (uint64_t)(uintptr_t)o;
}

void sbffi_object_retain(uint64_t p) {
    atomic_fetch_add_explicit(&((struct object *)(uintptr_t)p)->refs, 1, memory_order_relaxed);
}

// Let go of a reference. The last one frees the header and answers the value, which the caller
// then drops; any other answers 0.
uint64_t sbffi_object_release(uint64_t p) {
    struct object *o = (struct object *)(uintptr_t)p;
    if (atomic_fetch_sub_explicit(&o->refs, 1, memory_order_acq_rel) != 1) return 0;
    uint64_t value = o->value;
    pthread_mutex_destroy(&o->lock);
    free(o);
    return value;
}

// 0 with the lock held, 1 if a call broke off while it held it, 2 in a command handler of this
// thread if `outside` is set: the engine that called it is locked.
int32_t sbffi_object_lock(uint64_t p, int32_t outside) {
    struct object *o = (struct object *)(uintptr_t)p;
    if (outside && in_handler) return 2;
    pthread_mutex_lock(&o->lock);
    if (o->poisoned) {
        pthread_mutex_unlock(&o->lock);
        return 1;
    }
    o->below = held;
    held = o;
    return 0;
}

// The value of a locked object.
uint64_t sbffi_object_value(uint64_t p) { return ((struct object *)(uintptr_t)p)->value; }

// What an engine's calls tell of it, for `sbffi_object_numbers`. The object is locked, or new.
void sbffi_object_note(uint64_t p, uint64_t head_seq, uint64_t schema_version) {
    struct object *o = (struct object *)(uintptr_t)p;
    o->head_seq = head_seq;
    o->schema_version = schema_version;
}

void sbffi_object_unlock(uint64_t p, int32_t poison) {
    struct object *o = (struct object *)(uintptr_t)p;
    held = o->below;
    if (poison) o->poisoned = 1;
    pthread_mutex_unlock(&o->lock);
}

// Its head sequence, or else its schema version, once no other call is in it. Where the engine
// cannot be locked these are 0 and 1.
uint64_t sbffi_object_number(uint64_t p, int32_t head) {
    struct object *o = (struct object *)(uintptr_t)p;
    if (sbffi_object_lock(p, 1)) return head ? 0 : 1;
    uint64_t n = head ? o->head_seq : o->schema_version;
    sbffi_object_unlock(p, 0);
    return n;
}

// After a trap: give up the lock if this thread still has it.
void sbffi_object_abandon(uint64_t p) {
    if (p && held == (struct object *)(uintptr_t)p) sbffi_object_unlock(p, 1);
}
