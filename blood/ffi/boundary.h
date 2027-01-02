// The C side of the interface that UniFFI 0.28 generated for the Rust library before this one:
// `exports.c` has its functions and `boundary.c` what they share.
//
// C owns the C memory: it frees the arguments and lets go of the object whatever happens, and
// calls Blood only for work that needs it, through `sbffi_run`. A trap in Blood ends only that call.
#pragma once
#include "ops.h"
#include <stddef.h>
#include <stdint.h>

#define EXPORT __attribute__((visibility("default")))

typedef struct { uint64_t capacity, len; uint8_t *data; } RustBuffer;
typedef struct { int32_t len; const uint8_t *data; } ForeignBytes;
// `code`: 0 is success, 1 an `FfiError` in `error`, 2 a panic with its message.
typedef struct { int8_t code; RustBuffer error; } RustCallStatus;

// What a call takes besides its object.
struct args { RustBuffer a, b, c, d, e; uint64_t n[3]; };
// What it answers: a number (or an object), or a buffer.
struct reply { uint64_t n; RustBuffer buffer; };

struct reply sbffi_call(uint32_t op, void *object, const struct args *x, RustCallStatus *status);
struct reply sbffi_call_short(uint32_t op, void *object, const struct args *x, RustCallStatus *status);
RustBuffer sbffi_call_get(void *object, RustBuffer model, RustBuffer id, RustCallStatus *status);
RustBuffer sbffi_call_vector(uint32_t op, void *object, RustBuffer a, RustCallStatus *status);
void *sbffi_new_document(RustCallStatus *status);
void *sbffi_clone(void *object);
void sbffi_free(void *object, uint32_t drop_op);
uint64_t sbffi_number(void *object, int head);
