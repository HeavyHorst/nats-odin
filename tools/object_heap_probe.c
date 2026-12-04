/* Linux/glibc preload fixture for the Object Store parity probe. Track live
 * native heap bytes, including allocations that bypass context.allocator.
 * Using glibc entry points avoids recursion during loader initialization. */
#include <malloc.h>
#include <stdint.h>
#include <stdatomic.h>

extern void *__libc_malloc(size_t);
extern void *__libc_calloc(size_t, size_t);
extern void *__libc_realloc(void *, size_t);
extern void __libc_free(void *);

static _Atomic int64_t live, peak;
static int64_t baseline;

static void account(int64_t delta) {
    int64_t now = atomic_fetch_add(&live, delta) + delta;
    int64_t high = atomic_load(&peak);
    while (now > high && !atomic_compare_exchange_weak(&peak, &high, now)) {}
}

void *malloc(size_t size) {
    void *ptr = __libc_malloc(size);
    if (ptr) account(malloc_usable_size(ptr));
    return ptr;
}

void *calloc(size_t count, size_t size) {
    void *ptr = __libc_calloc(count, size);
    if (ptr) account(malloc_usable_size(ptr));
    return ptr;
}

void *realloc(void *ptr, size_t size) {
    int64_t old = ptr ? malloc_usable_size(ptr) : 0;
    void *next = __libc_realloc(ptr, size);
    if (next) account((int64_t)malloc_usable_size(next) - old);
    else if (!size) account(-old); /* glibc frees on realloc(ptr, 0). */
    return next;
}

void free(void *ptr) {
    if (ptr) account(-(int64_t)malloc_usable_size(ptr));
    __libc_free(ptr);
}

/* Called on the same probe thread before and after each measured operation. */
void object_probe_heap_reset(void) {
    baseline = atomic_load(&live);
    atomic_store(&peak, baseline);
}

int64_t object_probe_heap_peak(void) {
    return atomic_load(&peak) - baseline;
}
