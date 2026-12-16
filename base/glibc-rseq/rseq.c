#define _GNU_SOURCE // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
#include <stddef.h>
#include "rseq.h"

#if defined(__x86_64__) || defined(__aarch64__)
#    include <pthread.h>
#    include <sched.h>
#    include <stdlib.h>
#endif

/* Reuse glibc's per-thread rseq registration when available.
 *
 * Since glibc 2.35 every thread is registered with the kernel rseq syscall
 * during thread setup, and the offset/size of the area inside the TCB is
 * exposed via the weak symbols below. Reading `cpu_id` from there is what
 * glibc's own `sched_getcpu` does - a single TLS load, no syscall.
 *
 * On older glibc these symbols resolve to NULL/0 and we fall back to the
 * vDSO/`getcpu` syscall path. We deliberately do *not* call rseq() ourselves:
 * the runtime libc is glibc.
 *
 * Layout matches include/uapi/linux/rseq.h. */
struct kernel_rseq // NOLINT
{
    uint32_t cpu_id_start;
    uint32_t cpu_id;
    uint64_t rseq_cs;
    uint32_t flags;
    uint32_t node_id;
    uint32_t mm_cid;
} __attribute__((aligned(32)));

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
extern const ptrdiff_t __rseq_offset __attribute__((weak)); // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
extern const unsigned int __rseq_size __attribute__((weak)); // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
#pragma clang diagnostic pop

/* `__rseq_offset` is a signed offset from the thread pointer and is negative on aarch64, where TLS
 * variant I places `struct pthread` below it, so the address computation below wraps around on
 * purpose. This runs during static initialization (`sched_getcpu` from gRPC), so an abort here stops
 * the binary before `main`. */
__attribute__((no_sanitize("unsigned-integer-overflow")))
static volatile struct kernel_rseq * rseq_area(void)
{
    const char * tp = (const char *) __builtin_thread_pointer();
    return (volatile struct kernel_rseq *)((uintptr_t)tp + __rseq_offset);
}

int32_t rseq_cpu_id(void)
{
    if (&__rseq_size == NULL || __rseq_size < offsetof(struct kernel_rseq, cpu_id) + sizeof(uint32_t))
        return -1;

    return (int32_t)rseq_area()->cpu_id;
}

#if defined(__x86_64__) || defined(__aarch64__)

/* The signature that glibc and musl register, which the kernel expects right before `abort_ip`. */
#    if defined(__x86_64__)
#        define CH_RSEQ_SIG 0x53053053
#    else
#        define CH_RSEQ_SIG 0xd428bc00
#    endif

struct kernel_rseq_cs // NOLINT
{
    uint32_t version;
    uint32_t flags;
    uint64_t start_ip;
    uint64_t post_commit_offset;
    uint64_t abort_ip;
} __attribute__((aligned(32)));

enum
{
    RSEQ_PROBE_HELPER_RUNNING = 0,
    RSEQ_PROBE_HELPER_DONE = 1,
    RSEQ_PROBE_HELPER_FAILED = 2,
};

struct rseq_probe_state // NOLINT
{
    cpu_set_t * cpu_set;
    size_t cpu_set_size;
    int armed;
    int helper_state;
    int result;
};

static void * rseq_probe_helper(void * arg)
{
    struct rseq_probe_state * state = (struct rseq_probe_state *)arg;
    if (sched_setaffinity(0, state->cpu_set_size, state->cpu_set) != 0)
    {
        __atomic_store_n(&state->helper_state, RSEQ_PROBE_HELPER_FAILED, __ATOMIC_RELEASE);
        return NULL;
    }
    /* Pinned to the prober's CPU, this thread runs only while the prober is preempted. */
    while (!__atomic_load_n(&state->armed, __ATOMIC_ACQUIRE))
        sched_yield();
    __atomic_store_n(&state->helper_state, RSEQ_PROBE_HELPER_DONE, __ATOMIC_RELEASE);
    return NULL;
}

/* The kernel sets `rseq_cs` to NULL when it preempts a thread outside the section it describes, in the
 * same function that aborts a section the thread is inside, so a cleared `rseq_cs` after a preemption
 * shows that it processes critical sections. The descriptor is valid, and its range is never executed. */
static void * rseq_probe_thread(void * arg)
{
    struct rseq_probe_state * state = (struct rseq_probe_state *)arg;
    const int32_t cpu = rseq_cpu_id();
    if (cpu < 0 || __rseq_size < offsetof(struct kernel_rseq, rseq_cs) + sizeof(uint64_t))
        return NULL;

    state->cpu_set_size = CPU_ALLOC_SIZE((size_t)cpu + 1);
    state->cpu_set = (cpu_set_t *)calloc(1, state->cpu_set_size);
    if (state->cpu_set == NULL)
        return NULL;
    CPU_SET_S((size_t)cpu, state->cpu_set_size, state->cpu_set);

    pthread_t helper = 0;
    if (sched_setaffinity(0, state->cpu_set_size, state->cpu_set) == 0
        && pthread_create(&helper, NULL, rseq_probe_helper, state) == 0)
    {
        volatile struct kernel_rseq * rseq = rseq_area();
        uint32_t code[2] = {CH_RSEQ_SIG, 0};
        struct kernel_rseq_cs cs = {
            .version = 0,
            .flags = 0,
            .start_ip = (uintptr_t)&code[0],
            .post_commit_offset = 1,
            .abort_ip = (uintptr_t)&code[1],
        };
        __atomic_signal_fence(__ATOMIC_SEQ_CST);
        rseq->rseq_cs = (uintptr_t)&cs;
        __atomic_store_n(&state->armed, 1, __ATOMIC_RELEASE);

        /* No system call while armed: a thread switched out inside one is not required to have it processed. */
        int helper_state = RSEQ_PROBE_HELPER_RUNNING;
        for (size_t i = 0; i < 1000000000 && helper_state == RSEQ_PROBE_HELPER_RUNNING; ++i)
            helper_state = __atomic_load_n(&state->helper_state, __ATOMIC_ACQUIRE);

        const uint64_t left = rseq->rseq_cs;
        rseq->rseq_cs = 0;
        __atomic_signal_fence(__ATOMIC_SEQ_CST);

        pthread_join(helper, NULL);
        if (helper_state == RSEQ_PROBE_HELPER_DONE)
            state->result = left == 0;
    }

    free(state->cpu_set);
    return NULL;
}

int rseq_critical_sections_work(void)
{
    /* A separate thread, so that the caller's CPU affinity is not changed. */
    struct rseq_probe_state state = {.result = -1};
    pthread_t prober = 0;
    if (pthread_create(&prober, NULL, rseq_probe_thread, &state) != 0)
        return -1;
    pthread_join(prober, NULL);
    return state.result;
}

#else

int rseq_critical_sections_work(void)
{
    return -1;
}

#endif
