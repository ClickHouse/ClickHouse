#pragma once

/// Default sanitizer runtime options and LSan suppressions shared across ClickHouse executables.
///
/// The sanitizer runtime resolves the `__{asan,lsan,msan,tsan,ubsan}_default_*` hooks by symbol
/// name, so they must be defined with external "C" linkage exactly once per binary. Include this
/// header in a single translation unit of each executable (typically the one defining `main`).

#include <base/sanitizer_defs.h>

#if defined(SANITIZER) || defined(CFI_DIAGNOSTICS)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
#pragma clang diagnostic ignored "-Wmissing-prototypes"
extern "C" {
#ifdef ADDRESS_SANITIZER
const char * __asan_default_options()
{
    /// allocator_may_return_null=1: oversized allocation returns null (recoverable) instead of
    /// aborting. Removable once llvm/llvm-project#206649 lands in our toolchain.
    return "halt_on_error=1 abort_on_error=1 allocator_may_return_null=1";
}
const char * __lsan_default_options()
{
    return "max_allocation_size_mb=32768 allocator_may_return_null=1";
}
const char * __lsan_default_suppressions()
{
    /// OpenSSL intentionally does not free all global state at exit.
    /// These are known false positives from the OpenSSL provider and EVP initialization.
    return "leak:ossl_provider_new\n"
           "leak:OSSL_PROVIDER_try_load_ex\n"
           "leak:ossl_rand_ctx_new\n"
           "leak:OSSL_LIB_CTX_new\n"
           "leak:ossl_legacy_provider_init\n"
           /// OpenSSL EVP method objects are cached in the provider method store and never freed at exit.
           /// Reached both via the AWS SDK (HMAC_Init_ex) and via direct EVP_MD_fetch in our functions (e.g. HMAC).
           "leak:evp_md_new\n"
           "leak:construct_evp_method\n"
           "leak:evp_generic_fetch\n"
           "leak:EVP_MD_fetch\n"
           "leak:ossl_method_construct\n"
           "leak:CRYPTO_THREAD_lock_new\n";
}
#endif

#ifdef MEMORY_SANITIZER
const char * __msan_default_options()
{
    return "abort_on_error=1 poison_in_dtor=1 max_allocation_size_mb=32768 allocator_may_return_null=1";
}
#endif

#ifdef THREAD_SANITIZER
const char * __tsan_default_options()
{
    return "halt_on_error=1 abort_on_error=1 history_size=7 second_deadlock_stack=1 max_allocation_size_mb=32768 allocator_may_return_null=1";
}
const char * __tsan_default_suppressions()
{
    /// The release/acquire handoff on `slot.pos` orders every access to a slot payload, so the
    /// reports these entries suppress are not real races (see the comment in
    /// Common/NonblockingBoundedQueue.h). A function attribute cannot suppress them, because the
    /// element type's implicitly generated move assignment is a separate, still-instrumented
    /// function, and the attribute additionally prevents it from being inlined.
    ///
    /// Of the queue entries, only `tryPush` is listed. Both Keeper queues have a single consumer
    /// thread, so two `tryPop` calls never overlap and every reported pair contains the `tryPush` write.
    /// Patterns are matched against each frame's function, file and module name, so an unqualified
    /// name would also match this header's file name and the unrelated asynchronous logging queue.
    /// Keep them narrow: a `race:` entry also hides heap-use-after-free reports through the frame
    /// it names.
    /// The same handoff orders the request, so reports on the request the dispatch thread just
    /// popped are not real races either: `KeeperTCPHandler::receiveRequest` writes every payload
    /// field before publishing the request with `putRequest`, and `getRequestBytesCost` only reads
    /// the vptr and those fields.
    ///
    /// Its entry has to be `race:` rather than `race_top:`. `race_top:` matches the innermost frame
    /// only, so it covered the vptr read, which is attributed to the call site inside
    /// `getRequestBytesCost` - and suppressing that just moved the report one frame down, to the
    /// `path` read inside `bytesSize`, which aborted the Keeper container all the same. `race:`
    /// matches any frame, so it covers the whole callee subtree. That subtree is only
    /// `bytesSize`, a read-only size computation, and a use-after-free blinded there still
    /// surfaces on the next access to the same request in `dispatchThread`.
    ///
    /// The `tokio` I/O driver (used by the Rust `Lance` crates) publishes a freshly allocated
    /// `ScheduledIo` to its worker threads through the epoll token, and TSan does not see that
    /// handoff, so it reports the `Arc::new` write in `RegistrationSet::allocate` racing with
    /// `ScheduledIo::set_readiness` in the driver thread. This is a known false positive. With the
    /// `v0` symbol mangling that ClickHouse uses for Rust, the frame of an inherent method demangles
    /// as `<tokio::runtime::io::registration_set::RegistrationSet>::allocate`; the `*` also
    /// matches the legacy `tokio::runtime::io::registration_set::RegistrationSet::allocate`.
    ///
    /// A `tokio` blocking-pool thread (e.g. the one resolving DNS for `object_store`) exits after
    /// its idle timeout, and the pool keeps the `JoinHandle` of the last exiting thread to join it
    /// on the next spawn or at runtime shutdown. The `Lance` runtime is process-wide and never shut
    /// down, so at exit TSan reports that finished, not yet joined thread as a `thread leak`.
    ///
    /// The `oneshot` entries cover the handover of a segment read in the Rust `vortex` library:
    /// the sender writes the payload and publishes it with `swap(MESSAGE, AcqRel)`, and the
    /// receiver loads the state relaxed and reads the payload behind a standalone `fence(Acquire)`,
    /// which is a valid release/acquire pair. `rustc` does not tell ThreadSanitizer about
    /// `core::sync::atomic::fence` (unlike clang, which models `std::atomic_thread_fence`), so
    /// every such handover is reported as a race on the payload. Both the sending and the
    /// receiving side are named, because either can be the stack that a report is matched on.
    ///
    /// Only the three functions that touch the payload are named - `write_message`,
    /// `take_message` and `drop_message` - plus the callers they are inlined into (`Sender::send`,
    /// and the `poll` of both the blocking `Receiver` and the `AsyncReceiver` future that `oneshot`
    /// 0.2 hands out for `.await`), so that a
    /// race anywhere else in the crate (the state machine, the waker, the allocation) is still
    /// reported. `race:` matches any frame, so a wider pattern would also blind a
    /// heap-use-after-free seen through it.
    ///
    /// The `kanal` entries are the same false positive in the permit channel of a Vortex scan
    /// (`FFI_VortexScan::permits`): a receiver that frees a waiting sender reads the sender's
    /// `Signal` and publishes the outcome with a release store of its state, and the sender's
    /// `Signal::poll` loads that state relaxed and goes on behind a standalone `fence(Acquire)`,
    /// after which the sender future reuses the signal's memory. Only the receiving side's
    /// `Signal` methods are named - `recv`, the `wake` it calls, and `send` for a
    /// payload-carrying channel - not the futures and the queue around them.
    ///
    /// The `tokio` entry: a multi-threaded `tokio` runtime hands a new `ScheduledIo` to the I/O driver
    /// thread through its epoll token, and ThreadSanitizer reports the `Arc::new` write in `allocate`
    /// against the driver's reads. It also matches the allocation stack, so it hides every report on a `ScheduledIo`.
    return "race:^NonblockingBoundedQueue<DB::KeeperRequestForSession>::tryPush\n"
           "race:^NonblockingBoundedQueue<DB::KeeperResponseForSession>::tryPush\n"
           "race:^DB::getRequestBytesCost\n"
           "race:oneshot::channel::Channel*::write_message\n"
           "race:oneshot::channel::Channel*::take_message\n"
           "race:oneshot::channel::Channel*::drop_message\n"
           "race:oneshot::sender::Sender*::send\n"
           "race:oneshot::receiver::Receiver*::poll\n"
           "race:oneshot::receiver::AsyncReceiver*::poll\n"
           "race:kanal::signal::Signal*::recv\n"
           "race:kanal::signal::Signal*::wake\n"
           "race:kanal::signal::Signal*::send\n"
           "race:tokio::runtime::io::registration_set::RegistrationSet*::allocate\n"
           "thread:tokio::runtime::blocking::pool::Spawner*::spawn_thread\n";
}
#endif

/// `CFI_DIAGNOSTICS` builds report CFI violations through the UBSan runtime.
#if defined(UNDEFINED_BEHAVIOR_SANITIZER) || defined(CFI_DIAGNOSTICS)
const char * __ubsan_default_options()
{
    return "print_stacktrace=1 max_allocation_size_mb=32768 allocator_may_return_null=1";
}
#endif
}
#pragma clang diagnostic pop
#endif
