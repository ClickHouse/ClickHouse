/// This file is included into every translation unit of a build with Cosmopolitan Libc, right after
/// `libc/integral/normalize.inc`, the prelude of Cosmopolitan itself (see toolchain-common.cmake).
/// That prelude is written for the GCC of the `cosmocc` toolchain. Here is what Clang needs on top.

/// Like the headers of the libc, this one is not subject to the warnings of the including code.
#pragma clang system_header

#if defined(__cplusplus) && defined(__clang__) && defined(__aarch64__)
/// The prelude defines `_Float16` to `__fp16` in C++ on aarch64, because G++ does not have the
/// type there. Clang does, and `__fp16` is not allowed where `_Float16` is (`_Complex`, arguments).
#    undef _Float16
#endif
