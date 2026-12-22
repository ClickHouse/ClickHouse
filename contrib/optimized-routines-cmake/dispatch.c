/// Runtime selection between the variants of ARM's optimized-routines `memcpy`,
/// `memmove` and `memset`, for both glibc and musl builds.
///
/// `__attribute__((ifunc))` is not an option: a static musl binary has nothing that
/// processes the `R_AARCH64_IRELATIVE` relocations lld would emit, so the first call
/// would jump to garbage. Instead each public symbol loads the selected variant and
/// tail-calls it directly. A function pointer would be an indirect call on every copy,
/// checked and sent through a jump table by Clang CFI, and a writable code pointer used
/// by almost every function in the process. The expected variant (SVE: Graviton 3 and
/// later, Axion) is tested first, so its path is a load, a compare and a branch.
///
/// The selection starts out at the AdvSIMD variants, which run on every AArch64 core, so
/// `memcpy` and `memset` work from the first instruction of the process, including inside the
/// libc's own startup. A constructor then switches to the best variant according to
/// the capabilities the kernel advertises in the auxiliary vector: `HWCAP_SVE` and
/// `HWCAP2_MOPS` are set only when the kernel has enabled the feature for user space,
/// which is the documented way to find out. Reading the ID registers instead would
/// depend on the kernel trapping and emulating `mrs`; kernels before 4.11 do not, and
/// the instruction raises `SIGILL` there. Constructors run after `__init_libc` in musl
/// and after `_dl_aux_init` in glibc, so `getauxval` is usable by then.
///
/// The selection order follows glibc's ifunc resolvers: MOPS (`cpyf*`/`cpy*` and
/// `setp`/`setm`/`sete` instructions, Armv8.8/9.3), then SVE, then AdvSIMD.

#include <stddef.h>
#include <sys/auxv.h>

/// From <asm/hwcap.h>, spelled out so the build does not depend on the sysroot's
/// kernel headers knowing them (`HWCAP2_MOPS` was added in Linux 6.5).
#define AOR_HWCAP_SVE (1UL << 22)
#define AOR_HWCAP2_MOPS (1UL << 43)

void * __memcpy_aarch64_simd(void *, const void *, size_t);
void * __memmove_aarch64_simd(void *, const void *, size_t);
void * __memcpy_aarch64_sve(void *, const void *, size_t);
void * __memmove_aarch64_sve(void *, const void *, size_t);
void * __memcpy_aarch64_mops(void *, const void *, size_t);
void * __memmove_aarch64_mops(void *, const void *, size_t);
void * __memset_aarch64(void *, int, size_t);
void * __memset_aarch64_sve(void *, int, size_t);
void * __memset_aarch64_mops(void *, int, size_t);

enum mem_variant
{
    MEM_VARIANT_SIMD = 0,
    MEM_VARIANT_SVE = 1,
    MEM_VARIANT_MOPS = 2,
};

static int mem_variant = MEM_VARIANT_SIMD;

/// Runs before `main`, but a static initializer may already have started a thread,
/// hence the atomic accesses.
__attribute__((constructor(101))) static void select_implementations(void)
{
    unsigned long hwcap = getauxval(AT_HWCAP);
    unsigned long hwcap2 = getauxval(AT_HWCAP2);

    int variant = MEM_VARIANT_SIMD;
    if (hwcap2 & AOR_HWCAP2_MOPS)
        variant = MEM_VARIANT_MOPS;
    else if (hwcap & AOR_HWCAP_SVE)
        variant = MEM_VARIANT_SVE;

    __atomic_store_n(&mem_variant, variant, __ATOMIC_RELAXED);
}

void * memcpy(void * dst, const void * src, size_t n)
{
    int variant = __atomic_load_n(&mem_variant, __ATOMIC_RELAXED);
    if (__builtin_expect(variant == MEM_VARIANT_SVE, 1))
        return __memcpy_aarch64_sve(dst, src, n);
    if (variant == MEM_VARIANT_MOPS)
        return __memcpy_aarch64_mops(dst, src, n);
    return __memcpy_aarch64_simd(dst, src, n);
}

void * memmove(void * dst, const void * src, size_t n)
{
    int variant = __atomic_load_n(&mem_variant, __ATOMIC_RELAXED);
    if (__builtin_expect(variant == MEM_VARIANT_SVE, 1))
        return __memmove_aarch64_sve(dst, src, n);
    if (variant == MEM_VARIANT_MOPS)
        return __memmove_aarch64_mops(dst, src, n);
    return __memmove_aarch64_simd(dst, src, n);
}

void * memset(void * dst, int c, size_t n)
{
    int variant = __atomic_load_n(&mem_variant, __ATOMIC_RELAXED);
    if (__builtin_expect(variant == MEM_VARIANT_SVE, 1))
        return __memset_aarch64_sve(dst, c, n);
    if (variant == MEM_VARIANT_MOPS)
        return __memset_aarch64_mops(dst, c, n);
    return __memset_aarch64(dst, c, n);
}
