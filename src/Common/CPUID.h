#pragma once

#include <base/types.h>

#if defined(__x86_64__)
#include <cpuid.h>
#endif

#if defined(__aarch64__) && (defined(__linux__) || defined(__FreeBSD__))
#include <sys/auxv.h>
/// FreeBSD's <sys/auxv.h> pulls in <machine/elf.h>, which already defines HWCAP_SVE
/// with the same bit value as Linux, so <asm/hwcap.h> is Linux-only.
#if defined(__linux__) && !defined(HWCAP_SVE)
#include <asm/hwcap.h>
#endif
#endif

#if defined(__aarch64__) && defined(__APPLE__)
#include <sys/sysctl.h>
#endif

#include <cstring>

#ifdef OS_LINUX
#include <sched.h>
#endif

namespace DB
{
namespace CPU
{

#if (defined(__x86_64__))
/// Our version is independent of -mxsave option, because we do dynamic dispatch.
inline UInt64 our_xgetbv(UInt32 xcr) noexcept
{
    UInt32 eax = 0;
    UInt32 edx = 0;
    __asm__ volatile(
        "xgetbv"
        : "=a"(eax), "=d"(edx)
        : "c"(xcr));
    return (static_cast<UInt64>(edx) << 32) | eax;
}
#endif

inline bool cpuid(UInt32 op, UInt32 sub_op, UInt32 * res) noexcept /// NOLINT
{
#if defined(__x86_64__)
    __cpuid_count(op, sub_op, res[0], res[1], res[2], res[3]);
    return true;
#else
    (void)op;
    (void)sub_op;

    memset(res, 0, 4 * sizeof(*res));

    return false;
#endif
}

inline bool cpuid(UInt32 op, UInt32 * res) noexcept /// NOLINT
{
#if defined(__x86_64__)
    __cpuid(op, res[0], res[1], res[2], res[3]);
    return true;
#else
    (void)op;

    memset(res, 0, 4 * sizeof(*res));

    return false;
#endif
}

inline int get_cpuid()
{
#ifdef OS_LINUX
    return sched_getcpu();
#else
    return 0;
#endif
}

union CPUInfo
{
    UInt32 info[4]{};

    struct Registers
    {
        UInt32 eax;
        UInt32 ebx;
        UInt32 ecx;
        UInt32 edx;
    } registers;

    explicit CPUInfo(UInt32 op) noexcept { cpuid(op, info); }

    CPUInfo(UInt32 op, UInt32 sub_op) noexcept { cpuid(op, sub_op, info); }
};

inline bool haveRDTSCP() noexcept
{
    return (CPUInfo(0x80000001).registers.edx >> 27) & 1u;
}

inline bool haveSSE() noexcept
{
    return (CPUInfo(0x1).registers.edx >> 25) & 1u;
}

inline bool haveSSE2() noexcept
{
    return (CPUInfo(0x1).registers.edx >> 26) & 1u;
}

inline bool haveSSE3() noexcept
{
    return CPUInfo(0x1).registers.ecx & 1u;
}

inline bool havePCLMUL() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 1) & 1u;
}

inline bool haveSSSE3() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 9) & 1u;
}

inline bool haveSSE41() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 19) & 1u;
}

inline bool haveSSE42() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 20) & 1u;
}

inline bool haveF16C() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 29) & 1u;
}

inline bool havePOPCNT() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 23) & 1u;
}

inline bool haveAES() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 25) & 1u;
}

inline bool haveXSAVE() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 26) & 1u;
}

inline bool haveOSXSAVE() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 27) & 1u;
}

inline bool haveAVX() noexcept
{
#if defined(__x86_64__)
    // http://www.intel.com/content/dam/www/public/us/en/documents/manuals/64-ia-32-architectures-optimization-manual.pdf
    // https://bugs.chromium.org/p/chromium/issues/detail?id=375968
    return haveOSXSAVE()                           // implies haveXSAVE()
           && (our_xgetbv(0) & 6u) == 6u              // XMM state and YMM state are enabled by OS
           && ((CPUInfo(0x1).registers.ecx >> 28) & 1u); // AVX bit
#else
    return false;
#endif
}

inline bool haveFMA() noexcept
{
    return haveAVX() && ((CPUInfo(0x1).registers.ecx >> 12) & 1u);
}

inline bool haveAVX2() noexcept
{
    return haveAVX() && ((CPUInfo(0x7, 0).registers.ebx >> 5) & 1u);
}

inline bool haveBMI1() noexcept
{
    /// An Intel CPU without the leaf 7 answers with the data of its highest leaf, so the presence of the leaf is checked.
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 3) & 1u);
}

inline bool haveBMI2() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 8) & 1u);
}

inline bool haveLZCNT() noexcept
{
    return (CPUInfo(0x80000001).registers.ecx >> 5) & 1u;
}

inline bool haveMOVBE() noexcept
{
    return (CPUInfo(0x1).registers.ecx >> 22) & 1u;
}

inline bool haveAVX512F() noexcept
{
#if defined(__x86_64__)
    // https://software.intel.com/en-us/articles/how-to-detect-knl-instruction-support
    return haveOSXSAVE()                           // implies haveXSAVE()
           && (our_xgetbv(0) & 6u) == 6u              // XMM state and YMM state are enabled by OS
           && ((our_xgetbv(0) >> 5) & 7u) == 7u       // ZMM state is enabled by OS
           && CPUInfo(0x0).registers.eax >= 0x7          // leaf 7 is present
           && ((CPUInfo(0x7, 0).registers.ebx >> 16) & 1u); // AVX512F bit
#else
    return false;
#endif
}

inline bool haveAVX512DQ() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ebx >> 17) & 1u);
}

inline bool haveRDSEED() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 18) & 1u);
}

inline bool haveADX() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 19) & 1u);
}

inline bool haveAVX512IFMA() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ebx >> 21) & 1u);
}

inline bool havePCOMMIT() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 22) & 1u);
}

inline bool haveCLFLUSHOPT() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 23) & 1u);
}

inline bool haveCLWB() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 24) & 1u);
}

inline bool haveAVX512PF() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ebx >> 26) & 1u);
}

inline bool haveAVX512ER() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ebx >> 27) & 1u);
}

inline bool haveAVX512CD() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ebx >> 28) & 1u);
}

inline bool haveSHA() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ebx >> 29) & 1u);
}

inline bool haveAVX512BW() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ebx >> 30) & 1u);
}

inline bool haveAVX512VL() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ebx >> 31) & 1u);
}

inline bool havePREFETCHWT1() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ecx >> 0) & 1u);
}

inline bool haveAVX512VBMI() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ecx >> 1) & 1u);
}

inline bool haveAVX512VBMI2() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ecx >> 6) & 1u);
}

inline bool haveGFNI() noexcept
{
    // GFNI (Galois Field New Instructions) can be used with AVX512 or AVX, check for at least AVX
    return haveAVX() && CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ecx >> 8) & 1u);
}

inline bool haveVAES() noexcept
{
    // VAES (Vector AES) requires AVX or AVX512
    return haveAVX() && CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ecx >> 9) & 1u);
}

inline bool haveVPCLMULQDQ() noexcept
{
    // VPCLMULQDQ (Vector Carry-Less Multiply) requires AVX or AVX512
    return haveAVX() && CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x7, 0).registers.ecx >> 10) & 1u);
}

inline bool haveAVX512VNNI() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ecx >> 11) & 1u);
}

inline bool haveAVX512BITALG() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ecx >> 12) & 1u);
}

inline bool haveAVX512VPOPCNTDQ() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.ecx >> 14) & 1u);
}

inline bool haveAVX512BF16() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 1).registers.eax >> 5) & 1u);
}

inline bool haveAVX512FP16() noexcept
{
    return haveAVX512F() && ((CPUInfo(0x7, 0).registers.edx >> 23) & 1u);
}

inline bool haveAVXVNNI() noexcept
{
    return haveAVX2() && ((CPUInfo(0x7, 1).registers.eax >> 4) & 1u);
}

inline bool haveRDRAND() noexcept
{
    return CPUInfo(0x0).registers.eax >= 0x7 && ((CPUInfo(0x1).registers.ecx >> 30) & 1u);
}

inline bool haveAMX() noexcept
{
#if defined(__x86_64__)
    // http://www.intel.com/content/dam/www/public/us/en/documents/manuals/64-ia-32-architectures-optimization-manual.pdf
    return haveOSXSAVE()                           // implies haveXSAVE()
           && ((our_xgetbv(0) >> 17) & 0x3) == 0x3;        // AMX state are enabled by OS
#else
    return false;
#endif
}

inline bool haveAMXBF16() noexcept
{
    return haveAMX()
            && ((CPUInfo(0x7, 0).registers.edx >> 22) & 1u);  // AMX-BF16 bit
}

inline bool haveAMXTILE() noexcept
{
    return haveAMX()
            && ((CPUInfo(0x7, 0).registers.edx >> 24) & 1u);  // AMX-TILE bit
}

inline bool haveAMXINT8() noexcept
{
    return haveAMX()
            && ((CPUInfo(0x7, 0).registers.edx >> 25) & 1u);  // AMX-INT8 bit
}

inline bool haveGenuineIntel() noexcept
{
#if defined(__x86_64__)
    unsigned eax = 0;
    unsigned ebx = 0;
    unsigned ecx = 0;
    unsigned edx = 0;
    __asm__("movq\t%%rbx, %%rsi\n\t"
            "cpuid\n\t"
            "xchgq\t%%rbx, %%rsi\n\t"
            : "=a"(eax), "=S"(ebx), "=c"(ecx), "=d"(edx)
            : "a"(0));

    return (ebx == 0x756e6547 && edx == 0x49656e69 && ecx == 0x6c65746e);
#else
    return false;
#endif
}

inline bool haveSVE() noexcept
{
#if defined(__aarch64__) && defined(__linux__)
    /** "Support for the execution of SVE instructions in userspace can also be detected by reading the CPU ID register ID_AA64PFR0_EL1
      *  using an MRS instruction, and checking that the value of the SVE field is nonzero. It does not guarantee the presence of the system
      *  interfaces described in the following sections: software that needs to verify that those interfaces are present must check for
      *  HWCAP_SVE instead." (c) https://www.kernel.org/doc/Documentation/arm64/sve.txt
      */
    const UInt64 hwcap = getauxval(AT_HWCAP);
    return (hwcap & HWCAP_SVE) != 0;
#elif defined(__aarch64__) && defined(__FreeBSD__)
    /// FreeBSD has no getauxval(); elf_aux_info() is the portable equivalent (see elf_aux_info(3)).
    /// AT_HWCAP / HWCAP_SVE share the same values as Linux.
    unsigned long hwcap = 0;
    return elf_aux_info(AT_HWCAP, &hwcap, sizeof(hwcap)) == 0 && (hwcap & HWCAP_SVE) != 0;
#else
    return false;
#endif
}

/// The SHA3 extension of AArch64. Apart from the SHA-3 instructions, it has `EOR3`: the XOR of three vectors.
inline bool haveSHA3() noexcept
{
#if defined(__aarch64__) && defined(__linux__)
    return (getauxval(AT_HWCAP) & HWCAP_SHA3) != 0;
#elif defined(__aarch64__) && defined(__FreeBSD__)
    /// See `haveSVE` about `elf_aux_info`.
    unsigned long hwcap = 0;
    return elf_aux_info(AT_HWCAP, &hwcap, sizeof(hwcap)) == 0 && (hwcap & HWCAP_SHA3) != 0;
#elif defined(__aarch64__) && defined(__APPLE__)
    int value = 0;
    size_t size = sizeof(value);
    return sysctlbyname("hw.optional.arm.FEAT_SHA3", &value, &size, nullptr, 0) == 0 && value != 0;
#else
    return false;
#endif
}

#define CPU_ID_ENUMERATE(OP) \
    OP(SSE) \
    OP(SSE2) \
    OP(SSE3) \
    OP(SSSE3) \
    OP(SSE41) \
    OP(SSE42) \
    OP(F16C) \
    OP(POPCNT) \
    OP(BMI1) \
    OP(BMI2) \
    OP(LZCNT) \
    OP(MOVBE) \
    OP(PCLMUL) \
    OP(AES) \
    OP(AVX) \
    OP(FMA) \
    OP(AVX2) \
    OP(AVX512F) \
    OP(AVX512DQ) \
    OP(AVX512IFMA) \
    OP(AVX512PF) \
    OP(AVX512ER) \
    OP(AVX512CD) \
    OP(AVX512BW) \
    OP(AVX512VL) \
    OP(AVX512VBMI) \
    OP(AVX512VBMI2) \
    OP(AVX512VNNI) \
    OP(AVX512BITALG) \
    OP(AVX512VPOPCNTDQ) \
    OP(AVX512BF16) \
    OP(AVX512FP16) \
    OP(AVXVNNI) \
    OP(PREFETCHWT1) \
    OP(SHA) \
    OP(ADX) \
    OP(RDRAND) \
    OP(RDSEED) \
    OP(PCOMMIT) \
    OP(RDTSCP) \
    OP(CLFLUSHOPT) \
    OP(CLWB) \
    OP(XSAVE) \
    OP(OSXSAVE) \
    OP(GFNI) \
    OP(VAES) \
    OP(VPCLMULQDQ) \
    OP(AMXBF16) \
    OP(AMXTILE) \
    OP(AMXINT8) \
    OP(GenuineIntel) \
    OP(SVE) \
    OP(SHA3)

}
}
