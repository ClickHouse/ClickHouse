#include <IO/Deflate/CPUFeatures.h>

#if defined(__x86_64__)
#    include <cpuid.h>
#elif defined(__aarch64__) && (defined(__linux__) || defined(__FreeBSD__))
#    include <sys/auxv.h>
#elif defined(__aarch64__) && defined(__APPLE__)
#    include <sys/sysctl.h>
#endif


namespace DB::Deflate
{

namespace
{

#if defined(__x86_64__)

UInt64 readExtendedControlRegister()
{
    UInt32 eax = 0;
    UInt32 edx = 0;
    __asm__ volatile("xgetbv" : "=a"(eax), "=d"(edx) : "c"(0));
    return (static_cast<UInt64>(edx) << 32) | eax;
}

CPUFeatures detect()
{
    CPUFeatures res;

    UInt32 eax = 0;
    UInt32 ebx = 0;
    UInt32 ecx = 0;
    UInt32 edx = 0;
    if (!__get_cpuid(1, &eax, &ebx, &ecx, &edx))
        return res;

    /// The vector registers are usable only if the OS saves them.
    constexpr UInt32 osxsave_bit = 1U << 27;
    UInt64 xcr0 = 0;
    if (ecx & osxsave_bit)
        xcr0 = readExtendedControlRegister();
    const bool os_avx = (xcr0 & 0x6) == 0x6;
    const bool os_avx512 = (xcr0 & 0xE6) == 0xE6;

    if (!__get_cpuid_count(7, 0, &eax, &ebx, &ecx, &edx))
        return res;

    res.bmi2 = ebx & (1U << 8);
    res.avx2 = os_avx && (ebx & (1U << 5));
    res.avx512 = os_avx512 && (ebx & (1U << 16)) && (ebx & (1U << 30)) && (ebx & (1U << 31));
    res.vpclmulqdq = os_avx && (ecx & (1U << 10));
    res.avx512vnni = res.avx512 && (ecx & (1U << 11));

    if (__get_cpuid_count(7, 1, &eax, &ebx, &ecx, &edx))
        res.avxvnni = res.avx2 && (eax & (1U << 4));

    return res;
}

#elif defined(__aarch64__)

CPUFeatures detect()
{
    CPUFeatures res;

#if defined(__linux__) || defined(__FreeBSD__)
    /// `HWCAP_SHA3`: the bit is the same in Linux and in FreeBSD. It is not taken from a header, because the header
    /// is `<asm/hwcap.h>` of the kernel in Linux and `<machine/elf.h>` in FreeBSD, and the bit is a part of the interface.
    constexpr UInt64 hwcap_sha3 = 1ULL << 17;
#    if defined(__linux__)
    const UInt64 hwcap = getauxval(AT_HWCAP);
#    else
    /// FreeBSD has no `getauxval`.
    UInt64 hwcap = 0;
    if (elf_aux_info(AT_HWCAP, &hwcap, static_cast<int>(sizeof(hwcap))) != 0)
        hwcap = 0;
#    endif
    res.sha3 = (hwcap & hwcap_sha3) != 0;
#elif defined(__APPLE__)
    int value = 0;
    size_t size = sizeof(value);
    res.sha3 = sysctlbyname("hw.optional.arm.FEAT_SHA3", &value, &size, nullptr, 0) == 0 && value != 0;
#endif

    return res;
}

#else

CPUFeatures detect()
{
    return {};
}

#endif

}

const CPUFeatures & CPUFeatures::instance()
{
    static const CPUFeatures features = detect();
    return features;
}

}
