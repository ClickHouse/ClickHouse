#pragma once

#include <base/types.h>


namespace DB::Deflate
{

/** The instruction sets that are checked at runtime, on top of the ones that the code is compiled for.
  * On x86-64, these are the wider vectors and what comes with them. On AArch64, everything that is required
  * (NEON, CRC32, PMULL) is in the baseline of the build, and only the optional SHA3 extension is checked.
  *
  * The checks are the ones of `Common/CPUID.h` (a header without dependencies, so the library still can be linked
  * without the rest of the code). They are done once and kept here: every query there executes `CPUID` again,
  * which is slow, especially in a virtual machine, and the checksums are calculated for small buffers too.
  */
struct CPUFeatures
{
    /// x86-64.
    bool bmi2 = false;
    bool avx2 = false;
    /// AVX-512 F, BW and VL with 512-bit registers enabled by the OS.
    bool avx512 = false;
    bool vpclmulqdq = false;
    bool avx512vnni = false;
    bool avxvnni = false;

    /// AArch64: the SHA3 extension, which has the EOR3 instruction (the XOR of three vectors).
    bool sha3 = false;

    static const CPUFeatures & instance();
};

}
