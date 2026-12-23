#pragma once

#include <base/types.h>

#include <vector>


/// The kernels of `crc32` and `crc32c`, for the tests. The public functions choose a kernel by the size and the CPU,
/// so a machine never reaches some of them: the table code in the builds with the CRC instructions or the folding,
/// the narrower folding on a CPU with the wider one.
namespace DB::Deflate::Testing
{

struct CRCKernel
{
    const char * name;
    /// CRC32C, not CRC-32.
    bool castagnoli;
    /// The sizes that the kernel takes, inclusive.
    size_t min_size;
    size_t max_size;
    /// Takes and returns the checksum, as `crc32` and `crc32c` do.
    UInt32 (*function)(UInt32 crc, const void * data, size_t size);
};

/// The kernels that are compiled in and that the CPU can run, for both polynomials.
std::vector<CRCKernel> crcKernels(); /// STYLE_CHECK_ALLOW_STD_CONTAINERS

}
