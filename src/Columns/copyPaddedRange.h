#pragma once

#include <Common/memcpySmall.h>
#include <base/defines.h>

#include <cstring>

namespace DB
{

/// Copy a range between padded column buffers. A single row can hold a long string,
/// so choose by byte count. Up to four 16-byte moves avoid a call to `memcpy`.
/// Both buffers must allow up to 15 extra bytes to be read or overwritten.
ALWAYS_INLINE inline void copyPaddedRange(void * __restrict to, const void * __restrict from, size_t bytes)
{
    if (bytes <= 64)
        memcpySmallAllowReadWriteOverflow15(to, from, bytes);
    else
        memcpy(to, from, bytes);
}

}
