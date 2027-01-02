#pragma once

#include <IO/CodecMemory.h>
#include <Common/Allocator.h>


namespace DB
{

/// Checks the memory limits. `allocate` throws an exception, so it must not be given to a codec that is called from C code.
inline CodecMemory codecMemoryWithTracking()
{
    return
    {
        .allocate = [](void *, size_t size, bool zeroed)
        {
            return zeroed ? Allocator<true>().alloc(size) : Allocator<false>().alloc(size);
        },
        .free = [](void *, void * ptr, size_t size)
        {
            Allocator<false>().free(ptr, size);
        },
        .opaque = nullptr,
    };
}

}
