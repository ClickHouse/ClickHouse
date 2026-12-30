#pragma once

#include <cstddef>
#include <cstdlib>
#include <memory>
#include <new>
#include <type_traits>


namespace DB
{

/** The functions for the large allocations of the codecs in `IO/LZMA`, `IO/Bzip2` and `IO/Deflate`.
  * The codecs are also linked with programs that have no memory tracker, so the functions are given by the caller:
  * see `codecMemoryWithTracking`. Either both of them are set, or none: then a codec uses the standard library.
  */
struct CodecMemory
{
    /// If `zeroed`, the memory is filled with zeros.
    void * (*allocate)(void * opaque, size_t size, bool zeroed) = nullptr;
    /// `size` is the same as in the call of `allocate`.
    void (*free)(void * opaque, void * ptr, size_t size) = nullptr;
    void * opaque = nullptr;
};

template <typename T>
struct CodecArrayDeleter
{
    CodecMemory memory;
    size_t size = 0;
    bool zeroed = false;

    void operator()(T * ptr) const
    {
        if (memory.free)
            memory.free(memory.opaque, ptr, size);
        else if (zeroed)
            ::free(ptr); /// NOLINT(cppcoreguidelines-no-malloc,hicpp-no-malloc)
        else
            ::operator delete(ptr);
    }
};

template <typename T>
using CodecArray = std::unique_ptr<T[], CodecArrayDeleter<T>>;

/// The elements are not initialized, unless `zeroed`.
template <typename T>
CodecArray<T> allocateCodecArray(const CodecMemory & memory, size_t count, bool zeroed = false)
{
    static_assert(std::is_trivially_default_constructible_v<T> && std::is_trivially_destructible_v<T>);

    const size_t size = count * sizeof(T);
    void * ptr = nullptr;
    if (memory.allocate)
        ptr = memory.allocate(memory.opaque, size, zeroed);
    else if (zeroed)
        ptr = calloc(size, 1); /// NOLINT(cppcoreguidelines-no-malloc,hicpp-no-malloc)
    else
        ptr = ::operator new(size);

    if (!ptr)
        throw std::bad_alloc();

    return CodecArray<T>(static_cast<T *>(ptr), CodecArrayDeleter<T>{memory, size, zeroed});
}

}
