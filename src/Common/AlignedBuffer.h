#pragma once

#include <cstdlib>
#include <utility>
#include <boost/core/noncopyable.hpp>


namespace DB
{

/** Aligned piece of memory.
  * It can only be allocated and destroyed.
  * MemoryTracker is not used. AlignedBuffer is intended for small pieces of memory.
  * It occupies whole cache lines, so a state one thread updates per row never shares a line with another allocation.
  */
class AlignedBuffer : private boost::noncopyable
{
private:
    void * buf = nullptr;

    void alloc(size_t size, size_t alignment);
    void dealloc();

public:
    AlignedBuffer() = default;
    AlignedBuffer(size_t size, size_t alignment);
    AlignedBuffer(AlignedBuffer && old) noexcept { std::swap(buf, old.buf); }
    ~AlignedBuffer();

    void reset(size_t size, size_t alignment);

    char * data() { return static_cast<char *>(buf); }
    [[nodiscard]] const char * data() const { return static_cast<const char *>(buf); }
};

}

