#pragma once

#include <Common/PODArray.h>
#include <array>
#include <span>

namespace DB::StringGranules
{

struct StreamSize
{
    size_t raw = 0;
    size_t lz4 = 0;
    size_t zstd = 0;
};

/// Models a Wide stream with adaptive marks, retaining only one compression block at a time.
class ReplayStream
{
public:
    void mark(size_t rows);
    void append(std::span<const char> bytes);
    StreamSize finish();

private:
    void flush();
    PaddedPODArray<char> block;
    PaddedPODArray<char> scratch;
    std::array<PaddedPODArray<char>, 2> marks;
    StreamSize size;
};

}
