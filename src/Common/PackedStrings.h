#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>


/// Not constexpr: reaching it in constant evaluation is a compile error.
void packedStringsSizesDoNotAddUpToSizeOfData();

/// A constant table of strings kept in one char array, with offsets instead of pointers.
/// Pointers in constant data are patched at every start of the position-independent binary, which makes their pages
/// private to every process. Build `data` and `sizes` from the same X-macro list:
///     M(NAME) is `#NAME "\0"` for `data`, and `sizeof(#NAME),` for `sizes`.
template <size_t COUNT>
class PackedStrings
{
public:
    template <size_t SIZE>
    consteval PackedStrings(const char (&data_)[SIZE], const std::array<size_t, COUNT> & sizes)
        : data(data_)
    {
        for (size_t i = 0; i < COUNT; ++i)
            offsets[i + 1] = static_cast<uint32_t>(offsets[i] + sizes[i]);
        if (offsets[COUNT] != SIZE - 1)
            packedStringsSizesDoNotAddUpToSizeOfData();
    }

    constexpr std::string_view operator[](size_t i) const { return {data + offsets[i], offsets[i + 1] - offsets[i] - 1}; }

    static constexpr size_t size() { return COUNT; }

private:
    const char * data;
    std::array<uint32_t, COUNT + 1> offsets{};
};
