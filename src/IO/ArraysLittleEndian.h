#pragma once

#include <algorithm>
#include <bit>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Common/transformEndianness.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
}

/// Write and read an array of numbers whose elements are little-endian in the stream, whatever the byte order
/// of the platform is. For what is stored or sent to other servers, such as the states of aggregate functions.

template <typename T>
void writeArrayLittleEndian(const T * data, size_t size, WriteBuffer & buf)
{
    if constexpr (std::endian::native == std::endian::little)
    {
        buf.write(reinterpret_cast<const char *>(data), size * sizeof(T));
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
            writeBinaryLittleEndian(data[i], buf);
    }
}

template <typename T>
void readArrayLittleEndian(T * data, size_t size, ReadBuffer & buf)
{
    buf.readStrict(reinterpret_cast<char *>(data), size * sizeof(T));

    if constexpr (std::endian::native != std::endian::little)
    {
        for (size_t i = 0; i < size; ++i)
            transformEndianness<std::endian::native, std::endian::little>(data[i]);
    }
}

/// Reads `size` numbers into a `PODArray`, growing it only by what the buffer already holds, so a declared size alone
/// allocates nothing. The allocator must free superseded blocks, as `MixedAlignedArenaAllocator` does at these sizes.
template <typename Array, typename... TAllocatorParams>
void readArrayLittleEndianGrowing(Array & array, size_t size, ReadBuffer & buf, TAllocatorParams &&... allocator_params)
{
    using Element = typename Array::value_type;

    array.clear();
    while (array.size() < size)
    {
        if (buf.eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "Cannot read all data. Elements read: {}. Elements expected: {}.", array.size(), size);

        const size_t done = array.size();
        const size_t batch = std::min(size - done, std::max<size_t>(1, buf.available() / sizeof(Element)));
        array.resize(done + batch, allocator_params...);
        readArrayLittleEndian(array.data() + done, batch, buf);
    }
}

/// A vector of numbers in the layout of `writeVectorBinary` and `readVectorBinary` (the number of elements as
/// a variable-length integer, then the elements), with the elements little-endian on every platform.

template <StdVector V>
void writeVectorLittleEndian(const V & v, WriteBuffer & buf)
{
    writeVarUInt(v.size(), buf);
    writeArrayLittleEndian(v.data(), v.size(), buf);
}

template <StdVector V>
void readVectorLittleEndian(V & v, ReadBuffer & buf, size_t max_size)
{
    readVectorBinary(v, buf, max_size);

    if constexpr (std::endian::native != std::endian::little)
    {
        for (auto & element : v)
            transformEndianness<std::endian::native, std::endian::little>(element);
    }
}

}
