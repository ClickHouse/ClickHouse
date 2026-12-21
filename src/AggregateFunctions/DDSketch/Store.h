#pragma once

#include <cmath>
#include <limits>
#include <vector>
#include <base/types.h>
#include <base/arithmeticOverflow.h>

#include <AggregateFunctions/DDSketch/DDSketchEncoding.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/VectorWithMemoryTracking.h>


// We start with 128 bins and grow the number of bins by 128
// each time we need to extend the range of the bins.
// This is done to avoid reallocating the bins vector too often.
constexpr UInt32 CHUNK_SIZE = 128;

namespace DB
{

namespace ErrorCodes
{
extern const int INCORRECT_DATA;
}

class DDSketchDenseStore
{
public:
    static constexpr size_t max_bins_deserialize = 65536;
    static constexpr Int64 max_key_range = 65536;

    Float64 count = 0;
    int min_key = std::numeric_limits<int>::max();
    int max_key = std::numeric_limits<int>::min();
    int offset = 0;
    VectorWithMemoryTracking<Float64> bins;

    explicit DDSketchDenseStore(UInt32 chunk_size_ = CHUNK_SIZE)
        : chunk_size(chunk_size_)
    {
    }

    void copy(DDSketchDenseStore * other)
    {
        bins = other->bins;
        count = other->count;
        min_key = other->min_key;
        max_key = other->max_key;
        offset = other->offset;
    }

    [[nodiscard]] int length() const { return static_cast<int>(bins.size()); }

    void add(int key, Float64 weight)
    {
        int idx = getIndex(key);
        bins[idx] += weight;
        count += weight;
    }

    int keyAtRank(Float64 rank, bool lower)
    {
        Float64 running_ct = 0.0;
        for (size_t i = 0; i < bins.size(); ++i)
        {
            running_ct += bins[i];
            if ((lower && running_ct > rank) || (!lower && running_ct >= rank + 1))
            {
                return static_cast<int>(i) + offset;
            }
        }
        return max_key;
    }

    void merge(DDSketchDenseStore * other)
    {
        if (other->count == 0)
            return;

        if (count == 0)
        {
            copy(other);
            return;
        }

        if (other->min_key < min_key || other->max_key > max_key)
        {
            extendRange(other->min_key, other->max_key);
        }

        for (int key = other->min_key; key <= other->max_key; ++key)
        {
            bins[key - offset] += other->bins[key - other->offset];
        }

        count += other->count;
    }

    /// NOLINTBEGIN(readability-static-accessed-through-instance)

    void serialize(WriteBuffer & buf) const
    {
        // Calculate the size of the dense and sparse encodings to choose the smallest one
        UInt64 num_bins = 0;
        UInt64 num_non_empty_bins = 0;
        if (count != 0)
        {
            num_bins = max_key - min_key + 1;
        }

        size_t sparse_encoding_overhead = 0;
        for (int index = min_key; index <= max_key; ++index)
        {
            if (bins[index - offset] != 0)
            {
                num_non_empty_bins++;
                sparse_encoding_overhead += 2; // 2 bytes for index delta
            }
        }

        size_t dense_encoding_overhead = (num_bins - num_non_empty_bins) * estimatedFloatSize(0.0);

        // Choose the smallest encoding and write to buffer
        if (dense_encoding_overhead <= sparse_encoding_overhead)
        {
            // Write the dense encoding
            writeBinary(enc.BinEncodingContiguousCounts, buf); // Flag for dense encoding
            writeVarUInt(num_bins, buf);
            writeVarInt(min_key, buf);
            writeVarInt(1, buf); // indexDelta in dense encoding
            for (int index = min_key; index <= max_key; ++index)
            {
                writeBinaryLittleEndian(bins[index - offset], buf);
            }
        }
        else
        {
            // Write the sparse encoding
            writeBinary(enc.BinEncodingIndexDeltasAndCounts, buf); // Flag for sparse encoding
            writeVarUInt(num_non_empty_bins, buf);
            int previous_index = 0;
            for (int index = min_key; index <= max_key; ++index)
            {
                Float64 bin_count = bins[index - offset];
                if (bin_count != 0)
                {
                    writeVarInt(index - previous_index, buf);
                    writeBinaryLittleEndian(bin_count, buf);
                    previous_index = index;
                }
            }
        }
    }

    void deserialize(ReadBuffer & buf, Int64 min_valid_key, Int64 max_valid_key)
    {
        count = 0;

        /// Keys/deltas are varint64; keep them in Int64 and only narrow to int once check_key has
        /// accepted the real value. A narrowing read would let a huge key wrap into the valid range
        const auto check_key = [&](Int64 key)
        {
            if (key < min_valid_key || key > max_valid_key)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "DDSketch bin key {} is out of the valid range [{}, {}] for this mapping",
                    key, min_valid_key, max_valid_key);
        };
        const auto advance = [](Int64 & key, Int64 delta)
        {
            if (common::addOverflow(key, delta, key))
                throw Exception(ErrorCodes::INCORRECT_DATA, "DDSketch bin key overflow while decoding");
        };

        UInt8 encoding_mode = 0;
        readBinary(encoding_mode, buf);
        if (encoding_mode == enc.BinEncodingContiguousCounts)
        {
            UInt64 num_bins = 0;
            readVarUInt(num_bins, buf);
            if (num_bins > max_bins_deserialize)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many bins in DDSketch dense store: {}", num_bins);

            Int64 key = 0;
            readVarInt(key, buf);
            Int64 index_delta = 0;
            readVarInt(index_delta, buf);

            for (UInt64 i = 0; i < num_bins; ++i)
            {
                Float64 bin_count = 0;
                readBinaryLittleEndian(bin_count, buf);
                if (!std::isfinite(bin_count) || bin_count < 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid bin count in DDSketch dense store: {}", bin_count);
                if (bin_count > 0)
                {
                    check_key(key);
                    add(static_cast<int>(key), bin_count);
                }
                /// Skip on the last bin
                if (i + 1 < num_bins)
                    advance(key, index_delta);
            }
        }
        else if (encoding_mode == enc.BinEncodingIndexDeltasAndCounts)
        {
            UInt64 num_non_empty_bins = 0;
            readVarUInt(num_non_empty_bins, buf);
            if (num_non_empty_bins > max_bins_deserialize)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many bins in DDSketch sparse store: {}", num_non_empty_bins);

            Int64 key = 0;
            for (UInt64 i = 0; i < num_non_empty_bins; ++i)
            {
                Int64 index_delta = 0;
                readVarInt(index_delta, buf);
                Float64 bin_count = 0;
                readBinaryLittleEndian(bin_count, buf);
                if (!std::isfinite(bin_count) || bin_count < 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid bin count in DDSketch sparse store: {}", bin_count);
                advance(key, index_delta);
                if (bin_count > 0)
                {
                    check_key(key);
                    add(static_cast<int>(key), bin_count);
                }
            }
        }
        else
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid flag for encoding mode");
        }
    }

    /// NOLINTEND(readability-static-accessed-through-instance)

private:
    UInt32 chunk_size;
    DDSketchEncoding enc;

    int getIndex(int key)
    {
        if (key < min_key || key > max_key)
        {
            extendRange(key, key);
        }
        return key - offset;
    }

    [[nodiscard]] UInt32 getNewLength(int new_min_key, int new_max_key) const
    {
        Int64 desired_length = static_cast<Int64>(new_max_key) - static_cast<Int64>(new_min_key) + 1;
        return static_cast<UInt32>(chunk_size * std::ceil(static_cast<Float64>(desired_length) / chunk_size));
    }

    void extendRange(int key, int second_key)
    {
        int new_min_key = std::min({key, min_key});
        int new_max_key = std::max({second_key, max_key});

        Int64 range = static_cast<Int64>(new_max_key) - static_cast<Int64>(new_min_key) + 1;
        if (range > max_key_range)
            throw Exception(ErrorCodes::INCORRECT_DATA, "DDSketch store key range too large: {}", range);

        if (length() == 0)
        {
            bins = VectorWithMemoryTracking<Float64>(getNewLength(new_min_key, new_max_key), 0.0);
            offset = new_min_key;
            adjust(new_min_key, new_max_key);
        }
        else if (new_min_key >= offset && new_max_key < offset + length())
        {
            min_key = new_min_key;
            max_key = new_max_key;
        }
        else
        {
            UInt32 new_length = getNewLength(new_min_key, new_max_key);
            if (new_length > bins.size())
            {
                bins.resize(new_length);
                bins.resize(bins.capacity());
            }
            adjust(new_min_key, new_max_key);
        }
    }

    void adjust(int new_min_key, int new_max_key)
    {
        centerBins(new_min_key, new_max_key);
        min_key = new_min_key;
        max_key = new_max_key;
    }

    void shiftBins(int shift)
    {
        int new_offset = offset - shift;
        if (new_offset > offset)
            std::rotate(bins.begin(), bins.begin() + (new_offset - offset) % bins.size(), bins.end());
        else
            std::rotate(bins.begin(), bins.end() - (offset - new_offset) % bins.size(), bins.end());
        offset = new_offset;
    }

    void centerBins(int new_min_key, int new_max_key)
    {
        int margins = length() - (new_max_key - new_min_key + 1);
        int new_offset = new_min_key - margins / 2;
        shiftBins(offset - new_offset);
    }

    [[nodiscard]] size_t estimatedFloatSize(Float64 value) const
    {
        // Assuming IEEE 754 double-precision binary floating-point format: binary64
        return sizeof(value);
    }
};

}
