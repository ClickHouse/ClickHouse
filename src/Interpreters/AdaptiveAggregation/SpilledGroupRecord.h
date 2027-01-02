#pragma once

#include <cstring>
#include <limits>
#include <string_view>
#include <utility>

#include <base/defines.h>
#include <base/types.h>
#include <Common/Exception.h>
#include <IO/VarInt.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>
#include <Interpreters/Aggregator.h>

/// The records of the groups that go to disk when a producer writes its table (see
/// `Aggregator::spillAdaptiveTable`). The write and the merge both follow the format here.

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int TOO_LARGE_STRING_SIZE;
}

/// The states of a group as its record holds them.
struct SpilledGroupStates
{
    /// The count by which a count-first top-K ranks the group (see `Aggregator::ranks_by_count_state`).
    UInt64 rank = 0;

    /// A hint to deserialize the states in parallel with others in the same merge unit.
    bool large = false;

    /// The serialized states, or just the count as a `VarUInt` for a lone `count`.
    /// For a streamed group the states follow the record in chunks instead.
    std::string_view bytes;

    [[nodiscard]] size_t largeStateBytes() const { return large ? bytes.size() : 0; }
};

/// The states in the record of a group: {lead, [rank,] bytes}. The lead is a staged `UInt`: the size of what
/// follows it, above a low bit that tells whether the states are large. With `with_rank` the record keeps the
/// rank of the group as a `VarUInt`, so a count-first unit ranks the group without reading its states (see
/// `countPartitionGroups`).
struct SpilledGroupStatesField
{
    [[nodiscard]] size_t bytesFor(const SpilledGroupStates & states) const
    {
        const size_t value = lead(states);
        return stagedUIntBytes(value) + (value >> 1);
    }

    void write(char * to, const SpilledGroupStates & states) const
    {
        to = writeStagedUInt(to, lead(states));
        if (with_rank)
            to = writeVarUInt(states.rank, to);
        if (!states.bytes.empty())
            memcpy(to, states.bytes.data(), states.bytes.size());
    }

    [[nodiscard]] SpilledGroupStates read(const char * from, const char * block_end = nullptr) const
    {
        const size_t stored_lead = readStagedUInt(from, block_end);
        checkStagedBytes(from, block_end, stored_lead >> 1);
        const char * const end = from + (stored_lead >> 1);
        SpilledGroupStates states;
        states.large = (stored_lead & 1) != 0;
        if (with_rank)
        {
            const char * const start = from;
            from = readVarUInt(states.rank, from, end - from);

            /// `readVarUInt` stops at the tenth byte. Only the high bit of the rank fits there.
            if (block_end && from - start == VAR_UINT_MAX_SIZE && from[-1] != 1)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid rank in a spilled aggregation group");
        }
        states.bytes = {from, end};
        return states;
    }

    /// The size of the field at `from`.
    static size_t bytes(const char * from)
    {
        const char * pos = from;
        const size_t stored_lead = readStagedUInt(pos);
        return static_cast<size_t>(pos - from) + (stored_lead >> 1);
    }

    const bool with_rank;

private:
    [[nodiscard]] size_t lead(const SpilledGroupStates & states) const
    {
        const size_t size = (with_rank ? getLengthOfVarUInt(states.rank) : 0) + states.bytes.size();
        return (size << 1) | states.large;
    }
};

/// A group on disk starts with the same key-only record as a staged key, followed by its serialized
/// states (see `SpilledGroupStatesField`). The merge can therefore use the same key lookup for both.
template <typename KeyFormat>
struct SpilledGroupRecord
{
    using RecordKey = StagedRecordKey<KeyFormat>;

    const KeyFormat key_record;
    const SpilledGroupStatesField states_field;

    /// The string in `key`, the key of a cell of the table: the whole key, the string beside its fixed-width
    /// keys, or nothing for a fixed-width key. A table can hand out a short string as a view of the integer
    /// that packs it in its cell, so only the bytes of the string may be read.
    static std::string_view keyString(const auto & key)
    {
        if constexpr (is_keys_and_packed_string<RecordKey>)
            return static_cast<std::string_view>(key.str);
        else if constexpr (adaptive_key_stages_bytes<RecordKey>)
            return static_cast<std::string_view>(key);
        else
            return {};
    }

    /// The size of `key`, the key of a cell of the table, as the key formats take it.
    static size_t keySize(const auto & key)
    {
        if constexpr (is_keys_and_packed_string<RecordKey>)
            return sizeof(key.keys) + keyString(key).size();
        else if constexpr (adaptive_key_stages_bytes<RecordKey>)
            return keyString(key).size();
        else
            return sizeof(RecordKey);
    }

    [[nodiscard]] size_t bytesFor(const auto & key, const SpilledGroupStates & states) const
    {
        const size_t key_size = keySize(key);

        /// Bounding the whole key by `UInt32` ensures its variable-length part fits a staged size field.
        if (key_size > std::numeric_limits<UInt32>::max()) [[unlikely]]
            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Cannot spill an aggregation key of {} bytes", key_size);
        return key_record.bytesForKey(key_size, /*count=*/0) + states_field.bytesFor(states);
    }

    /// Writes the group into the space reserved by the caller with `bytesFor`. A numeric cell may be
    /// wider than the key in the record (see `AdaptiveRecordKey`).
    void write(char * record, const auto & key, UInt64 hash, const SpilledGroupStates & states) const
    {
        const size_t key_size = keySize(key);
        char * to = key_record.writeHeader(record, hash, key_size, /*count=*/0);
        if constexpr (adaptive_key_stages_bytes<RecordKey>)
        {
            const std::string_view str = keyString(key);
            if constexpr (is_keys_and_packed_string<RecordKey>)
            {
                const size_t fixed_bytes = key_record.keyBytes(key_size) - str.size();
                memcpy(to, &key.keys, fixed_bytes);
                to += fixed_bytes;
            }
            if (!str.empty())
                memcpy(to, str.data(), str.size());
            to += str.size();
        }
        else
        {
            const auto record_key = static_cast<RecordKey>(key);
            memcpy(to, &record_key, key_record.keyBytes(key_size));
            to += key_record.keyBytes(key_size);
        }
        states_field.write(to, states);
        chassert(bytes(record) == bytesFor(key, states));
    }

    /// Checks the first record in `remaining` and returns the start of the next one. A NULL group
    /// omits the key. A streamed group keeps its states outside the block. Both occupy a block of their own.
    [[nodiscard]] const char * checkedEnd(std::string_view remaining, bool null_group = false, bool streamed = false) const
    {
        chassert(!remaining.empty());
        const char * record = remaining.data();
        const char * end = record + remaining.size();
        const auto group = null_group ? states_field.read(record, end) : states(record, end);
        const char * next = group.bytes.data() + group.bytes.size();
        if (streamed && !group.bytes.empty())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected inline states in a streamed aggregation group");
        if ((streamed || null_group) && next != end)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected data in a single spilled aggregation group");
        return next;
    }

    std::pair<const char *, size_t> key(const char * record) const { return key_record.key(record); }

    [[nodiscard]] SpilledGroupStates states(const char * record, const char * block_end = nullptr) const
    {
        const auto [pos, size] = key_record.key(record, block_end);
        return states_field.read(pos + size, block_end);
    }

    /// A count-first pass reads the number of rows in the group without deserializing its states.
    [[nodiscard]] UInt64 multiplicity(const char * record) const
    {
        chassert(states_field.with_rank);
        return states(record).rank;
    }

    size_t bytes(const char * record, const char * end = nullptr) const
    {
        if (end)
            return static_cast<size_t>(checkedEnd({record, end}) - record);
        const size_t key_bytes = key_record.bytes(record);
        return key_bytes + SpilledGroupStatesField::bytes(record + key_bytes);
    }

    UInt64 routingHash(const char * record, size_t bucket) const
    requires adaptive_key_stages_bytes<RecordKey>
    {
        return key_record.routingHash(record, bucket);
    }

    auto readKey(const char * record, UInt64 routing_hash) const { return key_record.readKey(record, routing_hash); }

    bool hasString(const char * record) const
    requires is_keys_and_packed_string<RecordKey>
    {
        return key_record.hasString(record);
    }
};

/// The writer and both merge passes use the same key layout and optional rank. Selecting the layout
/// here lets methods with the same record format share the merge loops.
template <typename Method>
auto Aggregator::spilledGroupRecordFormat() const
{
    return SpilledGroupRecord{
        stagedKeyRecordFormat<Method, /*with_count=*/false>(adaptive_packed_key_bytes, has_nullable_keys),
        SpilledGroupStatesField{ranks_by_count_state}};
}

}
