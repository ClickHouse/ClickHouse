#pragma once

#ifndef DB_GROUP_CONCAT_H
#define DB_GROUP_CONCAT_H

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <Core/ServerSettings.h>
#include <Common/ArenaAllocator.h>
#include <Common/SipHash.h>
#include <DataTypes/IDataType.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
struct Settings;

struct GroupConcatData
{
    using Offset = UInt64;
    using Allocator = MixedAlignedArenaAllocator<alignof(Offset), 4096>;
    using Offsets = PODArray<Offset, 32, Allocator>;

    UInt64 data_size = 0;
    UInt64 allocated_size = 0;
    char * data = nullptr;
    Offsets offsets;
    UInt64 num_rows = 0;

    void checkAndUpdateSize(UInt64 add, Arena * arena);
    void insertChar(const char * str, UInt64 str_size, Arena * arena);

    [[nodiscard]] UInt64 getSize(size_t i) const;
    [[nodiscard]] UInt64 getString(size_t i) const;

    /// Without a limit, only whether `num_rows` is nonzero matters. Offsets are not needed.
    template <bool has_limit>
    void insertString(std::string_view str, Arena * arena);
    template <bool has_limit>
    void insert(const IColumn * column, const SerializationPtr & serialization, size_t row_num, Arena * arena);
};

template <bool has_limit>
class GroupConcatImpl final : public IAggregateFunctionDataHelper<GroupConcatData, GroupConcatImpl<has_limit>>
{
    static constexpr auto name = "groupConcat";

    SerializationPtr serialization;
    UInt64 limit;
    const String delimiter;
    const bool is_string;
    const bool is_fixed_string;
    /// Whether the trailing zero bytes of a `FixedString` argument are removed, see `cast_fixed_string_to_string_strip_trailing_zeros`.
    const bool strip_trailing_zeros;

public:
    GroupConcatImpl(
        const DataTypePtr & data_type_, const Array & parameters_, UInt64 limit_, const String & delimiter_, bool strip_trailing_zeros_);

    [[nodiscard]] String getName() const override;
    [[nodiscard]] bool isVersioned() const override { return !has_limit && !delimiter.empty(); }
    [[nodiscard]] DataTypePtr getStateType() const override;
    [[nodiscard]] size_t getVersionFromRevision(size_t revision) const override;

    void updateHash(SipHash & hash) const override { hash.update(strip_trailing_zeros); }

    static const VectorWithMemoryTracking<std::string> & getNameAndAliases()
    {
        static const VectorWithMemoryTracking<std::string> aliases = {"groupConcat", "group_concat", "string_agg"};
        return aliases;
    }

    void add(AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena * arena) const override;
    void addBatchSparseSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr place, const IColumn ** columns, Arena * arena) const override;
    void mergeImpl(AggregateDataPtr place, ConstAggregateDataPtr rhs, Arena * arena) const override;
    void serialize(ConstAggregateDataPtr place, WriteBuffer & buf, std::optional<size_t> version) const override;
    void deserialize(AggregateDataPtr place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override;
    void insertResultInto(AggregateDataPtr place, IColumn & to, Arena * arena) const override;

    [[nodiscard]] bool allocatesMemoryInArena() const override;
};

}

#endif
