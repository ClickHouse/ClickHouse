#include <Interpreters/AdaptiveAggregation/StagedArgumentSources.h>

#include <algorithm>

#include <base/defines.h>
#include <Columns/ColumnSparse.h>
#include <Common/typeid_cast.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveMissBatch.h>
#include <Interpreters/PreparedAggregateInputs.h>

namespace DB
{

StagedArgumentSources::StagedArgumentSources(
    const AdaptiveArgumentLayout & layout, const AdaptiveMissBatch & misses, std::span<const PreparedAggregateArgument> columns)
    : sources(layout.num_positions)
    , value_rows(layout.num_positions)
{
    chassert(!misses.empty());
    /// Two fields can share a row mapping only if they also read the same slot. For example, the
    /// rows selected by `min` and `max` can differ even when both read the same dictionary.
    struct Mapping
    {
        const IColumn * indexes;
        const UInt32 * slot_rows;
        const UInt32 * rows;
    };
    VectorWithMemoryTracking<Mapping> mappings;
    const auto set_source = [&](size_t position, size_t staged_position, const UInt32 * slot_rows)
    {
        const auto & input = columns[position];
        auto & source = sources[staged_position];
        source = {input.column, slot_rows};
        if (!input.indexes)
            return;

        const auto * indexes = input.indexes->getIndexes().get();
        for (const auto & mapping : mappings)
        {
            if (mapping.indexes == indexes && mapping.slot_rows == slot_rows)
            {
                source.rows = mapping.rows;
                return;
            }
        }
        auto & rows = value_rows[staged_position];
        rows.resize(misses.size());
        const ColumnIndexView value_of(*input.indexes);
        for (size_t i = 0; i < misses.size(); ++i)
            rows[i] = static_cast<UInt32>(value_of[slot_rows[i]]);
        source.rows = rows.data();
        mappings.push_back({indexes, slot_rows, source.rows});
    };
    for (const auto & field : layout.fixed_fields)
        set_source(field.position, field.position, misses.slotRows(field.slot));
    for (const auto & field : layout.variable_fields)
        set_source(field.position, field.position, misses.slotRows(field.slot));
    for (const auto & sharing : layout.sharing_slots)
        for (const auto * slot_fields : {&sharing.fixed_fields, &sharing.variable_fields})
            for (const auto & field : *slot_fields)
                set_source(field.position, field.staged_position, misses.slotRows(sharing.slot));

    /// Only the records before `AdaptiveMissBatch::recordsWithSlotRows` may have moved a slot, so only they
    /// can diverge.
    const size_t records = misses.size();
    const size_t records_with_slot_rows = misses.recordsWithSlotRows();
    if (!layout.sharing_slots.empty() && records_with_slot_rows)
    {
        masks.resize_fill(records, 0);
        for (size_t k = 0; k < layout.sharing_slots.size(); ++k)
        {
            const auto & sharing = layout.sharing_slots[k];
            const UInt32 * slot_rows = misses.slotRows(sharing.slot);
            const UInt32 * base_rows = misses.slotRows(sharing.base);
            for (size_t i = 0; i < records_with_slot_rows; ++i)
                masks[i] |= static_cast<StagedSlotMask>(static_cast<UInt32>(slot_rows[i] != base_rows[i]) << k);
        }
    }

    for (const auto & field : layout.fixed_fields)
        readThroughValues(sources[field.position], value_rows[field.position], records, nullptr, 0);
    for (const auto & field : layout.variable_fields)
        readThroughValues(sources[field.position], value_rows[field.position], records, nullptr, 0);
    /// The slot fields of a sharing slot are read for the records that carry them only.
    if (masks.empty())
        return;
    for (size_t k = 0; k < layout.sharing_slots.size(); ++k)
    {
        const auto & sharing = layout.sharing_slots[k];
        const auto bit = static_cast<StagedSlotMask>(1U << k);
        for (const auto * slot_fields : {&sharing.fixed_fields, &sharing.variable_fields})
            for (const auto & field : *slot_fields)
                readThroughValues(sources[field.staged_position], value_rows[field.staged_position], records, masks.data(), bit);
    }
}

void StagedArgumentSources::readThroughValues(
    StagedArgumentSource & source, PaddedPODArray<UInt32> & rows, size_t records, const StagedSlotMask * record_masks, StagedSlotMask bit)
{
    const auto * sparse = typeid_cast<const ColumnSparse *>(source.column);
    if (!sparse)
        return;
    rows.resize(records);
    const auto reads = [&](size_t i) { return !record_masks || (record_masks[i] & bit); };
    /// While the rows of the records ascend, one pass of an iterator along the offsets finds the value of
    /// every record. A row selection may have moved a slot of a record to a later row (see
    /// `AdaptiveMissBatch::moveSlots`), and then each row is looked up in the offsets.
    if (std::is_sorted(source.rows, source.rows + records))
    {
        auto iterator = sparse->getIterator(source.rows[0]);
        for (size_t i = 0; i < records; ++i)
        {
            if (!reads(i))
                continue;
            iterator.advanceToRow(source.rows[i]);
            rows[i] = static_cast<UInt32>(iterator.getValueIndex());
        }
    }
    else
    {
        for (size_t i = 0; i < records; ++i)
            if (reads(i))
                rows[i] = static_cast<UInt32>(sparse->getValueIndex(source.rows[i]));
    }
    source = {&sparse->getValuesColumn(), rows.data()};
}

}
