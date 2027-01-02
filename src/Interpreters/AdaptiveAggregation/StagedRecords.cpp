#include <Interpreters/AdaptiveAggregation/StagedRecords.h>

#include <algorithm>
#include <bit>

#include <Columns/ColumnNullable.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>

namespace DB
{

namespace
{

/// The type of the argument at `position` as the producers stage it: without `LowCardinality`, or `Nullable(UInt8)`
/// at the `null_map_only_arguments` positions.
DataTypePtr stagedType(const Block & header, const std::vector<UInt8> & null_map_only_arguments, size_t position)
{
    if (null_map_only_arguments[position])
        return makeNullable(make_intrusive<DataTypeUInt8>());
    return recursiveRemoveLowCardinality(header.getByPosition(position).type);
}

/// The sets of a row selection that keeps a row per ordering group, its slots (see `AdaptiveArgumentLayout`):
/// the arguments of an aggregate come from one row of the record, so every aggregate that is not compared
/// links its arguments, and the aggregate of an ordering group links them to its slot as well. A set's base,
/// whose row the fields of its columns hold, is its lowest slot, and a set that no slot reads has none. A
/// column that every row of a record repeats, the single non-float numeric key's or a compared aggregate's, has
/// the same value in every row, so it links nothing. For example, under `argMax(x, t), argMin(x, t), max(u), any(v)`
/// slots 0 and 1 form a set with `x` and `t`, slot 2 one with `u`, and `v` a set of its own.
class ArgumentSets
{
public:
    ArgumentSets(
        const ColumnNumbersList & aggregates_positions,
        std::span<const std::optional<size_t>> aggregate_slots,
        std::span<const size_t> compared_aggregates,
        std::optional<size_t> key_position)
    {
        for (const auto & positions : aggregates_positions)
            for (const auto position : positions)
                positions_end = std::max(positions_end, position + 1);
        for (const auto & slot : aggregate_slots)
            if (slot)
                slots = std::max(slots, *slot + 1);
        repeated.resize(positions_end);
        const auto compared = [&](size_t aggregate) { return std::ranges::find(compared_aggregates, aggregate) != compared_aggregates.end(); };
        for (size_t i = 0; i < aggregates_positions.size(); ++i)
            for (const auto position : aggregates_positions[i])
                repeated[position] |= position == key_position || compared(i);

        /// The nodes of the sets are the positions, and after them the slots.
        parents.resize(positions_end + slots);
        for (size_t node = 0; node < parents.size(); ++node)
            parents[node] = node;
        for (size_t i = 0; i < aggregates_positions.size(); ++i)
        {
            if (compared(i))
                continue;
            std::optional<size_t> linked;
            if (!aggregate_slots.empty() && aggregate_slots[i])
                linked = positions_end + *aggregate_slots[i];
            for (const auto position : aggregates_positions[i])
            {
                if (repeated[position])
                    continue;
                if (linked)
                    parents[find(position)] = find(*linked);
                else
                    linked = position;
            }
        }

        /// The slots ascend, so the first slot found in a set is its base.
        bases.resize(parents.size());
        for (size_t slot = 0; slot < slots; ++slot)
        {
            auto & base = bases[find(positions_end + slot)];
            if (!base)
                base = slot;
        }
    }

    /// One past the highest position that an aggregate reads, and the number of slots.
    [[nodiscard]] size_t positionsEnd() const { return positions_end; }
    [[nodiscard]] size_t slotCount() const { return slots; }

    /// Whether every row of a record has the same value at `position`.
    [[nodiscard]] bool repeats(size_t position) const { return repeated[position]; }

    /// The base of the set of slot `slot`: `slot` itself when no lower slot shares a column with it.
    [[nodiscard]] size_t baseOf(size_t slot) { return *bases[find(positions_end + slot)]; }

    /// The slot whose row the field of `position` holds: the base of its set, or the first slot, whose row is
    /// the record's source row, for a column that no slot reads.
    [[nodiscard]] size_t fieldSlot(size_t position) { return bases[find(position)].value_or(0); }

private:
    /// The root of the set of `node`, halving the paths to it.
    size_t find(size_t node)
    {
        while (parents[node] != node)
        {
            parents[node] = parents[parents[node]];
            node = parents[node];
        }
        return node;
    }

    size_t positions_end = 0;
    size_t slots = 0;
    VectorWithMemoryTracking<UInt8> repeated;
    VectorWithMemoryTracking<size_t> parents;
    /// The base of each set, at its root.
    VectorWithMemoryTracking<std::optional<size_t>> bases;
};

/// Adds the sharing slots of `sets` to `layout` in slot order, each with its slot fields and its slot
/// aggregates (see `AdaptiveArgumentLayout::SharingSlot`). A slot field takes the next staged position, past
/// the header's positions. `fixed_sizes` gives the size of the fixed field of each position that has one,
/// which its slot fields take.
void addSharingSlots(
    AdaptiveArgumentLayout & layout,
    const Block & header,
    const std::vector<UInt8> & null_map_only_arguments,
    const ColumnNumbersList & aggregates_positions,
    std::span<const std::optional<size_t>> aggregate_slots,
    ArgumentSets & sets,
    std::span<const std::optional<size_t>> fixed_sizes)
{
    /// The staged position of the slot field of each position, in the sharing slot being added.
    VectorWithMemoryTracking<std::optional<size_t>> staged_position_of(sets.positionsEnd());
    for (size_t slot = 0; slot < sets.slotCount(); ++slot)
    {
        const size_t base = sets.baseOf(slot);
        if (base == slot)
            continue;
        AdaptiveArgumentLayout::SharingSlot sharing{.slot = slot, .base = base};
        std::ranges::fill(staged_position_of, std::nullopt);
        for (size_t i = 0; i < aggregates_positions.size(); ++i)
        {
            if (aggregate_slots[i] != slot)
                continue;
            ColumnNumbers positions;
            bool reads_slot_fields = false;
            for (const auto position : aggregates_positions[i])
            {
                if (sets.repeats(position))
                {
                    positions.push_back(position);
                    continue;
                }
                reads_slot_fields = true;
                auto & staged_position = staged_position_of[position];
                if (!staged_position)
                {
                    staged_position = layout.num_positions;
                    ++layout.num_positions;
                    auto type = stagedType(header, null_map_only_arguments, position);
                    if (const auto & size = fixed_sizes[position])
                    {
                        sharing.fixed_fields.push_back(
                            {.position = position,
                             .staged_position = *staged_position,
                             .type = std::move(type),
                             .offset = sharing.fixed_bytes,
                             .size = *size});
                        sharing.fixed_bytes += *size;
                    }
                    else
                        sharing.variable_fields.push_back({.position = position, .staged_position = *staged_position, .type = std::move(type)});
                }
                positions.push_back(*staged_position);
            }
            if (reads_slot_fields)
                sharing.aggregates.push_back({.aggregate = i, .positions = std::move(positions)});
        }
        layout.sharing_slots.push_back(std::move(sharing));
    }
}

/// Fills the tables of `layout` over the masks of its sharing slots (see
/// `AdaptiveArgumentLayout::fixed_slot_bytes_of_mask`): a mask takes what its lowest slot takes and what the
/// rest of it takes.
void fillMaskTables(AdaptiveArgumentLayout & layout)
{
    /// Slot 0 is a base, so the bound of `AdaptiveArgumentLayout::build` on the slots leaves a bit of the
    /// divergence byte for each sharing slot.
    chassert(layout.sharing_slots.size() <= staged_max_sharing_slots);
    const size_t masks = size_t{1} << layout.sharing_slots.size();
    layout.fixed_slot_bytes_of_mask.assign(masks, 0);
    layout.variable_slot_values_of_mask.assign(masks, 0);
    for (size_t mask = 1; mask < masks; ++mask)
    {
        const auto & lowest = layout.sharing_slots[static_cast<size_t>(std::countr_zero(mask))];
        const size_t rest = mask & (mask - 1);
        layout.fixed_slot_bytes_of_mask[mask] = layout.fixed_slot_bytes_of_mask[rest] + lowest.fixed_bytes;
        layout.variable_slot_values_of_mask[mask] = layout.variable_slot_values_of_mask[rest] + lowest.variable_fields.size();
    }
}

}

std::unique_ptr<const AdaptiveArgumentLayout> AdaptiveArgumentLayout::build(
    const Block & header,
    const ColumnNumbers & keys_positions,
    const ColumnNumbersList & aggregates_positions,
    const std::vector<UInt8> & null_map_only_arguments,
    bool with_multiplicity,
    bool key_is_fixed_width,
    std::span<const std::optional<size_t>> aggregate_slots,
    std::span<const size_t> compared_aggregates)
{
    auto layout = std::make_unique<AdaptiveArgumentLayout>();
    /// Every row of a record has the value of a single numeric key, unless it is a float: `-0.` and `0.` are one
    /// key, stored as `0.`. When the records store the key as a fixed-width value, it holds the argument's exact
    /// bytes. Other key layouts may pack several fields or null markers, so their arguments need separate storage.
    std::optional<size_t> key_position;
    if (keys_positions.size() == 1)
    {
        const auto key_type = stagedType(header, null_map_only_arguments, keys_positions.front());
        if (key_type->isValueRepresentedByNumber() && !isFloat(key_type))
            key_position = keys_positions.front();
    }
    ArgumentSets sets(aggregates_positions, aggregate_slots, compared_aggregates, key_position);
    layout->num_positions = sets.positionsEnd();

    VectorWithMemoryTracking<UInt8> staged(sets.positionsEnd());
    /// The size of the fixed field of each position that has one (see `addSharingSlots`).
    VectorWithMemoryTracking<std::optional<size_t>> fixed_sizes(sets.positionsEnd());
    for (const auto & positions : aggregates_positions)
        for (const auto position : positions)
        {
            if (staged[position])
                continue;
            staged[position] = 1;

            auto type = stagedType(header, null_map_only_arguments, position);
            const auto column = type->createColumn();
            const IColumn * values = column.get();
            if (const auto * nullable = typeid_cast<const ColumnNullable *>(values))
                values = &nullable->getNestedColumn();

            if (values->isFixedAndContiguous())
            {
                if (key_is_fixed_width && position == key_position)
                {
                    layout->key_field = AdaptiveArgumentLayout::Field{.position = position, .type = std::move(type), .slot = 0};
                    continue;
                }
                const size_t size = column->sizeOfValueIfFixed();
                fixed_sizes[position] = size;
                layout->fixed_fields.push_back(
                    {.position = position, .type = std::move(type), .offset = layout->fixed_bytes, .size = size, .slot = sets.fieldSlot(position)});
                layout->fixed_bytes += size;
            }
            else
                layout->variable_fields.push_back({.position = position, .type = std::move(type), .slot = sets.fieldSlot(position)});
        }

    addSharingSlots(*layout, header, null_map_only_arguments, aggregates_positions, aggregate_slots, sets, fixed_sizes);
    fillMaskTables(*layout);

    layout->variable_fields_are_strings = std::ranges::all_of(layout->variable_fields, isStagedString, &Field::type)
        && std::ranges::all_of(
            layout->sharing_slots,
            [](const SharingSlot & sharing) { return std::ranges::all_of(sharing.variable_fields, isStagedString, &SlotField::type); });
    if (with_multiplicity)
    {
        layout->multiplicity_offset = layout->fixed_bytes;
        layout->fixed_bytes += sizeof(UInt8);
    }
    if (!layout->sharing_slots.empty())
    {
        layout->divergence_offset = layout->fixed_bytes;
        layout->fixed_bytes += sizeof(UInt8);
    }
    return layout;
}

StagedVariableArgumentsWriter::StagedVariableArgumentsWriter(
    const AdaptiveArgumentLayout & layout, std::span<const StagedArgumentSource> arguments)
    : argument_values(layout.variable_fields.size())
{
    /// The values of a record that carries the slot fields of every sharing slot.
    const size_t values = argument_values + layout.variable_slot_values_of_mask.back();
    sources.reserve(values);
    string_columns.reserve(values);
    serialized_in_scratch.resize(values);
    for (const auto & field : layout.variable_fields)
        addSource(arguments[field.position], isStagedString(field.type));
    slot_values.reserve(layout.sharing_slots.size());
    for (const auto & sharing : layout.sharing_slots)
    {
        const size_t begin = sources.size();
        for (const auto & field : sharing.variable_fields)
            addSource(arguments[field.staged_position], isStagedString(field.type));
        slot_values.emplace_back(begin, sources.size());
    }
}

void StagedVariableArgumentsWriter::addSource(const StagedArgumentSource & source, bool staged_string)
{
    sources.push_back(source);
    string_columns.push_back(staged_string ? &assert_cast<const ColumnString &>(*source.column) : nullptr);
}

StagedVariableArgumentsReader::StagedVariableArgumentsReader(const AdaptiveArgumentLayout & layout, size_t records)
    : argument_columns(layout.variable_fields.size())
{
    /// The columns of the variable fields and of the variable slot fields of every sharing slot.
    const size_t total_columns = argument_columns + layout.variable_slot_values_of_mask.back();
    columns.reserve(total_columns);
    positions.reserve(total_columns);
    string_columns.reserve(total_columns);
    for (const auto & field : layout.variable_fields)
        addColumn(field.position, field.type, isStagedString(field.type), records);
    slot_columns.reserve(layout.sharing_slots.size());
    for (const auto & sharing : layout.sharing_slots)
    {
        const size_t begin = columns.size();
        for (const auto & field : sharing.variable_fields)
            addColumn(field.staged_position, field.type, isStagedString(field.type), 0);
        slot_columns.emplace_back(begin, columns.size());
    }
}

void StagedVariableArgumentsReader::addColumn(size_t position, const DataTypePtr & type, bool staged_string, size_t rows)
{
    auto column = type->createColumn();
    column->reserve(rows);
    string_columns.push_back(staged_string ? &assert_cast<ColumnString &>(*column) : nullptr);
    columns.push_back(std::move(column));
    positions.push_back(position);
}

void StagedVariableArgumentsReader::releaseInto(Columns & arguments)
{
    for (size_t j = 0; j < columns.size(); ++j)
        arguments[positions[j]] = std::move(columns[j]);
}

}
