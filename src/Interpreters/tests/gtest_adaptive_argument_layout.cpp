#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/ColumnNumbers.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>

#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <vector>

using namespace DB;

TEST(AdaptiveArgumentLayout, FixedSlotBytesAboveUInt32)
{
    /// Three groups of `argMax` share the same wide arguments, each ordered by its own column.
    /// Each sharing slot adds 2 GiB plus the ordering value. Only the header is needed.
    constexpr size_t field_bytes = 8 << 20;
    constexpr size_t fields = 256;
    const auto value = DB::make_intrusive<DataTypeFixedString>(field_bytes);
    const auto number = DB::make_intrusive<DataTypeUInt64>();
    Block header;
    header.insert({number, "key"});
    for (size_t i = 0; i < fields; ++i)
        header.insert({value, "value" + std::to_string(i)});

    ColumnNumbersList positions;
    VectorWithMemoryTracking<std::optional<size_t>> slots;
    for (size_t slot = 0; slot < 3; ++slot)
    {
        const size_t ordering = header.columns();
        header.insert({number, "ordering" + std::to_string(slot)});
        for (size_t i = 0; i < fields; ++i)
        {
            positions.push_back({i + 1, ordering});
            slots.push_back(slot);
        }
    }

    const auto layout = AdaptiveArgumentLayout::build(
        header,
        {0},
        positions,
        /*null_map_only_arguments=*/std::vector<UInt8>(header.columns(), 0),
        /*with_multiplicity=*/false,
        /*key_is_fixed_width=*/true,
        slots,
        {});
    ASSERT_EQ(layout->sharing_slots.size(), 2u);
    const StagedRecordSlots record_slots(*layout);
    constexpr size_t slot_bytes = fields * field_bytes + sizeof(UInt64);
    EXPECT_EQ(record_slots.fixedFieldBytes(0b01), slot_bytes);
    EXPECT_EQ(record_slots.fixedFieldBytes(0b11), 2 * slot_bytes);
}
