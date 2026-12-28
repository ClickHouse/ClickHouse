#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnsNumber.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionTopKFilter.h>
#include <Functions/IFunction.h>
#include <Processors/TopKThresholdTracker.h>

#include <gtest/gtest.h>

namespace DB
{

TEST(TopKFilter, ReplicatedStrings)
{
    getContext();
    tryRegisterFunctions();

    for (bool nullable : {false, true})
    {
        DataTypePtr type = make_intrusive<DataTypeString>();
        if (nullable)
            type = makeNullable(type);
        auto values = type->createColumn();
        values->insert("Rome");
        values->insert("London");
        values->insert("Berlin");
        values->insertDefault();
        const ColumnPtr dictionary = std::move(values);

        auto tracker = createTopKThresholdTracker(SortColumnDescription("city"), *type);
        tracker->testAndSet("London");
        auto drop_ties = std::make_shared<std::atomic<bool>>(false);
        auto filter = createInternalFunctionTopKFilterResolver(tracker, drop_ties)->build({{nullptr, type, "city"}});
        auto check = [&](std::initializer_list<UInt8> positions, const PaddedPODArray<UInt8> & expected)
        {
            auto indexes = ColumnUInt8::create();
            indexes->getData().assign(positions.begin(), positions.end());
            const auto column = ColumnReplicated::create(dictionary, std::move(indexes));
            auto mask = filter->execute({{column, type, "city"}}, filter->getResultType(), column->size(), false);
            ASSERT_EQ(mask->size(), expected.size());
            for (size_t row = 0; row < expected.size(); ++row)
                EXPECT_EQ(mask->getUInt(row), expected[row]);
        };

        /// London is one of four stored values but three of five rows. A majority of ties makes
        /// the filter keep only strings that sort strictly before London, including in later blocks.
        check({1, 2, 1, 0, 1}, {0, 1, 0, 0, 0});
        EXPECT_TRUE(drop_ties->load());

        /// With fewer rows than stored values, compare only the referenced positions. The empty
        /// string sorts before London and `NULL` sorts last.
        check({1, 3, 2}, {0, static_cast<UInt8>(!nullable), 1});
    }
}

}
