#include <gtest/gtest.h>

#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/AdaptiveAggregation/MultiPassTopK/TopKCandidates.h>

namespace DB
{

TEST(MultiPassTopK, ReplicatedStringKeys)
{
    MutableColumnPtr strings = ColumnString::create();
    strings->insertData("one", 3);
    strings->insertData("two", 3);
    strings->insertData("three", 5);
    MutableColumnPtr indexes = ColumnUInt8::create();
    for (UInt64 index : {1uz, 0uz, 1uz, 2uz})
        indexes->insert(index);

    const auto replicated = ColumnReplicated::create(std::move(strings), std::move(indexes));
    const auto full = replicated->convertToFullColumnIfReplicated();

    /// A pass can read a prefix shorter than the dictionary. In both cases its keys
    /// must reach the cells of the full strings in the seed, also in a composite key.
    for (size_t rows : {2uz, 4uz})
    {
        PaddedPODArray<UInt32> expected;
        PaddedPODArray<UInt32> actual;
        TopKCandidates::hashKeys({full.get(), full.get()}, rows, expected);
        TopKCandidates::hashKeys({full.get(), replicated.get()}, rows, actual);
        EXPECT_EQ(expected, actual);
    }
}

}
