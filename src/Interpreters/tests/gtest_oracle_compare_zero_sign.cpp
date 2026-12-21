#include <gtest/gtest.h>

#include <Interpreters/QueryOracles/OracleCompare.h>

using namespace DB;

namespace
{

OracleCompare::ColumnTypesProvider typesOf(std::vector<std::string> column_types)
{
    return [types = std::move(column_types)] { return types; };
}

bool equalUpToZeroSign(const Rows & a, const Rows & b, std::vector<std::string> types, ResultShape shape = ResultShape::SortedBag)
{
    return OracleCompare::equalUpToZeroSign(a, b, typesOf(std::move(types)), shape);
}

}

/// `-0` and `0` of a float are one value, at the top level and inside arrays, tuples and maps.
TEST(OracleCompareZeroSign, FloatZerosAreEqual)
{
    EXPECT_TRUE(equalUpToZeroSign({"-0"}, {"0"}, {"Float64"}));
    EXPECT_TRUE(equalUpToZeroSign({"-0\t1"}, {"0\t1"}, {"Float32", "UInt8"}));
    EXPECT_TRUE(equalUpToZeroSign({"1\t-0"}, {"1\t0"}, {"UInt8", "Nullable(Float64)"}));
    EXPECT_TRUE(equalUpToZeroSign({"[-0,1,-0]"}, {"[0,1,0]"}, {"Array(Float64)"}));
    EXPECT_TRUE(equalUpToZeroSign({"(-0,'a')"}, {"(0,'a')"}, {"Tuple(Float64, String)"}));
    EXPECT_TRUE(equalUpToZeroSign({"{'k':-0}"}, {"{'k':0}"}, {"Map(String, Float64)"}));
    /// A set loses the row that only the sign of zero made distinct.
    EXPECT_TRUE(equalUpToZeroSign({"-0", "0"}, {"0"}, {"Float64"}, ResultShape::SortedSet));
}

/// A String is not a number, at the top level or quoted inside a container.
TEST(OracleCompareZeroSign, StringsAreNotNormalized)
{
    EXPECT_FALSE(equalUpToZeroSign({"-0"}, {"0"}, {"String"}));
    EXPECT_FALSE(equalUpToZeroSign({"-0"}, {"0"}, {"LowCardinality(String)"}));
    EXPECT_FALSE(equalUpToZeroSign({"['x,-0,y']"}, {"['x,0,y']"}, {"Array(String)"}));
    EXPECT_FALSE(equalUpToZeroSign({"['-0']"}, {"['0']"}, {"Array(String)"}));
    /// The float of the tuple is a zero either way, its String is not.
    EXPECT_FALSE(equalUpToZeroSign({"(-0,'-0')"}, {"(0,'0')"}, {"Tuple(Float64, String)"}));
    EXPECT_TRUE(equalUpToZeroSign({"(-0,'-0')"}, {"(0,'-0')"}, {"Tuple(Float64, String)"}));
    /// An escaped quote does not end the string: TSV escapes the backslash of `\'` once more.
    EXPECT_FALSE(equalUpToZeroSign({"(-0,'a\\\\',-0')"}, {"(0,'a\\\\',0')"}, {"Tuple(Float64, String)"}));
}

/// Other values keep their sign, and the types are only a filter: without them every column is normalized,
/// still outside quoted strings.
TEST(OracleCompareZeroSign, OtherValuesAndUnknownTypes)
{
    EXPECT_FALSE(equalUpToZeroSign({"-1"}, {"1"}, {"Float64"}));
    EXPECT_FALSE(equalUpToZeroSign({"-0.5"}, {"0.5"}, {"Float64"}));
    EXPECT_FALSE(equalUpToZeroSign({"-0"}, {"0", "0"}, {"Float64"}));
    EXPECT_TRUE(equalUpToZeroSign({"-0"}, {"0"}, {}));
    EXPECT_FALSE(equalUpToZeroSign({"['x,-0,y']"}, {"['x,0,y']"}, {}));
}
