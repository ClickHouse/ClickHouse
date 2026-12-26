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
    /// An escaped quote does not end the string. These are the bytes the serializer writes (one backslash,
    /// no TSV escaping inside a container), from
    /// `SELECT tuple(toFloat64(1), concat('a', char(39), ',-0,'))` and the same with `,0,`.
    EXPECT_FALSE(equalUpToZeroSign({"(1,'a\\',-0,')"}, {"(1,'a\\',0,')"}, {"Tuple(Float64, String)"}));
    /// `SELECT [concat('x', char(39), ',-0,'), 'y']`
    EXPECT_FALSE(equalUpToZeroSign({"['x\\',-0,','y']"}, {"['x\\',0,','y']"}, {"Array(String)"}));
    /// `SELECT map(concat('k', char(39), ':-0'), -0.)`: the key is a String, the value a float zero.
    EXPECT_TRUE(equalUpToZeroSign({"{'k\\':-0':-0}"}, {"{'k\\':-0':0}"}, {"Map(String, Float64)"}));
    EXPECT_FALSE(equalUpToZeroSign({"{'k\\':-0':-0}"}, {"{'k\\':0':-0}"}, {"Map(String, Float64)"}));
    /// `SELECT tuple(-0., concat('a', char(92), ',-0'))`: an escaped backslash, then the string goes on.
    EXPECT_TRUE(equalUpToZeroSign({"(-0,'a\\\\,-0')"}, {"(0,'a\\\\,-0')"}, {"Tuple(Float64, String)"}));
    EXPECT_FALSE(equalUpToZeroSign({"(-0,'a\\\\,-0')"}, {"(0,'a\\\\,0')"}, {"Tuple(Float64, String)"}));
    /// `SELECT concat('a', char(39), ',-0'), toFloat64(-0.)`: a top-level String keeps its text.
    EXPECT_TRUE(equalUpToZeroSign({"a\\',-0\t-0"}, {"a\\',-0\t0"}, {"String", "Float64"}));
    EXPECT_FALSE(equalUpToZeroSign({"a\\',-0\t-0"}, {"a\\',0\t-0"}, {"String", "Float64"}));
}

/// A Dynamic, a Variant or an Enum writes a String alternative or a label without quotes:
/// `SELECT CAST('-0', 'Dynamic')` is `-0`. Their columns are compared as they are.
TEST(OracleCompareZeroSign, OpaqueTypesAreNotNormalized)
{
    EXPECT_FALSE(equalUpToZeroSign({"-0"}, {"0"}, {"Dynamic"}));
    EXPECT_FALSE(equalUpToZeroSign({"-0"}, {"0"}, {"Variant(Float64, String)"}));
    EXPECT_FALSE(equalUpToZeroSign({"-0"}, {"0"}, {"Nullable(Variant(Float64, String))"}));
    EXPECT_FALSE(equalUpToZeroSign({"-0"}, {"0"}, {"Enum8('Float64' = 1, '-0' = 2, '0' = 3)"}));
    EXPECT_FALSE(equalUpToZeroSign({"{\"a\":-0}"}, {"{\"a\":0}"}, {"JSON"}));
    /// A name that only contains the name of a float type is not one.
    EXPECT_FALSE(equalUpToZeroSign({"(-0)"}, {"(0)"}, {"Tuple(MyFloat64x String)"}));
    EXPECT_TRUE(equalUpToZeroSign({"-0"}, {"0"}, {"LowCardinality(Nullable(Float32))"}));
    EXPECT_TRUE(equalUpToZeroSign({"[-0]"}, {"[0]"}, {"Array(BFloat16)"}));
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

/// The structural names of `Point` and `Polygon` (see `OracleExec::structuralTypeName`) hold floats.
TEST(OracleCompareZeroSign, PointsAndPolygons)
{
    EXPECT_TRUE(equalUpToZeroSign({"(-0,0)"}, {"(0,0)"}, {"Tuple(Float64, Float64)"}));
    EXPECT_TRUE(equalUpToZeroSign({"[[(-0,1),(1,-0)]]"}, {"[[(0,1),(1,0)]]"}, {"Array(Array(Tuple(Float64, Float64)))"}));
    EXPECT_FALSE(equalUpToZeroSign({"(-1,0)"}, {"(1,0)"}, {"Tuple(Float64, Float64)"}));
}
