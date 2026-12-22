#include <gtest/gtest.h>

#include <Interpreters/QueryOracles/OracleExec.h>

using namespace DB;

/// The signed-zero comparison of the oracles decides by the name of a type whether its text can show a float `-0`:
/// a custom name stands for the types it is made of.
TEST(OracleStructuralTypeName, CustomNamesAreUnwrapped)
{
    EXPECT_EQ(OracleExec::structuralTypeName("Point"), "Tuple(Float64, Float64)");
    EXPECT_EQ(OracleExec::structuralTypeName("Ring"), "Array(Tuple(Float64, Float64))");
    EXPECT_EQ(OracleExec::structuralTypeName("Polygon"), "Array(Array(Tuple(Float64, Float64)))");
    EXPECT_EQ(OracleExec::structuralTypeName("MultiPolygon"), "Array(Array(Array(Tuple(Float64, Float64))))");
    EXPECT_EQ(OracleExec::structuralTypeName("Map(String, Array(Point))"), "Map(String, Array(Tuple(Float64, Float64)))");
    EXPECT_EQ(OracleExec::structuralTypeName("Nullable(Float32)"), "Nullable(Float32)");
    EXPECT_EQ(OracleExec::structuralTypeName("LowCardinality(Nullable(String))"), "LowCardinality(Nullable(String))");
    /// The names of the elements of a tuple do not matter, and are dropped.
    EXPECT_EQ(OracleExec::structuralTypeName("Tuple(Float64x Float64, b String)"), "Tuple(Float64, String)");
    EXPECT_EQ(OracleExec::structuralTypeName("not a type"), "not a type");
}
