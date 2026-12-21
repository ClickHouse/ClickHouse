#include "config.h"

#if USE_AVRO

#include <gtest/gtest.h>

#include <Databases/DataLake/Common.h>
#include <Common/Exception.h>

using namespace DataLake;

namespace DB::ErrorCodes
{
    extern const int TOO_DEEP_RECURSION;
}

/// Glue returns type string as is, so its nesting depth is not bounded by ClickHouse.
TEST(GlueSchemaColumns, DeeplyNestedTypeThrows)
{
    const size_t depth = 500000;

    std::string glue_type;
    for (size_t i = 0; i < depth; ++i)
        glue_type += "array<";
    glue_type += "int";
    glue_type.append(depth, '>');

    try
    {
        getType(glue_type, /*nullable=*/true);
        FAIL() << "expected TOO_DEEP_RECURSION";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(e.code(), DB::ErrorCodes::TOO_DEEP_RECURSION);
    }
}

#endif
