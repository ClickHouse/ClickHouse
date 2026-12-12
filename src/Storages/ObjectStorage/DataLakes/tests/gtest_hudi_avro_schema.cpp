#include "config.h"

#if USE_AVRO && USE_PARQUET

#include <Storages/ObjectStorage/DataLakes/HudiAvroSchema.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

String columnsOfField(const String & avro_type)
{
    tryRegisterFormats();
    const String schema = R"({"type":"record","name":"t","fields":[{"name":"x","type":)" + avro_type + "}]}";
    return getColumnsOfHudiAvroSchema(schema, "table/", std::nullopt, getContext().context).toNamesAndTypesDescription();
}

}

TEST(HudiAvroSchema, UnionOfOneType)
{
    EXPECT_EQ(columnsOfField(R"(["null","long"])"), "`x` Nullable(Int64)");
    EXPECT_EQ(columnsOfField(R"(["long"])"), "`x` Tuple(member0 Nullable(Int64))");
}

#endif
