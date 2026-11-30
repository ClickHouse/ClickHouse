#include <Storages/MergeTree/MergeTreeIndexMinMax.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ITokenizer.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>

#include <gtest/gtest.h>

#include <algorithm>


using namespace DB;

namespace
{

bool hasSubstream(const MergeTreeIndexSubstreams & substreams, MergeTreeIndexSubstream::Type type, const String & suffix, const String & extension)
{
    return std::any_of(substreams.begin(), substreams.end(), [&](const auto & s)
    {
        return s.type == type && s.suffix == suffix && s.extension == extension;
    });
}

}

/// `getPotentialSubstreams` is what mark-cache eviction enumerates, so it must cover every
/// substream any index version could have written -- it may not be narrowed to the current
/// index definition, and it must stay I/O-free (it takes neither a part nor a storage).
TEST(MergeTreeIndexPotentialSubstreams, MinMaxCoversLegacyExtension)
{
    IndexDescription description;
    description.name = "mm";
    description.type = "minmax";

    MergeTreeIndexMinMax index(nullptr, description, /*store_null_flag=*/ false);
    MergeTreeIndexMinMax index_with_null_flag(nullptr, description, /*store_null_flag=*/ true);

    /// Writers emit `.idx2` (v2) or, under a setting, `.idx3` (v3), but a part written by an older
    /// version or under another setting holds `.idx` (v1), `.idx2` or `.idx3`, and
    /// `getPhysicalFormat` may return any of them, so all have to be evicted.
    EXPECT_TRUE(hasSubstream(index.getSubstreams(), MergeTreeIndexSubstream::Type::Regular, "", ".idx2"));
    EXPECT_FALSE(hasSubstream(index.getSubstreams(), MergeTreeIndexSubstream::Type::Regular, "", ".idx"));
    EXPECT_TRUE(hasSubstream(index_with_null_flag.getSubstreams(), MergeTreeIndexSubstream::Type::Regular, "", ".idx3"));
    EXPECT_EQ(index_with_null_flag.getSubstreams().size(), 1);

    for (const auto * minmax_index : {&index, &index_with_null_flag})
    {
        const auto potential = minmax_index->getPotentialSubstreams();
        EXPECT_TRUE(hasSubstream(potential, MergeTreeIndexSubstream::Type::Regular, "", ".idx3"));
        EXPECT_TRUE(hasSubstream(potential, MergeTreeIndexSubstream::Type::Regular, "", ".idx2"));
        EXPECT_TRUE(hasSubstream(potential, MergeTreeIndexSubstream::Type::Regular, "", ".idx"));
        EXPECT_EQ(potential.size(), 3);
    }
}

/// `minmax_index_store_null_flag` selects format v3 only for an index on one `Nullable` or `LowCardinality(Nullable)` column.
TEST(MergeTreeIndexPotentialSubstreams, MinMaxNullFlagOnlyForOneNullableColumn)
{
    auto extension = [](const DataTypes & types, bool store_null_flag)
    {
        IndexDescription description;
        description.name = "mm";
        description.type = "minmax";
        for (size_t i = 0; i < types.size(); ++i)
            description.sample_block.insert({types[i]->createColumn(), types[i], "c" + std::to_string(i)});

        MergeTreeSettings settings;
        settings.set("minmax_index_store_null_flag", Field(store_null_flag));
        const auto substreams = minmaxIndexCreator(nullptr, description, settings)->getSubstreams();
        EXPECT_EQ(substreams.size(), 1);
        return substreams.at(0).extension;
    };

    const DataTypePtr plain = std::make_shared<DataTypeUInt64>();
    const DataTypePtr nullable = std::make_shared<DataTypeNullable>(plain);
    const DataTypePtr lc_nullable = std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>()));

    EXPECT_EQ(extension({nullable}, true), ".idx3");
    EXPECT_EQ(extension({lc_nullable}, true), ".idx3");
    EXPECT_EQ(extension({nullable}, false), ".idx2");
    EXPECT_EQ(extension({plain}, true), ".idx2");
    EXPECT_EQ(extension({nullable, plain}, true), ".idx2");
}

TEST(MergeTreeIndexPotentialSubstreams, TextCoversPositionsWhenDefinitionHasNone)
{
    IndexDescription description;
    description.name = "txt";
    description.type = TEXT_INDEX_NAME;
    description.column_names = {"s"};
    description.data_types = {std::make_shared<DataTypeString>()};

    auto expression_list = make_intrusive<ASTExpressionList>();
    expression_list->children.push_back(make_intrusive<ASTIdentifier>("s"));
    description.expression_list_ast = expression_list;
    description.expression = std::make_shared<ExpressionActions>(ActionsDAG());

    /// Positions disabled: the index definition asks for no positions, but a part written under an
    /// earlier definition still holds `.pos` marks, so eviction must still cover them.
    MergeTreeIndexTextParams params;
    params.enable_positions = false;

    MergeTreeIndexText index(nullptr, description, params, nullptr, nullptr);

    EXPECT_FALSE(hasSubstream(index.getSubstreams(), MergeTreeIndexSubstream::Type::TextIndexPositions, ".pos", ".idx"));

    const auto potential = index.getPotentialSubstreams();
    EXPECT_TRUE(hasSubstream(potential, MergeTreeIndexSubstream::Type::TextIndexPositions, ".pos", ".idx"));
    EXPECT_TRUE(hasSubstream(potential, MergeTreeIndexSubstream::Type::Regular, "", ".idx"));
    EXPECT_TRUE(hasSubstream(potential, MergeTreeIndexSubstream::Type::TextIndexDictionary, ".dct", ".idx"));
    EXPECT_TRUE(hasSubstream(potential, MergeTreeIndexSubstream::Type::TextIndexPostings, ".pst", ".idx"));
    EXPECT_EQ(potential.size(), 4);
}
