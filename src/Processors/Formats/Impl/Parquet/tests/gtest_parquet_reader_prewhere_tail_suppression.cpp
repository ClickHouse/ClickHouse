#include <gtest/gtest.h>
#include <config.h>
#if USE_PARQUET

#include <Processors/Formats/Impl/Parquet/Reader.h>

#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFilterInfo.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>
#include <Storages/SelectQueryInfo.h>

using namespace DB;
using namespace DB::Parquet;

/// `Reader::preparePrewhere` must leave no primitive column scheduled for a decode that nothing can
/// consume. A primitive whose `idx_in_output_block` is past `sample_block` occupies a slot that
/// `applyPrewhere` pops off `RowSubgroup::output` after the last PREWHERE step; if no step claimed
/// that column, the main step still decodes it and `output.at(idx_in_output_block)` throws
/// `std::out_of_range`.
///
/// `04828_parquet_prewhere_hive_partition_column` covers the query that reaches this. These tests
/// pin the scheduling state directly, including the unresolved-index boundary a query cannot build.
///
/// The assertions are one witness plus two anti-over-broadness controls: a claimed PREWHERE input
/// keeps its step index, and a primitive inside `sample_block` stays at 0. Asserting only the
/// witness would also pass if every column were suppressed.
namespace
{

struct Fixture
{
    Block sample_block;
    ReadOptions options;
    FormatFilterInfoPtr filter_info = std::make_shared<FormatFilterInfo>();
    Reader reader;

    /// `a`, `b` are delivered columns; `pw` and `tail` sit past `sample_block`, i.e. in the tail that
    /// `applyPrewhere` drops. PREWHERE claims `pw` only.
    Fixture()
    {
        auto type = DB::make_intrusive<DataTypeUInt64>();
        const std::vector<String> names = {"a", "b", "pw", "tail"};

        for (size_t i = 0; i < names.size(); ++i)
        {
            ColumnWithTypeAndName col(type->createColumn(), type, names[i]);
            if (i < 2)
                sample_block.insert(col);
            reader.extended_sample_block.insert(col);

            Reader::OutputColumnInfo output;
            output.name = names[i];
            output.primitive_start = i;
            output.primitive_end = i + 1;
            output.input_type = type;
            output.output_type = type;
            output.idx_in_output_block = i;
            output.is_primitive = true;
            /// `preparePrewhere` walks `primitive_dependencies` to mark the primitives a step needs.
            output.primitive_dependencies = {i};
            reader.output_columns.push_back(std::move(output));

            Reader::PrimitiveColumnInfo primitive;
            primitive.name = names[i];
            primitive.idx_in_output_block = i;
            primitive.decoded_type = type;
            primitive.output_type = type;
            primitive.levels = {Reader::LevelInfo{.def = 0, .rep = 0, .is_array = true}};
            reader.primitive_columns.push_back(std::move(primitive));

            reader.sample_block_to_output_columns_idx.push_back(i);
        }

        NamesAndTypesList prewhere_inputs;
        prewhere_inputs.emplace_back("pw", type);
        filter_info->prewhere_info = std::make_shared<PrewhereInfo>(ActionsDAG(prewhere_inputs), "pw");

        reader.init(options, sample_block, filter_info);
    }
};

}

TEST(ParquetReaderPrewhere, SuppressesUnclaimedTailColumn)
{
    Fixture f;
    f.reader.preparePrewhere();

    ASSERT_EQ(f.reader.planned_file_steps.steps.size(), 1u);

    /// The witness: nothing claimed `tail`, and its slot is dropped after the last step, so it must
    /// never be scheduled.
    EXPECT_EQ(f.reader.primitive_columns[3].first_step_to_calculate, SIZE_MAX);

    /// `pw` is a PREWHERE input, so its step index must survive untouched.
    EXPECT_EQ(f.reader.primitive_columns[2].first_step_to_calculate, 1u);

    /// `a` and `b` are delivered, so the main step must still decode them.
    EXPECT_EQ(f.reader.primitive_columns[0].first_step_to_calculate, 0u);
    EXPECT_EQ(f.reader.primitive_columns[1].first_step_to_calculate, 0u);
}

/// An unresolved `idx_in_output_block` (defaults to `UINT64_MAX`; only a `chassert` guarantees
/// `SchemaConverter` resolved it) also compares greater than `sample_block->columns()`. Without the
/// upper bound against `extended_sample_block` it would be dropped from the read instead of
/// tripping the assert.
TEST(ParquetReaderPrewhere, KeepsUnresolvedOutputIndexScheduled)
{
    Fixture f;

    Reader::PrimitiveColumnInfo unresolved;
    unresolved.name = "unresolved";
    unresolved.decoded_type = DB::make_intrusive<DataTypeUInt64>();
    unresolved.output_type = unresolved.decoded_type;
    ASSERT_EQ(unresolved.idx_in_output_block, UINT64_MAX);
    f.reader.primitive_columns.push_back(std::move(unresolved));

    f.reader.preparePrewhere();

    EXPECT_EQ(f.reader.primitive_columns[4].first_step_to_calculate, 0u);
}

namespace
{

/// `a < 90 AND b < 10`, filtering, on the fixture's columns.
PrewhereInfoPtr twoConditions()
{
    tryRegisterFunctions();
    const auto type = DB::make_intrusive<DataTypeUInt64>();
    ActionsDAG dag;
    auto compare = [&](const String & column, UInt64 value)
    {
        const auto & constant = dag.addColumn(type->createColumnConst(1, value), type, std::to_string(value));
        return &dag.addFunction(FunctionFactory::instance().get("less", getContext().context), {&dag.addInput(column, type), &constant}, {});
    };
    const ActionsDAG::NodeRawConstPtrs conditions{compare("a", 90), compare("b", 10)};
    dag.addOrReplaceInOutputs(dag.addFunction(FunctionFactory::instance().get("and", getContext().context), conditions, "filter"));
    auto prewhere_info = std::make_shared<PrewhereInfo>(std::move(dag), "filter");
    prewhere_info->need_filter = true;
    return prewhere_info;
}

/// A context with `parquet_adaptive_prewhere_step_order` on.
ContextPtr contextWithAdaptiveStepOrder()
{
    auto context = Context::createCopy(getContext().context);
    context->setSetting("parquet_adaptive_prewhere_step_order", true);
    return context;
}

/// A step measured on 128 granules that passes `rows_passed` of its rows, and all of its granules.
PrewhereStepMeasurement passing(Float64 rows_passed)
{
    PrewhereStepMeasurement step;
    for (size_t i = 0; i < 16; ++i)
        step.addCall(8, 8, 65536, static_cast<UInt64>(rows_passed * 65536), 8000, 65536);
    return step;
}

}

/// The readers of the files that share a `FormatFilterInfo` share one step order, and so its store: the row subgroups of a file
/// choose their order from what any of the files measured.
TEST(ParquetReaderPrewhere, ReadersOfOneFormatFilterInfoShareTheStepOrder)
{
    const auto context = contextWithAdaptiveStepOrder();
    Fixture first;
    first.filter_info->context = context;
    first.filter_info->prewhere_info = twoConditions();
    first.reader.preparePrewhere();
    const auto read_order = first.reader.prewhere_step_order;
    ASSERT_TRUE(read_order);
    auto & store = read_order->getStore();

    Fixture f;
    f.reader.format_filter_info = first.filter_info;
    f.reader.preparePrewhere();
    ASSERT_EQ(f.reader.prewhere_step_order, read_order);

    const auto & planned = f.reader.planned_file_steps;
    ASSERT_EQ(planned.steps.size(), 2u);
    ASSERT_TRUE(planned.steps[0].measured && planned.steps[1].measured);
    const Reader::RowGroup row_group;
    Reader::RowSubgroup row_subgroup;
    row_subgroup.filter.rows_total = 8192;
    row_subgroup.filter.rows_pass = 8192;
    auto choose = [&]
    {
        f.reader.chooseFileSteps(row_subgroup, row_group);
        return row_subgroup.file_steps;
    };
    EXPECT_EQ(choose(), &planned);

    store.add(0, passing(0.95));
    store.add(1, passing(0.01));
    const auto * reordered = choose();
    ASSERT_NE(reordered, &planned);
    ASSERT_EQ(reordered->steps.size(), 2u);
    EXPECT_EQ(reordered->steps[0].actions->getRequiredColumns(), Names{"b"});
    EXPECT_EQ(reordered->first_step_to_calculate[0], 2u);
    EXPECT_EQ(reordered->first_step_to_calculate[1], 1u);
    /// The moved order is on trial: the next row subgroup runs it again, with the same steps.
    EXPECT_EQ(choose(), reordered);

    /// A file that reads `b` not as stored takes no part in the shared step order: its steps are the planned ones, not measured.
    Fixture other;
    other.reader.format_filter_info = first.filter_info;
    other.reader.output_columns[1].is_missing_column = true;
    other.reader.preparePrewhere();
    const auto & other_planned = other.reader.planned_file_steps;
    ASSERT_EQ(other_planned.steps.size(), 2u);
    EXPECT_FALSE(other_planned.steps[0].measured || other_planned.steps[1].measured);
    Reader::RowSubgroup other_row_subgroup;
    other_row_subgroup.filter.rows_total = other_row_subgroup.filter.rows_pass = 8192;
    other.reader.chooseFileSteps(other_row_subgroup, row_group);
    EXPECT_EQ(other_row_subgroup.file_steps, &other_planned);
}

/// A copy of a `FormatFilterInfo` that shares the step order returns the one of the original; a copy that doesn't returns its own.
TEST(ParquetReaderPrewhere, CopyOfFormatFilterInfoSharesTheStepOrder)
{
    const auto context = contextWithAdaptiveStepOrder();
    const auto prewhere_info = twoConditions();
    auto copy = [&] { return std::make_shared<FormatFilterInfo>(nullptr, context, nullptr, nullptr, prewhere_info); };
    const auto original = copy();
    const auto sharing = copy();
    sharing->sharePrewhereStepOrder(*original);

    const auto step_order = original->getPrewhereStepOrder();
    ASSERT_TRUE(step_order);
    EXPECT_EQ(sharing->getPrewhereStepOrder(), step_order);
    EXPECT_NE(copy()->getPrewhereStepOrder(), step_order);
}

/// The moved order is on trial against a planned order measured at no cost, on row subgroups of one granule whose rows pass both
/// conditions. A row subgroup read to its last step adds its call: after 16 of them the moved order has failed the trial, and the
/// planned order runs. One whose row group is no longer processed adds none, and leaves the trial as it is.
TEST(ParquetReaderPrewhere, RowSubgroupWithoutACallOfTheSegmentLeavesTheTrialAsItIs)
{
    const auto context = contextWithAdaptiveStepOrder();
    Fixture f;
    f.filter_info->context = context;
    f.filter_info->prewhere_info = twoConditions();
    f.reader.preparePrewhere();
    const auto & planned = f.reader.planned_file_steps;
    ASSERT_EQ(planned.steps.size(), 2u);
    auto & store = f.reader.prewhere_step_order->getStore();
    store.add(0, passing(0.95));
    store.add(1, passing(0.01));
    store.addSegmentCall(0, planned.plan->segments.at(0).order, {.granules_in = 16, .rows_in = 16 * 8192});

    Reader::RowGroup row_group;
    /// Whether the next row subgroup runs the planned order.
    auto runs_planned = [&](bool need_to_process)
    {
        row_group.need_to_process = need_to_process;
        Reader::RowSubgroup row_subgroup;
        row_subgroup.filter.rows_total = row_subgroup.filter.rows_pass = 8192;
        row_subgroup.output = VectorWithMemoryTracking<Reader::OutputColumnState>(4);
        row_subgroup.output[0].column = row_subgroup.output[1].column = ColumnUInt64::create(8192, 0);
        f.reader.chooseFileSteps(row_subgroup, row_group);
        for (size_t step = 1; step <= 2 && row_subgroup.filter.rows_pass != 0; ++step)
            f.reader.applyPrewhereAndMeasure(row_subgroup, row_group, step);
        return row_subgroup.file_steps == &planned;
    };
    for (size_t i = 0; i < 15; ++i)
        EXPECT_FALSE(runs_planned(true));
    EXPECT_FALSE(runs_planned(false));
    EXPECT_FALSE(runs_planned(true));
    EXPECT_TRUE(runs_planned(true));
}
#endif
