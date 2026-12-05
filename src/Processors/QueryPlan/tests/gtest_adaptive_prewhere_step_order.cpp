#include <gtest/gtest.h>

#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>

#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Storages/SelectQueryInfo.h>

#include <algorithm>
#include <cmath>

using namespace DB;

namespace
{

constexpr UInt64 rows_per_granule = 8192;
constexpr UInt64 granules_per_call = 8;

/// A step measured on `granules` granules, in calls of 8 or fewer: `read` nanoseconds per granule read, `evaluate` nanoseconds per
/// row, passing the share `rows_passed` of its rows and `granules_passed` of its granules.
PrewhereStepMeasurement measured(Float64 read, Float64 evaluate, Float64 rows_passed, Float64 granules_passed, UInt64 granules = 1000)
{
    PrewhereStepMeasurement step;
    for (UInt64 left = granules; left != 0;)
    {
        const UInt64 call_granules = std::min(left, granules_per_call);
        const UInt64 call_rows = call_granules * rows_per_granule;
        step.addCall(
            call_granules, /*granules_out_=*/ 0, call_rows, /*rows_out_=*/ 0,
            /*read_ns_=*/ static_cast<UInt64>(std::llround(read * static_cast<Float64>(call_granules))),
            /*evaluate_ns=*/ static_cast<UInt64>(std::llround(evaluate * static_cast<Float64>(call_rows))));
        left -= call_granules;
    }
    step.rows_out = rows_passed * step.rows_in;
    step.granules_out = granules_passed * step.granules_in;
    step.large_calls_rows_in_calls_passing_none = 0;
    return step;
}

/// A step that reads nothing, measured on calls of `rows_per_call` rows in 8 granules, each evaluated in `fixed + per_row·rows`.
PrewhereStepMeasurement measuredOnCalls(Float64 fixed, Float64 per_row, Float64 rows_passed, const std::vector<UInt64> & rows_per_call)
{
    PrewhereStepMeasurement step;
    for (const UInt64 rows : rows_per_call)
        step.addCall(
            granules_per_call, /*granules_out_=*/ 0, rows, /*rows_out_=*/ 0, /*read_ns_=*/ 0,
            /*evaluate_ns=*/ static_cast<UInt64>(std::llround(fixed + per_row * static_cast<Float64>(rows))));
    step.rows_out = rows_passed * step.rows_in;
    step.granules_out = step.granules_in;
    step.large_calls_rows_in_calls_passing_none = 0;
    return step;
}

/// A step that reads nothing, on 16 calls of `rows_per_call` rows: its cost per row is known only from large calls. It passes
/// `rows_passed` of its rows, and `share_in_calls_passing_none` of them are in calls passing no row.
PrewhereStepMeasurement onCallsOf(UInt64 rows_per_call, Float64 rows_passed, Float64 share_in_calls_passing_none = 0)
{
    auto step = measuredOnCalls(10000, 1, rows_passed, std::vector<UInt64>(16, rows_per_call));
    step.large_calls_rows_in_calls_passing_none = share_in_calls_passing_none * step.large_calls_rows_in;
    return step;
}

constexpr UInt64 large_calls = 65536;
constexpr UInt64 small_calls = 4096;

/// The order of movable steps 0 and 1, keyed 1 and 2, in one segment, reading no columns.
AdaptivePrewhereStepOrder twoMovableSteps(std::shared_ptr<PrewhereStepMeasurementStore> store)
{
    return AdaptivePrewhereStepOrder(
        {{{.condition = 0, .measurement_key = 1}, {.condition = 1, .measurement_key = 2}}}, /*step_starts_=*/ {0, 1}, std::move(store));
}

std::shared_ptr<PrewhereStepMeasurementStore> newStore()
{
    return std::make_shared<PrewhereStepMeasurementStore>();
}

PrewhereStepOrder order(const std::vector<PrewhereStepMeasurement> & steps)
{
    return orderPrewhereSteps(steps);
}

/// PREWHERE conditions on the columns `a`, `b` and `c`, nodes of `dag`.
struct Conditions
{
    ActionsDAG dag;
    const ActionsDAG::Node & a = dag.addInput("a", std::make_shared<DataTypeUInt8>());
    const ActionsDAG::Node & b = dag.addInput("b", std::make_shared<DataTypeUInt64>());
    const ActionsDAG::Node & c = dag.addInput("c", std::make_shared<DataTypeUInt64>());

    Conditions() { tryRegisterFunctions(); }

    /// `function(column, value)`.
    const ActionsDAG::Node * compare(const String & function, const ActionsDAG::Node & column, UInt64 value)
    {
        const auto & constant
            = dag.addColumn(DataTypeUInt64().createColumnConst(1, value), std::make_shared<DataTypeUInt64>(), std::to_string(value));
        return &dag.addFunction(FunctionFactory::instance().get(function, getContext().context), {&column, &constant}, {});
    }

    /// `__applyFilter(filter_id, column)`.
    const ActionsDAG::Node * lookup(const String & filter_id, const ActionsDAG::Node & column)
    {
        const auto id_type = std::make_shared<DataTypeString>();
        const auto & id = dag.addColumn(id_type->createColumnConst(1, filter_id), id_type, filter_id);
        return &dag.addFunction(FunctionFactory::instance().get("__applyFilter", getContext().context), {&id, &column}, {});
    }
};

/// The split of the `and` of `conditions`, nodes of `dag`, made of a copy of `dag` as the reader makes it.
struct Split
{
    PrewhereInfoPtr prewhere_info;
    /// `conditions` in the copy.
    ActionsDAG::NodeRawConstPtrs conditions;
    PrewhereExprInfo prewhere;
    AdaptivePrewhereStepOrder::StepConditions step_conditions;

    Split(const ActionsDAG & dag, const ActionsDAG::NodeRawConstPtrs & conditions_)
    {
        ActionsDAG::NodeMapping copies;
        auto copy = dag.clone(copies);
        for (const auto * condition : conditions_)
            conditions.push_back(copies.at(condition));
        copy.addOrReplaceInOutputs(copy.addFunction(FunctionFactory::instance().get("and", getContext().context), conditions, "filter"));
        prewhere_info = std::make_shared<PrewhereInfo>(std::move(copy), "filter");
        prewhere_info->need_filter = true;
        EXPECT_TRUE(
            tryBuildPrewhereSteps(prewhere_info, ExpressionActionsSettings{}, prewhere, false, false, nullptr, &step_conditions));
    }

    /// The order of the movable steps, as the reader takes it.
    [[nodiscard]] std::optional<AdaptivePrewhereStepOrder> order(std::shared_ptr<PrewhereStepMeasurementStore> store = newStore()) const
    {
        return AdaptivePrewhereStepOrder::forConditions(conditions, step_conditions, {"a", "b", "c"}, std::move(store));
    }

    /// The conditions of each step, by their index in `conditions`.
    [[nodiscard]] std::vector<std::vector<size_t>> steps() const
    {
        std::vector<std::vector<size_t>> indices;
        for (const auto & step : step_conditions)
            indices.emplace_back(step.begin(), step.end());
        return indices;
    }

    /// Splits the conditions again in `order` by `adaptive_step_order`, as the reader does; false if that keeps the planned split.
    bool splitInOrder(const AdaptivePrewhereStepOrder & adaptive_step_order, const VectorWithMemoryTracking<size_t> & order)
    {
        return adaptive_step_order.splitInOrder(prewhere_info, ExpressionActionsSettings{}, conditions, order, prewhere, step_conditions);
    }
};

/// The order the reader takes of the `and` of `conditions`, nodes of `dag`, from the steps the split makes of them.
std::optional<AdaptivePrewhereStepOrder> orderFor(
    const ActionsDAG & dag, const ActionsDAG::NodeRawConstPtrs & conditions, std::shared_ptr<PrewhereStepMeasurementStore> store = newStore())
{
    return Split(dag, conditions).order(std::move(store));
}

/// The measurement key of each of the first `num_conditions` conditions of `order`.
std::vector<std::optional<UInt64>> measurementKeys(const AdaptivePrewhereStepOrder & order, size_t num_conditions)
{
    std::vector<std::optional<UInt64>> keys;
    for (size_t condition = 0; condition < num_conditions; ++condition)
        keys.push_back(
            order.getMeasuredStep(condition, /*chosen_order=*/ {}).transform([](const auto & step) { return step.measurement_key; }));
    return keys;
}

/// The conditions of each step the split makes of the `and` of `conditions`, nodes of `dag`, by their index in `conditions`.
std::vector<std::vector<size_t>> splitIntoSteps(const ActionsDAG & dag, const ActionsDAG::NodeRawConstPtrs & conditions)
{
    return Split(dag, conditions).steps();
}

}

/// `a < 90 AND b < 999 AND a >= 5`: the conditions on `a` apart are steps of other keys, so all three move. Adjacent, they run as
/// one step and move; that step alone has nothing to swap with.
TEST(AdaptivePrewhereStepOrder, ConditionsOnOneColumnApartMove)
{
    Conditions conditions;
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const auto * b_below = conditions.compare("less", conditions.b, 999);
    const auto * a_above = conditions.compare("greaterOrEquals", conditions.a, 5);
    const auto apart = orderFor(conditions.dag, {a_below, b_below, a_above});
    ASSERT_TRUE(apart);
    const auto apart_keys = measurementKeys(*apart, 3);
    EXPECT_TRUE(apart_keys[0] && apart_keys[1] && apart_keys[2]);
    EXPECT_NE(apart_keys[0], apart_keys[2]);
    EXPECT_TRUE(orderFor(conditions.dag, {a_below, a_above, b_below}));
    EXPECT_FALSE(orderFor(conditions.dag, {a_below, a_above}));

    /// `__applyFilter('rf_a', a) AND __applyFilter('rf_cast_a', _CAST(a, 'UInt64')) AND b < 999 AND c < 10`: the split runs the
    /// lookup on the cast apart, as the cast may throw to it, so the two lookups on `a` are steps of other keys, and move too.
    const auto & cast_a = conditions.dag.addCast(conditions.a, std::make_shared<DataTypeUInt64>(), {}, getContext().context);
    const ActionsDAG::NodeRawConstPtrs lookups{
        conditions.lookup("rf_a", conditions.a), conditions.lookup("rf_cast_a", cast_a), b_below,
        conditions.compare("less", conditions.c, 10)};
    const auto order = orderFor(conditions.dag, lookups);
    ASSERT_TRUE(order);
    const auto keys = measurementKeys(*order, 4);
    EXPECT_TRUE(keys[0] && keys[1] && keys[2] && keys[3]);
    EXPECT_NE(keys[0], keys[1]);
    EXPECT_EQ(splitIntoSteps(conditions.dag, lookups).size(), 4);
}

/// `a < 90 AND b < 10 AND c < 10 AND a != rowNumberInBlock()`: the last can't move, and the split would group `a < 90` moved next to
/// it into its step, but `a < 90` moves, before or after it, as the order makes the split start a step at the last.
TEST(AdaptivePrewhereStepOrder, ConditionOnTheColumnOfAnUnmovableNeighborMoves)
{
    Conditions conditions;
    const auto & row_number = conditions.dag.addFunction(FunctionFactory::instance().get("rowNumberInBlock", getContext().context), {}, {});
    const auto * a_not_row_number
        = &conditions.dag.addFunction(FunctionFactory::instance().get("notEquals", getContext().context), {&conditions.a, &row_number}, {});
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const auto * b_below = conditions.compare("less", conditions.b, 10);
    const auto * c_below = conditions.compare("less", conditions.c, 10);

    const auto after = orderFor(conditions.dag, {a_below, b_below, c_below, a_not_row_number});
    ASSERT_TRUE(after);
    const auto after_keys = measurementKeys(*after, 4);
    EXPECT_TRUE(after_keys[0] && after_keys[1] && after_keys[2] && !after_keys[3]);

    const auto before = orderFor(conditions.dag, {a_not_row_number, b_below, c_below, a_below});
    ASSERT_TRUE(before);
    const auto before_keys = measurementKeys(*before, 4);
    EXPECT_TRUE(!before_keys[0] && before_keys[1] && before_keys[2] && before_keys[3]);

    /// `intDiv(100, a) > 1` may throw, so the split runs it apart, on the rows the conditions ahead pass in any order: `a < 90` moves.
    const auto & hundred = conditions.dag.addColumn(DataTypeUInt64().createColumnConst(1, 100), std::make_shared<DataTypeUInt64>(), "100");
    const auto * a_divides = conditions.compare(
        "greater", conditions.dag.addFunction(FunctionFactory::instance().get("intDiv", getContext().context), {&hundred, &conditions.a}, {}), 1);
    const auto divides_after = orderFor(conditions.dag, {a_below, b_below, c_below, a_divides});
    ASSERT_TRUE(divides_after);
    const auto divides_after_keys = measurementKeys(*divides_after, 4);
    EXPECT_TRUE(divides_after_keys[0] && divides_after_keys[1] && divides_after_keys[2] && !divides_after_keys[3]);
}

/// `a < 90` of `a < 90 AND b < 10 AND c < 10 AND a != rowNumberInBlock()` moved behind `c < 10`: the split groups it with the last,
/// unless it starts a step at each planned one, as the split in the order does, which runs the last alone, on the rows the others pass.
TEST(AdaptivePrewhereStepOrder, SplitRunsTheStepAfterASegmentAlone)
{
    Conditions conditions;
    const auto & row_number = conditions.dag.addFunction(FunctionFactory::instance().get("rowNumberInBlock", getContext().context), {}, {});
    const auto * a_not_row_number
        = &conditions.dag.addFunction(FunctionFactory::instance().get("notEquals", getContext().context), {&conditions.a, &row_number}, {});
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const auto * b_below = conditions.compare("less", conditions.b, 10);
    const auto * c_below = conditions.compare("less", conditions.c, 10);

    EXPECT_EQ(splitIntoSteps(conditions.dag, {b_below, c_below, a_below, a_not_row_number}).back(), (std::vector<size_t>{2, 3}));

    Split planned(conditions.dag, {a_below, b_below, c_below, a_not_row_number});
    const auto order = planned.order();
    ASSERT_TRUE(order);
    ASSERT_TRUE(planned.splitInOrder(*order, {1, 2, 0, 3}));
    EXPECT_EQ(planned.steps(), (std::vector<std::vector<size_t>>{{1}, {2}, {0}, {3}}));
}

/// `b < 10 AND a < 90 AND a != rowNumberInBlock()`: the split runs `a < 90` in the step of the last, which can't move, so `a < 90`
/// stays there, and `b < 10` has nothing to swap with. In `a < 90 AND b < 10 AND a != rowNumberInBlock()`, the split runs `a < 90`
/// apart, so it moves.
TEST(AdaptivePrewhereStepOrder, ConditionInTheStepOfAnUnmovableOneStaysAndMovesOtherwise)
{
    Conditions conditions;
    const auto & row_number = conditions.dag.addFunction(FunctionFactory::instance().get("rowNumberInBlock", getContext().context), {}, {});
    const auto * a_not_row_number
        = &conditions.dag.addFunction(FunctionFactory::instance().get("notEquals", getContext().context), {&conditions.a, &row_number}, {});
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const auto * b_below = conditions.compare("less", conditions.b, 10);

    const ActionsDAG::NodeRawConstPtrs grouped{b_below, a_below, a_not_row_number};
    EXPECT_EQ(splitIntoSteps(conditions.dag, grouped), (std::vector<std::vector<size_t>>{{0}, {1, 2}}));
    EXPECT_FALSE(orderFor(conditions.dag, grouped));

    Split apart(conditions.dag, {a_below, b_below, a_not_row_number});
    EXPECT_EQ(apart.steps(), (std::vector<std::vector<size_t>>{{0}, {1}, {2}}));
    const auto order = apart.order();
    ASSERT_TRUE(order);
    const auto keys = measurementKeys(*order, 3);
    EXPECT_TRUE(keys[0] && keys[1] && !keys[2]);
}

/// `__applyFilter('rf_div', intDiv(100, a)) AND b < 10 AND c < 10 AND __applyFilter('rf_cast_a', _CAST(a, 'UInt64')) AND
/// __applyFilter('rf_a', a)`: the first can't move. The split runs the lookup on the cast apart from the conditions ahead, and `rf_a`
/// with it: the two lookups on `a` are one step, which moves whole, so that it keeps its key.
TEST(AdaptivePrewhereStepOrder, StepOfALookupOnACastMovesWhole)
{
    Conditions conditions;
    const auto & hundred = conditions.dag.addColumn(DataTypeUInt64().createColumnConst(1, 100), std::make_shared<DataTypeUInt64>(), "100");
    const auto & divided
        = conditions.dag.addFunction(FunctionFactory::instance().get("intDiv", getContext().context), {&hundred, &conditions.a}, {});
    const auto & cast_a = conditions.dag.addCast(conditions.a, std::make_shared<DataTypeUInt64>(), {}, getContext().context);
    const ActionsDAG::NodeRawConstPtrs all{
        conditions.lookup("rf_div", divided), conditions.compare("less", conditions.b, 10), conditions.compare("less", conditions.c, 10),
        conditions.lookup("rf_cast_a", cast_a), conditions.lookup("rf_a", conditions.a)};
    const auto order = orderFor(conditions.dag, all);
    ASSERT_TRUE(order);
    const auto keys = measurementKeys(*order, 5);
    EXPECT_TRUE(!keys[0] && keys[1] && keys[2] && keys[3]);
    EXPECT_EQ(keys[4], keys[3]);
    EXPECT_EQ(splitIntoSteps(conditions.dag, all).size(), 4);
}

/// `(a < 90 AND b < 20) AS cond_ab AND c < 10 AND b > 5`: the split runs `cond_ab` as a step on `a` and one on `b`, which stay in
/// place. The conditions next to it move, before or after it.
TEST(AdaptivePrewhereStepOrder, AliasOfAnAndStaysInPlaceAndTheConditionsNextToItMove)
{
    Conditions conditions;
    const auto and_function = FunctionFactory::instance().get("and", getContext().context);
    const auto & a_and_b_below = conditions.dag.addFunction(
        and_function, {conditions.compare("less", conditions.a, 90), conditions.compare("less", conditions.b, 20)}, {});
    const auto * cond_ab = &conditions.dag.addAlias(a_and_b_below, "cond_ab");
    const auto * c_below = conditions.compare("less", conditions.c, 10);
    const auto * b_above = conditions.compare("greater", conditions.b, 5);

    const auto after = orderFor(conditions.dag, {cond_ab, c_below, b_above});
    ASSERT_TRUE(after);
    const auto after_keys = measurementKeys(*after, 3);
    EXPECT_TRUE(!after_keys[0] && after_keys[1] && after_keys[2]);

    const auto before = orderFor(conditions.dag, {c_below, b_above, cond_ab});
    ASSERT_TRUE(before);
    const auto before_keys = measurementKeys(*before, 3);
    EXPECT_TRUE(before_keys[0] && before_keys[1] && !before_keys[2]);
}

/// `(a < 90 AND b < 20) AS cond_ab AND c < 10 AND b > 5` beside an unused `rowNumberInBlock()`: the split runs `cond_ab` as one step,
/// as it expands no alias in a DAG with a stateful function. The split in a moved order, of the DAG without the unused function, runs
/// it as two, which aren't the planned steps, so the planned split stays.
TEST(AdaptivePrewhereStepOrder, SplitInAnOrderRunningOtherStepsKeepsThePlannedSplit)
{
    Conditions conditions;
    conditions.dag.addFunction(FunctionFactory::instance().get("rowNumberInBlock", getContext().context), {}, {});
    const auto & a_and_b_below = conditions.dag.addFunction(
        FunctionFactory::instance().get("and", getContext().context),
        {conditions.compare("less", conditions.a, 90), conditions.compare("less", conditions.b, 20)},
        {});
    Split planned(
        conditions.dag,
        {&conditions.dag.addAlias(a_and_b_below, "cond_ab"), conditions.compare("less", conditions.c, 10),
         conditions.compare("greater", conditions.b, 5)});
    const std::vector<std::vector<size_t>> planned_steps{{0}, {1}, {2}};
    EXPECT_EQ(planned.steps(), planned_steps);
    const auto order = planned.order();
    ASSERT_TRUE(order);
    EXPECT_FALSE(planned.splitInOrder(*order, {0, 2, 1}));
    EXPECT_EQ(planned.steps(), planned_steps);
}

/// Both read every granule in either order, so the reads (8000 ns per call each) don't depend on it. A's cost on the half of the rows
/// B removes is 0.5 ns per row, B's on the half A removes half its cost per row: it swaps when B costs under 0.95 ns per row. On the
/// whole pair cost, 16000 + 65536·(1 + 0.5·B's) against 16000 + 65536·(B's + 0.5), the margin would keep the order at 0.9.
TEST(AdaptivePrewhereStepOrder, SwapNeedsFivePercentOfWhatTheOrderChanges)
{
    const auto front = measured(/*read=*/ 1000, /*evaluate=*/ 1, /*rows_passed=*/ 0.5, /*granules_passed=*/ 1);
    EXPECT_EQ(order({front, measured(1000, 0.96, 0.5, 1)}), (PrewhereStepOrder{0, 1}));
    EXPECT_EQ(order({front, measured(1000, 0.955, 0.5, 1)}), (PrewhereStepOrder{0, 1}));
    EXPECT_EQ(order({front, measured(1000, 0.945, 0.5, 1)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({front, measured(1000, 0.9, 0.5, 1)}), (PrewhereStepOrder{1, 0}));
}

TEST(AdaptivePrewhereStepOrder, UnmeasuredStepKeepsPlaceAndNothingCrossesIt)
{
    const auto weak = measured(1000, 1, 0.95, 1);
    const auto selective = measured(1000, 1, 0.01, 0.02);
    const auto unmeasured = measured(1000, 1, 0.01, 0.02, /*granules=*/ 15);
    EXPECT_EQ(order({weak, unmeasured, selective}), (PrewhereStepOrder{0, 1, 2}));
    EXPECT_EQ(order({weak, selective, unmeasured}), (PrewhereStepOrder{1, 0, 2}));
}

/// Without a read cost the rule orders by evaluation cost per rejected row, without an evaluation cost by read cost per rejected
/// granule: 6, 2 and 4 here.
TEST(AdaptivePrewhereStepOrder, OneCostOrdersByItsCostPerRejectedRowOrGranule)
{
    const std::vector without_read{measured(0, 3, 0.5, 1), measured(0, 1, 0.5, 1), measured(0, 2, 0.5, 1)};
    EXPECT_EQ(order(without_read), (PrewhereStepOrder{1, 2, 0}));
    const std::vector without_evaluation{measured(3000, 0, 0.5, 0.5), measured(1000, 0, 0.5, 0.5), measured(2000, 0, 0.5, 0.5)};
    EXPECT_EQ(order(without_evaluation), (PrewhereStepOrder{1, 2, 0}));
}

/// Steps 0, 1 and 3, 4 around a barrier at 2: the most selective step, 4, goes first in its segment only.
TEST(AdaptivePrewhereStepOrder, NoStepCrossesABarrier)
{
    const auto shared = newStore();
    shared->add(0, measured(1000, 1, 0.95, 1));
    shared->add(1, measured(1000, 1, 0.5, 1));
    shared->add(3, measured(1000, 1, 0.9, 1));
    shared->add(4, measured(1000, 1, 0.01, 0.02));

    const AdaptivePrewhereStepOrder order(
        {{{.condition = 0, .measurement_key = 0},
          {.condition = 1, .measurement_key = 1}},
         {{.condition = 3, .measurement_key = 3},
          {.condition = 4, .measurement_key = 4}}},
        /*step_starts_=*/ {0, 1, 2, 3, 4},
        shared);
    EXPECT_EQ(order.chooseOrder(5).order, (VectorWithMemoryTracking<size_t>{1, 0, 2, 4, 3}));
}

/// A rejects 70% of the rows, but in every granule; B rejects 50%, emptying 90% of its granules, which a step behind it doesn't read.
/// Both read at 5 µs per granule and evaluate at 1 ns per row. B goes first: A's cost on what B removes includes reading 90% of the
/// granules, though A rejects more rows.
TEST(AdaptivePrewhereStepOrder, StepEmptyingGranulesGoesFirst)
{
    EXPECT_EQ(order({measured(5000, 1, 0.3, 1), measured(5000, 1, 0.5, 0.1)}), (PrewhereStepOrder{1, 0}));
}

/// 16 cold calls of 65536 rows at 100 ns per row, then 48 warm ones at 1 ns, flushed one by one, each passing half the rows. Without
/// decay, the step costs (16·100 + 48)/64 = 25.75 ns per row; with it, 2.65, and goes ahead of a step of 10 ns per row passing half.
TEST(AdaptivePrewhereStepOrder, MeasurementsDecay)
{
    const auto store = newStore();
    store->add(1, measured(/*read=*/ 0, /*evaluate=*/ 10, /*rows_passed=*/ 0.5, /*granules_passed=*/ 1));
    const auto order = twoMovableSteps(store);
    auto add = [&](Float64 per_row)
    {
        PrewhereStepMeasurement call;
        call.addCall(
            /*granules_in_=*/ 8, /*granules_out_=*/ 8, /*rows_in_=*/ 65536, /*rows_out_=*/ 32768, /*read_ns_=*/ 0,
            /*evaluate_ns=*/ static_cast<UInt64>(per_row * 65536));
        store->add(2, call);
    };
    for (size_t i = 0; i < 16; ++i)
        add(100);
    EXPECT_EQ(order.chooseOrder(2).order, VectorWithMemoryTracking<size_t>{});
    for (size_t i = 0; i < 48; ++i)
        add(1);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
}

/// Parquet's shape: 200 µs per call and 7.6 ns per row, A ahead on 60000 rows, B behind on the 18000 that A leaves, large calls both.
/// B's time per row, 18.7 ns against A's 10.9, counts the fixed cost three times as much per row: it is not compared, and B goes
/// first on the rows it rejects.
TEST(AdaptivePrewhereStepOrder, TimePerRowOverCallsThreeTimesSmallerIsNotCompared)
{
    const auto ahead = measuredOnCalls(200000, 7.6, 0.3, std::vector<UInt64>(16, 60000));
    const auto behind = measuredOnCalls(200000, 7.6, 0.03, std::vector<UInt64>(16, 18000));
    EXPECT_EQ(order({ahead, behind}), (PrewhereStepOrder{1, 0}));
    /// On calls of 40000 rows, the times per row compare: a B of 12 ns per row first adds 17·0.7 ns per row, A first 10.9·0.97.
    const auto dearer_behind = measuredOnCalls(200000, 12, 0.03, std::vector<UInt64>(16, 40000));
    EXPECT_EQ(order({ahead, dearer_behind}), (PrewhereStepOrder{0, 1}));
}

/// Of unknown cost, as of a step on small calls, the step that rejects more than 10% more rows, or passes 10% fewer, goes first.
TEST(AdaptivePrewhereStepOrder, StepOfUnknownCostMovesWhenRejectingClearlyMore)
{
    auto unprobed = [](Float64 rows_passed) { return onCallsOf(small_calls, rows_passed); };
    EXPECT_EQ(order({unprobed(0.5), unprobed(0.1)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({unprobed(0.1), unprobed(0.5)}), (PrewhereStepOrder{0, 1}));
    EXPECT_EQ(order({unprobed(0.5), unprobed(0.47)}), (PrewhereStepOrder{0, 1}));
    /// 0.9998 rejected is not 10% more than 0.97, but 0.0002 passed is far fewer than 0.03.
    EXPECT_EQ(order({unprobed(0.03), unprobed(0.0002)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({unprobed(0.0002), unprobed(0.03)}), (PrewhereStepOrder{0, 1}));
    EXPECT_EQ(order({unprobed(0.9), unprobed(0.5), unprobed(0.1)}), (PrewhereStepOrder{2, 1, 0}));
}

/// Rows in a step's large calls passing no row count again, as the next step is not called on them.
TEST(AdaptivePrewhereStepOrder, RowsInLargeCallsPassingNoRowCountTwice)
{
    /// 0.8 rejected against 0.5 + 0.4 in large calls passing no row.
    EXPECT_EQ(order({onCallsOf(large_calls, 0.5, 0.4), onCallsOf(small_calls, 0.2)}), (PrewhereStepOrder{0, 1}));
    /// Known only behind: 0.4 + 0.2 in large calls passing no row against 0.5.
    EXPECT_EQ(order({onCallsOf(small_calls, 0.5), onCallsOf(large_calls, 0.6, 0.2)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({onCallsOf(small_calls, 0.5), onCallsOf(large_calls, 0.6)}), (PrewhereStepOrder{0, 1}));
}

/// A call passing no row counts its rows toward those in calls passing none only if it is large.
TEST(AdaptivePrewhereStepOrder, OnlyLargeCallsPassingNoRowCount)
{
    PrewhereStepMeasurement step;
    step.addCall(1, 0, small_calls, 0, 0, 0);
    EXPECT_EQ(step.large_calls_rows_in_calls_passing_none, 0.0);
    step.addCall(granules_per_call, 0, large_calls, 0, 0, 0);
    step.addCall(granules_per_call, granules_per_call, large_calls, 1, 0, 0);
    EXPECT_EQ(step.large_calls_rows_in_calls_passing_none, static_cast<Float64>(large_calls));
}

/// A step passing 9% of its rows, 10% of them in large calls passing no row, rejects every row by that count. A step on small calls
/// behind it then compares by the rows passed: passing none, it goes first; passing 8.5%, not 10% fewer, it doesn't.
TEST(AdaptivePrewhereStepOrder, StepOnSmallCallsMovesAheadOfOneRejectingEveryRowByItsCallsPassingNone)
{
    EXPECT_EQ(order({onCallsOf(large_calls, 0.09, 0.1), onCallsOf(small_calls, 0)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({onCallsOf(large_calls, 0.09, 0.1), onCallsOf(small_calls, 0.085)}), (PrewhereStepOrder{0, 1}));
}

namespace
{

/// A store by which step 1 of `twoMovableSteps` goes first: it passes 1% of the rows, step 0 95%.
std::shared_ptr<PrewhereStepMeasurementStore> storeMovingStepOne()
{
    auto store = newStore();
    store->add(1, measured(1000, 1, 0.95, 1, /*granules=*/ 100));
    store->add(2, measured(1000, 1, 0.01, 0.02, /*granules=*/ 100));
    return store;
}

/// Adds the segment of the steps `keys`, in that order, measured on `granules` granules entering it at `ns_per_row`, with an empty
/// call of its first step. That leaves the step's measurements as they are while under the 2^20 rows past which they decay.
void addSegment(PrewhereStepMeasurementStore & store, std::vector<UInt64> keys, Float64 ns_per_row, UInt64 granules = 100)
{
    const auto rows = static_cast<Float64>(granules * rows_per_granule);
    store.add(keys.front(), {}, keys, {.granules_in = static_cast<Float64>(granules), .rows_in = rows, .ns = ns_per_row * rows});
}

}

/// A measured order of the segment's keys that isn't each step once, as when the keys of two steps collide, runs as proposed.
TEST(AdaptivePrewhereStepOrder, MeasuredOrderOfOtherStepsRunsAsProposed)
{
    PrewhereStepMeasurementStore store;
    addSegment(store, {1, 2, 1}, 10);
    EXPECT_EQ(store.chooseOrder(std::vector<UInt64>{1, 2, 1}), (PrewhereStepOrder{0, 1, 2}));
}

/// The moved order, measured 4% cheaper than the planned one the rule proposes, keeps running while it is measured 2% cheaper or
/// even 1% dearer, until it is measured 3% dearer.
TEST(AdaptivePrewhereStepOrder, MeasuredOrderOverrulesTheRuleUntilAnotherIsClearlyCheaper)
{
    const auto store = newStore();
    const auto order = twoMovableSteps(store);
    addSegment(*store, {1, 2}, 10);
    addSegment(*store, {2, 1}, 9.6);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
    /// The order's mean cost: (9.6 + 10) / 2, then (9.6 + 10 + 10.7) / 3, then (9.6 + 10 + 10.7 + 11.1) / 4.
    addSegment(*store, {2, 1}, 10);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
    addSegment(*store, {2, 1}, 10.7);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
    addSegment(*store, {2, 1}, 11.1);
    EXPECT_EQ(order.chooseOrder(2).order, VectorWithMemoryTracking<size_t>{});
}

/// Two readers of the segment with opposite planned orders propose each its own, measured within the margin: the order that ran
/// first keeps running for both.
TEST(AdaptivePrewhereStepOrder, OrderLastRunStaysWhenTheProposalsAlternate)
{
    const auto store = newStore();
    const auto planned = twoMovableSteps(store);
    const AdaptivePrewhereStepOrder reversed(
        {{{.condition = 0, .measurement_key = 2},
          {.condition = 1, .measurement_key = 1}}},
        /*step_starts_=*/ {0, 1},
        store);
    addSegment(*store, {1, 2}, 10);
    addSegment(*store, {2, 1}, 9.8);
    EXPECT_EQ(planned.chooseOrder(2).order, VectorWithMemoryTracking<size_t>{});
    EXPECT_EQ(reversed.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
    EXPECT_EQ(planned.chooseOrder(2).order, VectorWithMemoryTracking<size_t>{});
}

/// An order is measured once it has 16 granules over its adds: two of 8 here. The moved order runs until measured, though it has
/// only one add and the planned order is measured, then keeps running as cheaper.
TEST(AdaptivePrewhereStepOrder, OrderIsMeasuredOverSeveralAdds)
{
    const auto store = storeMovingStepOne();
    const auto order = twoMovableSteps(store);
    addSegment(*store, {1, 2}, 10);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
    addSegment(*store, {2, 1}, 5, 8);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
    addSegment(*store, {2, 1}, 5, 8);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
}

/// The moved order, measured dearer, gives way until the planned one has decayed 16 times since, about 2^23 rows: then it is measured
/// again.
TEST(AdaptivePrewhereStepOrder, OrderMeasuredLongAgoIsMeasuredAgain)
{
    const auto store = storeMovingStepOne();
    const auto order = twoMovableSteps(store);
    addSegment(*store, {1, 2}, 10);
    addSegment(*store, {2, 1}, 12);
    /// 200 granules are past 2^20 rows: each add decays.
    for (size_t decays = 0; decays < 15; ++decays)
        addSegment(*store, {1, 2}, 10, 200);
    EXPECT_EQ(order.chooseOrder(2).order, VectorWithMemoryTracking<size_t>{});
    addSegment(*store, {1, 2}, 10, 200);
    EXPECT_EQ(order.chooseOrder(2).order, (VectorWithMemoryTracking<size_t>{1, 0}));
}

/// Two runtime filters on `a`, one step of the split, and one on `b` behind them that rejects clearly more: it goes ahead of both.
TEST(AdaptivePrewhereStepOrder, NoStepGoesBetweenTheConditionsOfAStep)
{
    Conditions conditions;
    const auto store = newStore();
    const auto order = orderFor(
        conditions.dag,
        {conditions.lookup("a_weak", conditions.a), conditions.lookup("a_selective", conditions.a), conditions.lookup("rf_b", conditions.b)},
        store);
    ASSERT_TRUE(order);
    const auto keys = measurementKeys(*order, 3);
    ASSERT_TRUE(keys[0] && keys[2]);
    EXPECT_EQ(keys[1], keys[0]);
    store->add(*keys[0], onCallsOf(small_calls, 0.5));
    store->add(*keys[2], onCallsOf(small_calls, 0.1));
    EXPECT_EQ(order->chooseOrder(3).order, (VectorWithMemoryTracking<size_t>{2, 0, 1}));
}

/// An alias of a runtime filter lookup, which the split doesn't take for one, beside `a < 90`: the two are one step of one key, whose
/// orders are measured, and the moved order, measured dearer, gives way.
TEST(AdaptivePrewhereStepOrder, StepOfALookupAndAnotherConditionIsMeasured)
{
    Conditions conditions;
    const auto store = newStore();
    const auto order = orderFor(
        conditions.dag,
        {&conditions.dag.addAlias(*conditions.lookup("rf_a", conditions.a), "aliased"), conditions.compare("less", conditions.a, 90),
         conditions.compare("less", conditions.b, 10)},
        store);
    ASSERT_TRUE(order);
    const auto keys = measurementKeys(*order, 3);
    ASSERT_TRUE(keys[0] && keys[2]);
    EXPECT_EQ(keys[1], keys[0]);
    store->add(*keys[0], measured(1000, 1, 0.95, 1, /*granules=*/ 100));
    store->add(*keys[2], measured(1000, 1, 0.01, 0.02, /*granules=*/ 100));
    addSegment(*store, {*keys[0], *keys[2]}, 10);
    addSegment(*store, {*keys[2], *keys[0]}, 10.4);
    EXPECT_EQ(order->chooseOrder(3).order, VectorWithMemoryTracking<size_t>{});
}
