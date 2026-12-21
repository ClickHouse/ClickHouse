#include <gtest/gtest.h>

#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>

#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeFactory.h>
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

/// Two steps of the same cost: one passes 95% of its rows, the other 1%, emptying 98% of its granules. The model moves the second
/// ahead of the first.
const PrewhereStepMeasurement weak = measured(1000, 1, 0.95, 1);
const PrewhereStepMeasurement selective = measured(1000, 1, 0.01, 0.02);

/// A step with no read time, measured on 16 calls of `rows_per_call` rows, 8 granules each. A call takes
/// `fixed + per_row · rows_per_call` ns to evaluate, and the step passes `rows_passed` of its rows.
PrewhereStepMeasurement measuredOnCalls(Float64 fixed, Float64 per_row, Float64 rows_passed, UInt64 rows_per_call)
{
    PrewhereStepMeasurement step;
    for (size_t i = 0; i < 16; ++i)
        step.addCall(
            granules_per_call, /*granules_out_=*/ 0, rows_per_call, /*rows_out_=*/ 0, /*read_ns_=*/ 0,
            /*evaluate_ns=*/ static_cast<UInt64>(std::llround(fixed + per_row * static_cast<Float64>(rows_per_call))));
    step.rows_out = rows_passed * step.rows_in;
    step.granules_out = step.granules_in;
    step.large_calls_rows_in_calls_passing_none = 0;
    return step;
}

/// A step with no read time, measured on 16 calls of `rows_per_call` rows. It passes `rows_passed` of its rows;
/// `share_in_calls_passing_none` of its rows are in calls that pass no row.
PrewhereStepMeasurement onCallsOf(UInt64 rows_per_call, Float64 rows_passed, Float64 share_in_calls_passing_none = 0)
{
    auto step = measuredOnCalls(10000, 1, rows_passed, rows_per_call);
    step.large_calls_rows_in_calls_passing_none = share_in_calls_passing_none * step.large_calls_rows_in;
    return step;
}

/// Rows per call. A step on `large_calls` has a known cost per row; one on `small_calls` doesn't.
constexpr UInt64 large_calls = 65536;
constexpr UInt64 small_calls = 4096;

PrewhereStepOrder order(const std::vector<PrewhereStepMeasurement> & steps)
{
    return orderPrewhereSteps(steps);
}

/// PREWHERE conditions on the columns `a`, `b` and `c`, nodes of `dag`.
struct Conditions
{
    ActionsDAG dag;
    const ActionsDAG::Node & a = dag.addInput("a", make_intrusive<DataTypeUInt8>());
    const ActionsDAG::Node & b = dag.addInput("b", make_intrusive<DataTypeUInt64>());
    const ActionsDAG::Node & c = dag.addInput("c", make_intrusive<DataTypeUInt64>());

    Conditions() { tryRegisterFunctions(); }

    const ActionsDAG::Node * function(const String & name, ActionsDAG::NodeRawConstPtrs arguments)
    {
        return &dag.addFunction(FunctionFactory::instance().get(name, getContext().context), std::move(arguments), {});
    }

    const ActionsDAG::Node * constant(UInt64 value)
    {
        return &dag.addColumn(DataTypeUInt64().createColumnConst(1, value), make_intrusive<DataTypeUInt64>(), std::to_string(value));
    }

    /// `name(column, value)`.
    const ActionsDAG::Node * compare(const String & name, const ActionsDAG::Node & column, UInt64 value)
    {
        return function(name, {&column, constant(value)});
    }

    /// `__applyFilter(filter_id, column)`.
    const ActionsDAG::Node * lookup(const String & filter_id, const ActionsDAG::Node & column)
    {
        const auto id_type = make_intrusive<DataTypeString>();
        return function("__applyFilter", {&dag.addColumn(id_type->createColumnConst(1, filter_id), id_type, filter_id), &column});
    }

    /// `column != rowNumberInBlock()`, which can't move.
    const ActionsDAG::Node * notRowNumber(const ActionsDAG::Node & column)
    {
        return function("notEquals", {&column, function("rowNumberInBlock", {})});
    }

    /// `_CAST(column, type)`.
    const ActionsDAG::Node & cast(const ActionsDAG::Node & column, const String & type)
    {
        return dag.addCast(column, DataTypeFactory::instance().get(type), {}, getContext().context);
    }
};

/// Whether the function of `node` says it can throw.
bool saysItCanThrow(const ActionsDAG::Node & node)
{
    DataTypesWithConstInfo arguments;
    for (const auto * child : node.children)
        arguments.push_back({child->result_type, child->column != nullptr, child->column.get()});
    return node.function_base->canThrow(arguments);
}

/// A PREWHERE that is the `and` of `conditions`, which are nodes of `dag`. Built on a copy of `dag`.
PrewhereInfoPtr prewhereOf(const ActionsDAG & dag, const ActionsDAG::NodeRawConstPtrs & conditions)
{
    ActionsDAG::NodeMapping copies;
    auto copy = dag.clone(copies);
    ActionsDAG::NodeRawConstPtrs copied;
    for (const auto * condition : conditions)
        copied.push_back(copies.at(condition));
    copy.addOrReplaceInOutputs(copy.addFunction(FunctionFactory::instance().get("and", getContext().context), copied, "filter"));
    auto prewhere_info = std::make_shared<PrewhereInfo>(std::move(copy), "filter");
    prewhere_info->need_filter = true;
    return prewhere_info;
}

/// Splits the `and` of `conditions` into steps. Returns, for each step, the indices in `conditions` of the conditions it runs.
std::vector<std::vector<size_t>> splitIntoSteps(const ActionsDAG & dag, const ActionsDAG::NodeRawConstPtrs & conditions)
{
    const auto prewhere_info = prewhereOf(dag, conditions);
    PrewhereExprInfo prewhere;
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> step_conditions;
    EXPECT_TRUE(tryBuildPrewhereSteps(
        prewhere_info, ExpressionActionsSettings{}, prewhere, false, false, nullptr, &step_conditions));
    std::vector<std::vector<size_t>> indices;
    for (const auto & step : step_conditions)
    {
        auto & step_indices = indices.emplace_back();
        for (const auto * condition : step)
            step_indices.push_back(
                std::ranges::find(conditions, condition->result_name, &ActionsDAG::Node::result_name) - conditions.begin());
    }
    return indices;
}

/// A step order whose PREWHERE is the `and` of `conditions`, over files that read `a`, `b` and `c` as stored.
struct Read
{
    std::shared_ptr<AdaptivePrewhereStepOrder> order;
    PrewhereStepMeasurementStore * store = nullptr;
    AdaptivePrewhereStepOrder::PlanPtr planned;

    Read(const ActionsDAG & dag, const ActionsDAG::NodeRawConstPtrs & conditions)
    {
        Settings settings;
        settings.set("parquet_adaptive_prewhere_step_order", true);
        order = AdaptivePrewhereStepOrder::create(prewhereOf(dag, conditions), settings);
        store = &order->getStore();
        planned = order->getPlannedPlan({"a", "b", "c"});
    }

    /// The plan of the next row subgroup.
    [[nodiscard]] AdaptivePrewhereStepOrder::PlanPtr choose() const { return order->choosePlan(); }
};

/// For each planned step of the `and` of `conditions`: whether it is in a segment, so it can move.
std::vector<bool> movableSteps(const ActionsDAG & dag, const ActionsDAG::NodeRawConstPtrs & conditions)
{
    const Read read(dag, conditions);
    std::vector<bool> movable;
    for (const auto & step : read.planned->measured_steps)
        movable.push_back(step.has_value());
    return movable;
}

/// The columns of each step of `plan`, in the order they run.
std::vector<Names> columnsOfSteps(const AdaptivePrewhereStepOrder::Plan & plan)
{
    std::vector<Names> columns;
    for (const auto & step : plan.prewhere.steps)
        columns.push_back(step->actions->getRequiredColumns());
    return columns;
}

/// A store of one segment, of the steps 0 and 1, in which the model moves step 1 ahead of step 0.
std::shared_ptr<PrewhereStepMeasurementStore> storeMovingStepOne()
{
    auto store = std::make_shared<PrewhereStepMeasurementStore>();
    store->addSegment(0, 2);
    store->add(0, weak);
    store->add(1, selective);
    return store;
}

/// The two orders of a segment of two steps.
const PrewhereStepOrder planned_order{0, 1};
const PrewhereStepOrder moved_order{1, 0};

/// Adds one call of the segment 0: `granules` granules at `ns_per_row`, run in `order`.
void addSegment(PrewhereStepMeasurementStore & store, const PrewhereStepOrder & order, Float64 ns_per_row, UInt64 granules = 100)
{
    const auto rows = static_cast<Float64>(granules * rows_per_granule);
    const PrewhereOrderMeasurement call{.granules_in = static_cast<Float64>(granules), .rows_in = rows, .ns = ns_per_row * rows};
    store.addSegmentCall(0, order, call);
}

/// The order the store chooses for a row subgroup of the segment 0.
PrewhereStepOrder choose(PrewhereStepMeasurementStore & store)
{
    return store.chooseOrder(0);
}

}

/// Which steps can move.

/// In `a < 90 AND b < 999 AND a >= 5` the two conditions on `a` are separate steps, and all three steps move.
/// Written next to each other they are one step, which can move too. Without `b < 999`, that step is alone and has nothing to swap
/// with.
TEST(AdaptivePrewhereStepOrder, ConditionsOnOneColumnApartMove)
{
    Conditions conditions;
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const auto * b_below = conditions.compare("less", conditions.b, 999);
    const auto * a_above = conditions.compare("greaterOrEquals", conditions.a, 5);
    ASSERT_EQ(movableSteps(conditions.dag, {a_below, b_below, a_above}), (std::vector<bool>{true, true, true}));
    EXPECT_EQ(movableSteps(conditions.dag, {a_below, a_above, b_below}), (std::vector<bool>{true, true}));
    EXPECT_EQ(movableSteps(conditions.dag, {a_below, a_above}), (std::vector<bool>{false}));
}

/// In `b < 10 AND a < 90 AND a != rowNumberInBlock()` the planned split runs `a < 90` in one step with the last condition, which
/// can't move. That step stays, and `b < 10` has nothing to swap with. In `a < 90 AND b < 10 AND a != rowNumberInBlock()`, `a < 90`
/// is a step of its own, so it moves.
TEST(AdaptivePrewhereStepOrder, ConditionInTheStepOfAnUnmovableOneStaysAndMovesOtherwise)
{
    Conditions conditions;
    const auto * a_not_row_number = conditions.notRowNumber(conditions.a);
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const auto * b_below = conditions.compare("less", conditions.b, 10);

    const ActionsDAG::NodeRawConstPtrs grouped{b_below, a_below, a_not_row_number};
    EXPECT_EQ(splitIntoSteps(conditions.dag, grouped), (std::vector<std::vector<size_t>>{{0}, {1, 2}}));
    EXPECT_EQ(movableSteps(conditions.dag, grouped), (std::vector<bool>{false, false}));

    const ActionsDAG::NodeRawConstPtrs apart{a_below, b_below, a_not_row_number};
    EXPECT_EQ(splitIntoSteps(conditions.dag, apart), (std::vector<std::vector<size_t>>{{0}, {1}, {2}}));
    EXPECT_EQ(movableSteps(conditions.dag, apart), (std::vector<bool>{true, true, false}));
}

/// `a < 90 AND b < 10 AND c < 10 AND intDiv(100, a) > 1`: the last condition may throw, so it stays in place, in a step of its own,
/// and the three ahead of it move. Red if a condition that can throw counts as movable; the tests on `rowNumberInBlock` stay green
/// then, as that function is stateful, which keeps it in place by itself.
TEST(AdaptivePrewhereStepOrder, ConditionThatMayThrowStaysInPlace)
{
    Conditions conditions;
    const ActionsDAG::NodeRawConstPtrs all{
        conditions.compare("less", conditions.a, 90), conditions.compare("less", conditions.b, 10),
        conditions.compare("less", conditions.c, 10),
        conditions.compare("greater", *conditions.function("intDiv", {conditions.constant(100), &conditions.a}), 1)};
    EXPECT_EQ(movableSteps(conditions.dag, all), (std::vector<bool>{true, true, true, false}));
}

/// A runtime filter lookup says it can't throw, and so does a plain cast between integers, floats and `String` that every value of
/// the column passes. A cast that narrows or parses says it can, and so does one of another type, e.g. an `Enum`, a `QBit` or an
/// `Array` of integers, and any accurate cast. So does `isNull` of an argument of type `Nothing`, and a lookup whose filter id isn't
/// constant, which doesn't move.
TEST(AdaptivePrewhereStepOrder, LookupAndCastThatCannotFailSayTheyCannotThrow)
{
    Conditions conditions;
    EXPECT_FALSE(saysItCanThrow(*conditions.lookup("rf_a", conditions.a)));
    EXPECT_FALSE(saysItCanThrow(conditions.cast(conditions.a, "UInt64")));
    EXPECT_FALSE(saysItCanThrow(conditions.cast(conditions.a, "Nullable(UInt8)")));
    EXPECT_FALSE(saysItCanThrow(conditions.cast(conditions.a, "String")));

    EXPECT_TRUE(saysItCanThrow(conditions.cast(conditions.b, "UInt32")));
    EXPECT_TRUE(saysItCanThrow(conditions.cast(conditions.b, "Int64")));
    const auto & string = conditions.dag.addInput("s", make_intrusive<DataTypeString>());
    EXPECT_TRUE(saysItCanThrow(conditions.cast(string, "UInt64")));
    const auto & nullable = conditions.dag.addInput("n", DataTypeFactory::instance().get("Nullable(UInt8)"));
    EXPECT_TRUE(saysItCanThrow(conditions.cast(nullable, "UInt8")));
    const auto & enumeration = conditions.dag.addInput("e", DataTypeFactory::instance().get("Enum8('x' = 1)"));
    EXPECT_TRUE(saysItCanThrow(conditions.cast(enumeration, "String")));
    const auto & qbit = conditions.dag.addInput("q", DataTypeFactory::instance().get("QBit(Float64, 1)"));
    EXPECT_TRUE(saysItCanThrow(conditions.cast(qbit, "QBit(Int8, 1)")));
    const auto & array = conditions.dag.addInput("r", DataTypeFactory::instance().get("Array(UInt8)"));
    EXPECT_TRUE(saysItCanThrow(conditions.cast(array, "Array(UInt64)")));
    const auto & to_type = conditions.dag.addColumn(string.result_type->createColumnConst(1, "UInt64"), string.result_type, "UInt64");
    EXPECT_TRUE(saysItCanThrow(*conditions.function("accurateCast", {&conditions.a, &to_type})));
    const auto & nothing = conditions.dag.addInput("o", DataTypeFactory::instance().get("Nothing"));
    EXPECT_TRUE(saysItCanThrow(*conditions.function("isNull", {&nothing})));
    const auto * lookup_by_column = conditions.function("__applyFilter", {&conditions.cast(conditions.a, "String"), &conditions.a});
    EXPECT_TRUE(saysItCanThrow(*lookup_by_column));
    const auto * c_below = conditions.compare("less", conditions.c, 10);
    EXPECT_EQ(movableSteps(conditions.dag, {c_below, lookup_by_column}), (std::vector<bool>{false, false}));
}

/// `_CAST(a, 'UInt64') < 90 AND c < 10`: the cast can't fail, so both steps move. With `_CAST(b, 'UInt8') < 90`, whose cast can,
/// that step stays and `c < 10` has nothing to swap with.
TEST(AdaptivePrewhereStepOrder, ConditionOnACastThatCannotFailMoves)
{
    Conditions conditions;
    auto movable = [&](const ActionsDAG::Node & cast)
    {
        return movableSteps(conditions.dag, {conditions.compare("less", cast, 90), conditions.compare("less", conditions.c, 10)});
    };
    EXPECT_EQ(movable(conditions.cast(conditions.a, "UInt64")), (std::vector<bool>{true, true}));
    EXPECT_EQ(movable(conditions.cast(conditions.b, "UInt8")), (std::vector<bool>{false, false}));
}

/// `__applyFilter('rf_div', intDiv(100, a)) AND b < 10 AND c < 10 AND __applyFilter('rf_cast_a', _CAST(a, 'UInt64')) AND
/// __applyFilter('rf_a', a)`: the split starts a step at the lookup on the cast and puts `rf_a` in it. The two lookups on `a` are one
/// step, which can move; the lookup on `intDiv(100, a)` can't.
TEST(AdaptivePrewhereStepOrder, LookupOnAColumnOrItsSafeCastMoves)
{
    Conditions conditions;
    const auto & cast_a = conditions.dag.addCast(conditions.a, make_intrusive<DataTypeUInt64>(), {}, getContext().context);
    const ActionsDAG::NodeRawConstPtrs all{
        conditions.lookup("rf_div", *conditions.function("intDiv", {conditions.constant(100), &conditions.a})),
        conditions.compare("less", conditions.b, 10), conditions.compare("less", conditions.c, 10),
        conditions.lookup("rf_cast_a", cast_a), conditions.lookup("rf_a", conditions.a)};
    EXPECT_EQ(splitIntoSteps(conditions.dag, all), (std::vector<std::vector<size_t>>{{0}, {1}, {2}, {3, 4}}));
    EXPECT_EQ(movableSteps(conditions.dag, all), (std::vector<bool>{false, true, true, true}));
}

/// `or(__applyFilter('rf_a', a), isNull(a))`, what an ANTI join adds, moves, also with `a < 90` as a third child and with `isNull` of
/// a `Nullable`, which has no constant result. With `isNull` of `intDiv(100, a)` it stays.
TEST(AdaptivePrewhereStepOrder, LookupOfAnAntiJoinMoves)
{
    Conditions conditions;
    const auto * lookup = conditions.lookup("rf_a", conditions.a);
    const auto * a_is_null = conditions.function("isNull", {&conditions.a});
    auto movable = [&](ActionsDAG::NodeRawConstPtrs children)
    {
        return movableSteps(conditions.dag, {conditions.compare("less", conditions.b, 10), conditions.function("or", std::move(children))});
    };
    EXPECT_EQ(movable({lookup, a_is_null}), (std::vector<bool>{true, true}));
    const auto * division = conditions.function("intDiv", {conditions.constant(100), &conditions.a});
    EXPECT_EQ(movable({lookup, conditions.function("isNull", {division})}), (std::vector<bool>{false, false}));
    EXPECT_EQ(movable({lookup, a_is_null, conditions.compare("less", conditions.a, 90)}), (std::vector<bool>{true, true}));
    const auto * nullable_is_null = conditions.function("isNull", {&conditions.cast(conditions.a, "Nullable(UInt8)")});
    EXPECT_EQ(movable({lookup, nullable_is_null}), (std::vector<bool>{true, true}));
}

/// A lookup on `tuple(a, b)` moves. On `tuple(a, _CAST(b, 'UInt8'))`, whose cast isn't safe, it stays.
TEST(AdaptivePrewhereStepOrder, LookupOnATupleOfColumnsMoves)
{
    Conditions conditions;
    const auto & narrow_b = conditions.dag.addCast(conditions.b, make_intrusive<DataTypeUInt8>(), {}, getContext().context);
    auto movable = [&](const ActionsDAG::Node & second)
    {
        const auto * key = conditions.function("tuple", {&conditions.a, &second});
        return movableSteps(conditions.dag, {conditions.compare("less", conditions.c, 10), conditions.lookup("rf_ab", *key)});
    };
    EXPECT_EQ(movable(conditions.b), (std::vector<bool>{true, true}));
    EXPECT_EQ(movable(narrow_b), (std::vector<bool>{false, false}));
}

/// A lookup on `toNullable(a)` or `assumeNotNull(a)`, which can't throw, moves. So does one on a tuple of safe casts of `a`, and on
/// a tuple of such a cast and `toNullable(a)`.
TEST(AdaptivePrewhereStepOrder, LookupOnAFunctionThatCannotThrowMoves)
{
    Conditions conditions;
    auto movable = [&](const ActionsDAG::Node * key)
    {
        return movableSteps(conditions.dag, {conditions.compare("less", conditions.c, 10), conditions.lookup("rf_a", *key)});
    };
    const auto * nullable_a = conditions.function("toNullable", {&conditions.a});
    const auto & cast_a = conditions.dag.addCast(conditions.a, make_intrusive<DataTypeUInt64>(), {}, getContext().context);
    EXPECT_EQ(movable(nullable_a), (std::vector<bool>{true, true}));
    EXPECT_EQ(movable(conditions.function("assumeNotNull", {&conditions.a})), (std::vector<bool>{true, true}));
    EXPECT_EQ(movable(conditions.function("tuple", {&cast_a, &cast_a})), (std::vector<bool>{true, true}));
    EXPECT_EQ(movable(conditions.function("tuple", {&cast_a, nullable_a})), (std::vector<bool>{true, true}));
}

/// The split doesn't recognize an alias of a runtime filter lookup as a lookup, so it runs it in one step with `a < 90`. That
/// step moves like any other, and counts its one lookup.
TEST(AdaptivePrewhereStepOrder, StepOfALookupAndAnotherConditionIsMeasured)
{
    Conditions conditions;
    const ActionsDAG::NodeRawConstPtrs all{
        &conditions.dag.addAlias(*conditions.lookup("rf_a", conditions.a), "aliased"), conditions.compare("less", conditions.a, 90),
        conditions.compare("less", conditions.b, 10)};
    ASSERT_EQ(movableSteps(conditions.dag, all), (std::vector<bool>{true, true}));
    const Read read(conditions.dag, all);
    EXPECT_EQ(read.planned->measured_steps.at(0)->runtime_filter_lookups, 1);
}

/// `(a < 90 AND b < 20) AS cond_ab AND c < 10 AND b > 5` gets no step order: the split may run `cond_ab` as one step or as two.
/// Without the alias it gets one.
TEST(AdaptivePrewhereStepOrder, PrewhereWithAnAliasOfAnAndGetsNoStepOrder)
{
    Conditions conditions;
    const auto * a_and_b_below
        = conditions.function("and", {conditions.compare("less", conditions.a, 90), conditions.compare("less", conditions.b, 20)});
    const auto * c_below = conditions.compare("less", conditions.c, 10);
    const auto * b_above = conditions.compare("greater", conditions.b, 5);
    Settings settings;
    settings.set("parquet_adaptive_prewhere_step_order", true);
    EXPECT_TRUE(AdaptivePrewhereStepOrder::create(prewhereOf(conditions.dag, {a_and_b_below, c_below, b_above}), settings));
    const auto * cond_ab = &conditions.dag.addAlias(*a_and_b_below, "cond_ab");
    EXPECT_FALSE(AdaptivePrewhereStepOrder::create(prewhereOf(conditions.dag, {cond_ab, c_below, b_above}), settings));
}

/// The model: which of two neighbors goes first.

/// A, at 1 ns per row, is in front of B. Each passes half the rows and every granule, so the read cost (8000 ns per call each)
/// doesn't depend on the order. Only the evaluation of the rows the other step removes does: 0.5 ns per row for A, half its cost per
/// row for B. B moves ahead when it costs under 0.95 ns per row. A margin on the whole cost of the pair, reads included, would not
/// swap at 0.945.
TEST(AdaptivePrewhereStepOrder, SwapNeedsFivePercentOfWhatTheOrderChanges)
{
    const auto front = measured(/*read=*/ 1000, /*evaluate=*/ 1, /*rows_passed=*/ 0.5, /*granules_passed=*/ 1);
    EXPECT_EQ(order({front, measured(1000, 0.955, 0.5, 1)}), (PrewhereStepOrder{0, 1}));
    EXPECT_EQ(order({front, measured(1000, 0.945, 0.5, 1)}), (PrewhereStepOrder{1, 0}));
}

/// A step measured on fewer than 16 granules keeps its place: it doesn't move, and no step moves past it.
TEST(AdaptivePrewhereStepOrder, UnmeasuredStepKeepsPlaceAndNothingCrossesIt)
{
    const auto unmeasured = measured(1000, 1, 0.01, 0.02, /*granules=*/ 15);
    EXPECT_EQ(order({weak, unmeasured, selective}), (PrewhereStepOrder{0, 1, 2}));
    EXPECT_EQ(order({weak, selective, unmeasured}), (PrewhereStepOrder{1, 0, 2}));
}

/// A rejects 70% of the rows but empties no granule. B rejects 50% and empties 90% of the granules, which the step behind it then
/// doesn't read. Both read at 5 µs per granule and evaluate at 1 ns per row. B goes first although A rejects more rows: it saves A
/// 90% of its reads.
TEST(AdaptivePrewhereStepOrder, StepEmptyingGranulesGoesFirst)
{
    EXPECT_EQ(order({measured(5000, 1, 0.3, 1), measured(5000, 1, 0.5, 0.1)}), (PrewhereStepOrder{1, 0}));
}

/// Both steps cost 200 µs per call plus 7.6 ns per row, a shape seen on Parquet. A, in front, gets calls of 60000 rows; B gets the
/// 18000 rows A passes. B's time per row is 18.7 ns against A's 10.9 only because its calls are three times smaller, so the two
/// aren't compared: B goes first because it rejects more rows.
TEST(AdaptivePrewhereStepOrder, TimePerRowIsComparedOnlyOverCallsOfSimilarSize)
{
    const auto ahead = measuredOnCalls(200000, 7.6, 0.3, 60000);
    const auto behind = measuredOnCalls(200000, 7.6, 0.03, 18000);
    EXPECT_EQ(order({ahead, behind}), (PrewhereStepOrder{1, 0}));
    /// With calls of 40000 rows for B the times per row are compared. B costs 17 ns per row (200 µs per call + 12 ns per row): moving
    /// it first costs 17 · 0.7 on the rows A removes, more than the 10.9 · 0.97 A costs on the rows B removes. A stays first.
    const auto costlier_behind = measuredOnCalls(200000, 12, 0.03, 40000);
    EXPECT_EQ(order({ahead, costlier_behind}), (PrewhereStepOrder{0, 1}));
}

/// Steps measured on small calls only have no known cost per row. Among them, a step goes first if it rejects over 10% more rows
/// than the step ahead, or passes over 10% fewer.
TEST(AdaptivePrewhereStepOrder, StepOfUnknownCostMovesWhenRejectingClearlyMore)
{
    auto on_small_calls = [](Float64 rows_passed) { return onCallsOf(small_calls, rows_passed); };
    EXPECT_EQ(order({on_small_calls(0.5), on_small_calls(0.1)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({on_small_calls(0.5), on_small_calls(0.47)}), (PrewhereStepOrder{0, 1}));
    /// 0.9998 rejected is not 10% more than 0.97, but 0.0002 passed is far fewer than 0.03.
    EXPECT_EQ(order({on_small_calls(0.03), on_small_calls(0.0002)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({on_small_calls(0.9), on_small_calls(0.5), on_small_calls(0.1)}), (PrewhereStepOrder{2, 1, 0}));
}

/// The rows of a step's large calls that pass no row count twice as rejected: the next step isn't even called on them.
TEST(AdaptivePrewhereStepOrder, RowsInLargeCallsPassingNoRowCountTwice)
{
    /// 0.8 rejected against 0.5 + 0.4 in large calls passing no row.
    EXPECT_EQ(order({onCallsOf(large_calls, 0.5, 0.4), onCallsOf(small_calls, 0.2)}), (PrewhereStepOrder{0, 1}));
    /// The step behind is the one on large calls: 0.4 + 0.2 in calls passing no row against 0.5.
    EXPECT_EQ(order({onCallsOf(small_calls, 0.5), onCallsOf(large_calls, 0.6, 0.2)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({onCallsOf(small_calls, 0.5), onCallsOf(large_calls, 0.6)}), (PrewhereStepOrder{0, 1}));
}

/// A step that passes 9% of its rows, with 10% of its rows in large calls passing no row, counts as rejecting 101%. A step on small
/// calls behind it can't reject more, so the two compare by the rows passed: passing none, it goes first; passing 8.5%, which is not
/// 10% fewer than 9%, it stays.
TEST(AdaptivePrewhereStepOrder, StepOnSmallCallsMovesAheadOfOneRejectingEveryRowByItsCallsPassingNone)
{
    EXPECT_EQ(order({onCallsOf(large_calls, 0.09, 0.1), onCallsOf(small_calls, 0)}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({onCallsOf(large_calls, 0.09, 0.1), onCallsOf(small_calls, 0.085)}), (PrewhereStepOrder{0, 1}));
    /// Passing 40% and counting as rejecting 120%, the step on large calls goes behind one passing 5%, whichever is written first.
    const auto on_large_calls = onCallsOf(large_calls, 0.4, 0.6);
    const auto on_small_calls = onCallsOf(small_calls, 0.05);
    EXPECT_EQ(order({on_large_calls, on_small_calls}), (PrewhereStepOrder{1, 0}));
    EXPECT_EQ(order({on_small_calls, on_large_calls}), (PrewhereStepOrder{0, 1}));
    EXPECT_EQ(order({on_small_calls, on_large_calls, onCallsOf(small_calls, 0.9)}), (PrewhereStepOrder{0, 1, 2}));
}

/// A call that passes no row adds its rows to the rows in calls passing none only if it is large.
TEST(AdaptivePrewhereStepOrder, AddCallCountsRowsPassingNoneInLargeCallsOnly)
{
    PrewhereStepMeasurement step;
    step.addCall(1, 0, small_calls, 0, 0, 0);
    EXPECT_EQ(step.large_calls_rows_in_calls_passing_none, 0.0);
    step.addCall(granules_per_call, 0, large_calls, 0, 0, 0);
    step.addCall(granules_per_call, granules_per_call, large_calls, 1, 0, 0);
    EXPECT_EQ(step.large_calls_rows_in_calls_passing_none, static_cast<Float64>(large_calls));
}

/// The store: decay and trials.

/// A step runs 16 cold calls of 65536 rows at 100 ns per row, then 48 warm ones at 1 ns, each passing half the rows and added one by
/// one. Without decay it would cost (16·100 + 48)/64 = 25.75 ns per row. With decay it costs 2.65, and moves ahead of a step that
/// costs 10 ns per row and passes half.
TEST(AdaptivePrewhereStepOrder, MeasurementsDecay)
{
    const auto store = std::make_shared<PrewhereStepMeasurementStore>();
    store->addSegment(0, 2);
    store->add(0, measured(/*read=*/ 0, /*evaluate=*/ 10, /*rows_passed=*/ 0.5, /*granules_passed=*/ 1));
    for (size_t i = 0; i < 16; ++i)
        store->add(1, measured(/*read=*/ 0, /*evaluate=*/ 100, /*rows_passed=*/ 0.5, /*granules_passed=*/ 1, /*granules=*/ 8));
    EXPECT_EQ(choose(*store), planned_order);
    for (size_t i = 0; i < 48; ++i)
        store->add(1, measured(/*read=*/ 0, /*evaluate=*/ 1, /*rows_passed=*/ 0.5, /*granules_passed=*/ 1, /*granules=*/ 8));
    EXPECT_EQ(choose(*store), moved_order);
}

/// The model proposes the moved order, which goes on trial: it runs on every row subgroup, however many choose before its calls
/// come, until 16 granules of it are measured. Here they come in two calls of 8, at a higher cost than the planned order's.
TEST(AdaptivePrewhereStepOrder, ProposalRunsOnTrialUntilSixteenGranulesAreMeasured)
{
    const auto store = storeMovingStepOne();
    addSegment(*store, planned_order, 10);
    for (size_t i = 0; i < 1000; ++i)
        EXPECT_EQ(choose(*store), moved_order);
    addSegment(*store, moved_order, 12, /*granules=*/ 8);
    EXPECT_EQ(choose(*store), moved_order);
    addSegment(*store, moved_order, 12, /*granules=*/ 8);
    EXPECT_EQ(choose(*store), planned_order);
}

/// A proposal measured 3% cheaper than the current order passes the trial, and runs on as the current order. Measured 2% cheaper, or
/// at the same cost, it fails the trial, and the current order runs.
TEST(AdaptivePrewhereStepOrder, ProposalPassesTheTrialThreePercentCheaperAndFailsTheTrialAtEqualCost)
{
    auto order_after_trial = [](Float64 moved_ns_per_row)
    {
        const auto store = storeMovingStepOne();
        addSegment(*store, planned_order, 10);
        addSegment(*store, moved_order, moved_ns_per_row);
        return choose(*store);
    };
    EXPECT_EQ(order_after_trial(9.7), moved_order);
    EXPECT_EQ(order_after_trial(9.8), planned_order);
    EXPECT_EQ(order_after_trial(10), planned_order);
}

/// The moved order fails the trial, and the planned order runs although the model keeps proposing the moved one. The moved order
/// keeps its measured cost, so it isn't tried again: not on any of the next 1000 calls of the planned order, 819 million rows.
TEST(AdaptivePrewhereStepOrder, ProposalThatFailsTheTrialIsNotTriedAgain)
{
    const auto store = storeMovingStepOne();
    addSegment(*store, moved_order, 12);
    for (size_t i = 0; i < 1000; ++i)
    {
        addSegment(*store, planned_order, 10);
        EXPECT_EQ(choose(*store), planned_order);
    }
}

/// The model proposes the planned order, the current one. The moved order was measured 2% cheaper, which isn't enough to replace it.
/// The planned order then costs 10.5 ns per row, the mean of its two calls: the moved order, now 3% cheaper, becomes the current
/// order although the model doesn't propose it.
TEST(AdaptivePrewhereStepOrder, CurrentOrderGivesWayToACheaperOrderTheModelDoesNotPropose)
{
    PrewhereStepMeasurementStore store;
    store.addSegment(0, 2);
    addSegment(store, planned_order, 10);
    addSegment(store, moved_order, 9.8);
    EXPECT_EQ(choose(store), planned_order);
    addSegment(store, planned_order, 11);
    EXPECT_EQ(choose(store), moved_order);
}

/// An order's cost follows the data, so an order proposed late in a read is compared with what the current order costs now.
TEST(AdaptivePrewhereStepOrder, LateProposalIsComparedWithWhatTheCurrentOrderCostsNow)
{
    const auto store = storeMovingStepOne();
    for (size_t i = 0; i < 30; ++i)
        addSegment(*store, planned_order, 10);
    for (size_t i = 0; i < 5; ++i)
        addSegment(*store, planned_order, 13);
    /// The planned order costs 12.9 ns per row now, 10.4 over all its calls. The moved order, at 12, is cheaper only than the former.
    addSegment(*store, moved_order, 12);
    EXPECT_EQ(choose(*store), moved_order);
}

/// The plans of one step order.

/// `a < 90 AND b < 10`, both movable. The segments and the plan of the planned order are made once, and a file with another set
/// of columns read as stored gets none; the plan of another order once, when it is first chosen. Each row subgroup chooses: the
/// planned order until the measurements move `b < 10` first, then the moved order while it is on trial, then the planned order
/// again once the moved one is measured costlier.
TEST(AdaptivePrewhereStepOrder, ReadMakesAPlanOncePerOrderAndChoosesPerRowSubgroup)
{
    Conditions conditions;
    Read read(conditions.dag, {conditions.compare("less", conditions.a, 90), conditions.compare("less", conditions.b, 10)});
    EXPECT_EQ(read.order->getPlannedPlan({"a", "b", "c"}), read.planned);
    EXPECT_FALSE(read.order->getPlannedPlan({"a"}));

    const auto planned = read.planned;
    ASSERT_EQ(planned->segments.size(), 1);
    EXPECT_EQ(columnsOfSteps(*planned), (std::vector<Names>{{"a"}, {"b"}}));
    ASSERT_EQ(planned->measured_steps.size(), 2);
    ASSERT_TRUE(planned->measured_steps[0] && planned->measured_steps[1]);
    EXPECT_TRUE(planned->measured_steps[0]->first && planned->measured_steps[1]->last);
    EXPECT_EQ(read.choose(), planned);

    read.store->add(0, weak);
    read.store->add(1, selective);
    const auto reordered = read.choose();
    ASSERT_NE(reordered, planned);
    EXPECT_EQ(columnsOfSteps(*reordered), (std::vector<Names>{{"b"}, {"a"}}));
    ASSERT_TRUE(reordered->measured_steps[0] && reordered->measured_steps[1]);
    EXPECT_EQ(reordered->measured_steps[0]->planned_step_idx, 1);
    EXPECT_TRUE(reordered->measured_steps[0]->first && reordered->measured_steps[1]->last);
    EXPECT_EQ(reordered->segments.at(0).order, moved_order);
    EXPECT_EQ(read.choose(), reordered);

    addSegment(*read.store, planned_order, 10);
    addSegment(*read.store, moved_order, 12);
    EXPECT_EQ(read.choose(), planned);
}

/// `a < 95 AND b < 50 AND c != rowNumberInBlock() AND a < 90 AND b < 1`: steps 0, 1 and 3, 4 are two segments around step 2, which
/// can't move. In each, the step passing fewer rows goes first.
TEST(AdaptivePrewhereStepOrder, EachSegmentIsOrderedApart)
{
    Conditions conditions;
    Read read(
        conditions.dag,
        {conditions.compare("less", conditions.a, 95), conditions.compare("less", conditions.b, 50),
         conditions.notRowNumber(conditions.c), conditions.compare("less", conditions.a, 90),
         conditions.compare("less", conditions.b, 1)});
    read.store->add(0, weak);
    read.store->add(1, measured(1000, 1, 0.5, 1));
    read.store->add(3, measured(1000, 1, 0.9, 1));
    read.store->add(4, selective);
    EXPECT_EQ(columnsOfSteps(*read.choose()), (std::vector<Names>{{"b"}, {"a"}, {"c"}, {"b"}, {"a"}}));
}

/// `a < 90 AND b < 10 AND c < 10 AND a != rowNumberInBlock()`: `a < 90` passes the most rows and moves behind `c < 10`, next to the
/// last condition. A plain split of that order runs the two in one step. The reordered plan keeps the last condition in a step of
/// its own, so it still runs on the rows the other three pass.
TEST(AdaptivePrewhereStepOrder, SplitRunsTheStepAfterASegmentAlone)
{
    Conditions conditions;
    const auto * a_not_row_number = conditions.notRowNumber(conditions.a);
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const auto * b_below = conditions.compare("less", conditions.b, 10);
    const auto * c_below = conditions.compare("less", conditions.c, 10);

    EXPECT_EQ(splitIntoSteps(conditions.dag, {b_below, c_below, a_below, a_not_row_number}).back(), (std::vector<size_t>{2, 3}));

    Read read(conditions.dag, {a_below, b_below, c_below, a_not_row_number});
    read.store->add(0, weak);
    read.store->add(1, selective);
    read.store->add(2, measured(1000, 1, 0.5, 0.5));
    EXPECT_EQ(columnsOfSteps(*read.choose()), (std::vector<Names>{{"b"}, {"c"}, {"a"}, {"a"}}));
}

/// Two runtime filters on `a` run as one step. A filter on `b` behind them rejects clearly more rows and moves ahead of both, not
/// between them.
TEST(AdaptivePrewhereStepOrder, StepOfTwoConditionsMovesWhole)
{
    Conditions conditions;
    Read read(
        conditions.dag,
        {conditions.lookup("a_weak", conditions.a), conditions.lookup("a_selective", conditions.a),
         conditions.lookup("rf_b", conditions.b)});
    read.store->add(0, onCallsOf(small_calls, 0.5));
    read.store->add(1, onCallsOf(small_calls, 0.1));
    EXPECT_EQ(columnsOfSteps(*read.choose()), (std::vector<Names>{{"b"}, {"a"}}));
}

/// `a < 90 AND a < 90 AND b < 10`: the planned split runs the condition written twice in one step. The split of the order with
/// `b < 10` first runs it as two steps. Those aren't the planned steps, so the plan of the planned order runs.
TEST(AdaptivePrewhereStepOrder, OrderWhoseSplitRunsOtherStepsKeepsThePlannedOrder)
{
    Conditions conditions;
    const auto * a_below = conditions.compare("less", conditions.a, 90);
    const ActionsDAG::NodeRawConstPtrs all{a_below, a_below, conditions.compare("less", conditions.b, 10)};
    ASSERT_EQ(movableSteps(conditions.dag, all), (std::vector<bool>{true, true}));
    Read read(conditions.dag, all);
    read.store->add(0, weak);
    read.store->add(1, selective);
    /// The store chooses the moved order, but the plan is that of the planned order.
    EXPECT_EQ(read.store->chooseOrder(0), moved_order);
    EXPECT_EQ(read.choose(), read.planned);
}
