#include <gtest/gtest.h>

#include "config.h"

#include <Common/assert_cast.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/QueryPlan.h>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int INCORRECT_DATA;
}

namespace
{

using ActionType = ActionsDAG::ActionType;

const DataTypePtr u8 = make_intrusive<DataTypeUInt8>();
const DataTypePtr u16 = make_intrusive<DataTypeUInt16>();
const DataTypePtr u64 = make_intrusive<DataTypeUInt64>();

/// Writes a node without a constant column the way `ActionsDAG::serialize` does.
void writeNode(WriteBuffer & out, ActionType type, const String & name, const DataTypePtr & result_type,
    const std::vector<size_t> & children, UInt8 column_flags = 0)
{
    writeIntBinary(static_cast<UInt8>(type), out);
    writeStringBinary(name, out);
    encodeDataType(result_type, out);
    writeVarUInt(children.size(), out);
    for (size_t child : children)
        writeVarUInt(child, out);
    writeIntBinary(column_flags, out);
}

void writeIds(WriteBuffer & out, const std::vector<size_t> & ids)
{
    writeVarUInt(ids.size(), out);
    for (size_t id : ids)
        writeVarUInt(id, out);
}

ActionsDAG deserializeDag(const String & data)
{
    tryRegisterFunctions();
    ReadBufferFromString in(data);
    DeserializedSetsRegistry registry;
    return ActionsDAG::deserialize(in, ActionsDAGSerializationVersion(0), registry, getContext().context);
}

void expectRejected(const String & data)
{
    try
    {
        deserializeDag(data);
        FAIL() << "deserialization succeeded";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << e.message();
        EXPECT_NE(e.message().find("is out of range"), std::string::npos) << e.message();
    }
}

/// `plus(input, input)` with the nodes in the given order, `forward` puts the function first.
String plusStream(const String & input, bool forward, const std::vector<size_t> & outputs)
{
    WriteBufferFromOwnString out;
    writeVarUInt(2, out);
    const String name = "plus(" + input + ", " + input + ")";
    if (forward)
    {
        writeNode(out, ActionType::FUNCTION, name, u16, {1, 1});
        writeStringBinary("plus", out);
        writeNode(out, ActionType::INPUT, input, u8, {});
        writeIds(out, {1});
    }
    else
    {
        writeNode(out, ActionType::INPUT, input, u8, {});
        writeNode(out, ActionType::FUNCTION, name, u16, {0, 0});
        writeStringBinary("plus", out);
        writeIds(out, {0});
    }
    writeIds(out, outputs);
    return out.str();
}

/// A single lambda node `x -> plus(x, x)` whose capture DAG is `inner`.
String lambdaStream(const String & inner)
{
    WriteBufferFromOwnString out;
    writeVarUInt(1, out);
    writeNode(out, ActionType::FUNCTION, "lambda", make_intrusive<DataTypeFunction>(DataTypes{u8}, u16), {}, 4);
    writeStringBinary("lambda", out);
    writeStringBinary("plus(x, x)", out);
    encodeDataType(u16, out);
    writeVarUInt(0, out);
    writeVarUInt(0, out);
    writeVarUInt(1, out);
    writeStringBinary("x", out);
    encodeDataType(u8, out);
    out.write(inner.data(), inner.size());
    writeIds(out, {});
    writeIds(out, {0});
    return out.str();
}

/// A constant `Set` column holding the set `(value)` of type UInt64, as the planner puts it into a DAG.
ColumnConstPtr makeSetColumn(FutureSet::Hash hash, UInt64 value)
{
    auto values = ColumnUInt64::create();
    values->insertValue(value);
    auto future_set = std::make_shared<FutureSetFromTuple>(
        hash, nullptr, ColumnsWithTypeAndName{{std::move(values), u64, "x"}}, /*transform_null_in=*/false, SizeLimits{});
    return ColumnConst::create(ColumnSet::create(1, std::move(future_set)), 0);
}

const ActionsDAG::Node & addSetColumn(ActionsDAG & dag, FutureSet::Hash hash, UInt64 value, const String & name)
{
    return dag.addColumn(makeSetColumn(hash, value), make_intrusive<DataTypeSet>(), name);
}

}

TEST(ActionsDAGDeserialization, ValidStreamMatchesSerialize)
{
    tryRegisterFunctions();
    ActionsDAG dag;
    const auto & a = dag.addInput("a", u8);
    const auto & plus = dag.addFunction(FunctionFactory::instance().get("plus", getContext().context), {&a, &a}, {});
    dag.getOutputs() = {&plus};

    WriteBufferFromOwnString out;
    SerializedSetsRegistry registry;
    dag.serialize(out, ActionsDAGSerializationVersion(0), registry);
    const String valid = plusStream("a", false, {1});
    EXPECT_EQ(out.str(), valid);

    auto restored = deserializeDag(valid);
    ASSERT_EQ(restored.getOutputs().size(), 1);
    EXPECT_EQ(restored.getOutputs()[0]->result_name, "plus(a, a)");
    EXPECT_TRUE(restored.getOutputs()[0]->result_type->equals(*u16));
}

TEST(ActionsDAGDeserialization, ArrayJoinUsesLegacyEncoding)
{
    WriteBufferFromOwnString stream;
    writeVarUInt(2, stream);
    writeNode(stream, ActionType::INPUT, "a", make_intrusive<DataTypeArray>(u8), {});
    writeNode(stream, static_cast<ActionType>(3), "x", u8, {0});
    writeIds(stream, {0});
    writeIds(stream, {1});

    const auto data = stream.str();
    auto dag = deserializeDag(data);
    ASSERT_EQ(dag.getOutputs().size(), 1);
    const auto & node = *dag.getOutputs().front();
    ASSERT_EQ(node.type, ActionType::FUNCTION);
    EXPECT_EQ(node.function_base->getName(), "arrayJoin");

    WriteBufferFromOwnString out;
    SerializedSetsRegistry registry;
    dag.serialize(out, ActionsDAGSerializationVersion(0), registry);
    EXPECT_EQ(out.str(), data);
}

TEST(ActionsDAGDeserialization, RejectsForwardReference)
{
    expectRejected(plusStream("a", true, {0}));
}

TEST(ActionsDAGDeserialization, RejectsSelfReference)
{
    WriteBufferFromOwnString out;
    writeVarUInt(2, out);
    writeNode(out, ActionType::INPUT, "a", u8, {});
    writeNode(out, ActionType::FUNCTION, "f", u64, {1, 0});
    writeStringBinary("plus", out);
    writeIds(out, {0});
    writeIds(out, {1});
    expectRejected(out.str());
}

TEST(ActionsDAGDeserialization, RejectsCycle)
{
    WriteBufferFromOwnString out;
    writeVarUInt(2, out);
    writeNode(out, ActionType::ALIAS, "x", u8, {1});
    writeNode(out, ActionType::ALIAS, "y", u8, {0});
    writeIds(out, {});
    writeIds(out, {0});
    expectRejected(out.str());
}

TEST(ActionsDAGDeserialization, RejectsInputOutOfRange)
{
    WriteBufferFromOwnString out;
    writeVarUInt(1, out);
    writeNode(out, ActionType::INPUT, "a", u8, {});
    writeIds(out, {1});
    writeIds(out, {0});
    expectRejected(out.str());
}

TEST(ActionsDAGDeserialization, RejectsOutputOutOfRange)
{
    expectRejected(plusStream("a", false, {2}));
}

TEST(ActionsDAGDeserialization, NestedLambda)
{
    auto restored = deserializeDag(lambdaStream(plusStream("x", false, {1})));
    ASSERT_EQ(restored.getOutputs().size(), 1);
    /// The stream gives the lambda the name `lambda`, but the name of a lambda is composed of its signature.
    EXPECT_EQ(restored.getOutputs()[0]->function_base->getName(), "Capture[](UInt8) -> UInt16");

    expectRejected(lambdaStream(plusStream("x", true, {0})));
}

#if USE_EMBEDDED_COMPILER
TEST(ActionsDAGDeserialization, SetUnusedByLambdaBody)
{
    tryRegisterFunctions();
    auto context = Context::createCopy(getContext().context);
    context->setSetting("compile_expressions", true);
    /// Compile nothing: a compiled body keeps an uncompiled copy of its DAG, which would hold the set.
    context->setSetting("min_count_to_compile_expression", std::numeric_limits<UInt64>::max());

    ActionsDAG body;
    const auto & x = body.addInput("x", u8);
    const auto & plus = body.addFunction(FunctionFactory::instance().get("plus", context), {&x, &x}, {});
    /// Not reachable from the output: the `ExpressionActions` of the lambda removes it (`compileExpressions`).
    addSetColumn(body, {1, 1}, 1, "__set");
    body.getOutputs() = {&plus};

    WriteBufferFromOwnString inner;
    SerializedSetsRegistry serialized_sets;
    body.serialize(inner, ActionsDAGSerializationVersion(0), serialized_sets);

    WriteBufferFromOwnString out;
    writeString(lambdaStream(inner.str()), out);
    QueryPlan::serializeReadySets(serialized_sets, out);

    ReadBufferFromString in(out.str());
    DeserializedSetsRegistry registry;
    auto dag = ActionsDAG::deserialize(in, ActionsDAGSerializationVersion(0), registry, context);
    QueryPlan::deserializeAndMakeSets(registry, in, context);
    EXPECT_TRUE(in.eof());
    ASSERT_EQ(dag.getOutputs().size(), 1);
}
#endif

TEST(ActionsDAGDeserialization, SetUnusedByFilterStep)
{
    tryRegisterFunctions();
    const auto & context = getContext().context;
    const auto header = std::make_shared<const Block>(Block{{u64->createColumn(), u64, "k"}});

    ActionsDAG dag;
    const auto & k = dag.addInput("k", u64);
    const auto & used = addSetColumn(dag, {1, 1}, 1, "__set_used");
    const auto & filter = dag.addFunction(FunctionFactory::instance().get("in", context), {&k, &used}, {});
    /// Not reachable from the outputs: the constructor of `FilterStep` removes it (`removeUnusedActions`).
    addSetColumn(dag, {2, 2}, 2, "__set_unused");
    dag.getOutputs() = {&k, &filter};
    const String filter_name = filter.result_name;

    WriteBufferFromOwnString out;
    SerializedSetsRegistry serialized_sets;
    dag.serialize(out, ActionsDAGSerializationVersion(0), serialized_sets);
    QueryPlan::serializeReadySets(serialized_sets, out);

    ReadBufferFromString in(out.str());
    DeserializedSetsRegistry registry;
    /// As `FilterStep::deserialize` does, before `QueryPlan::deserialize` reads the sets.
    FilterStep step(
        header, ActionsDAG::deserialize(in, ActionsDAGSerializationVersion(0), registry, context), filter_name,
        /*remove_filter_column_=*/true);
    QueryPlan::deserializeAndMakeSets(registry, in, context);
    EXPECT_TRUE(in.eof());

    /// The filter reads the set `(1)` that was built for it.
    const ActionsDAG::Node * used_node = nullptr;
    for (const auto & node : step.getExpression().getNodes())
        if (node.result_name == "__set_used")
            used_node = &node;
    ASSERT_NE(used_node, nullptr);
    const auto & column_set = assert_cast<const ColumnSet &>(assert_cast<const ColumnConst &>(*used_node->column).getDataColumn());
    const auto * future_set = typeid_cast<const FutureSetFromTuple *>(column_set.getData().get());
    ASSERT_NE(future_set, nullptr);
    const auto key_columns = future_set->getKeyColumns();
    ASSERT_EQ(key_columns.size(), 1);
    ASSERT_EQ(key_columns[0]->size(), 1);
    EXPECT_EQ(key_columns[0]->getUInt(0), 1);
}
