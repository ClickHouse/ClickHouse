#include <base/types.h>
#include <AggregateFunctions/DDSketch.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromVector.h>
#include <Interpreters/convertFieldToType.h>
#include <Common/Arena.h>
#include <Common/Base64.h>
#include <Common/assert_cast.h>
#include <Common/FailPoint.h>
#include <Common/tests/gtest_global_register.h>

#include <gtest/gtest.h>

namespace DB::FailPoints
{
    extern const char column_aggregate_function_ensureOwnership_exception[];
}

TEST(ColumnAggregateFunction, EnsureOwnershipExceptionLeavesCorruptedState)
{
    tryRegisterAggregateFunctions();

    using namespace DB;

    // Create the aggregate function quantileDD with relative accuracy 0.01
    AggregateFunctionFactory & factory = AggregateFunctionFactory::instance();
    DataTypes argument_types = {std::make_shared<DataTypeFloat64>()};
    Array params = {Field(0.01), Field(0.5)};
    AggregateFunctionProperties properties;
    auto aggregate_function = factory.get("quantileDD", NullsAction::EMPTY, argument_types, params, properties);

    // Create a source column with some data
    auto src_column = ColumnAggregateFunction::create(aggregate_function);
    Arena arena_src;
    auto data_column = ColumnFloat64::create();
    data_column->insert(Field(1.0));
    data_column->insert(Field(2.0));
    data_column->insert(Field(3.0));
    const IColumn * columns[1] = {data_column.get()};

    for (size_t i = 0; i < 3; ++i)
    {
        src_column->insertDefault();
        aggregate_function->add(src_column->getData()[i], columns, i, &arena_src);
    }

    // Create a view column from the source - this sets src pointer
    auto view_column = src_column->cloneEmpty();
    view_column->insertRangeFrom(*src_column, 0, 3);

    // Enable failpoint that will trigger an exception during ensureOwnership
    // This will happen after at least one state is created and destroyed
    FailPointInjection::enableFailPoint(FailPoints::column_aggregate_function_ensureOwnership_exception);

    // Try to insert - this will call ensureOwnership() which will throw
    // After the exception, previously, data[] points to destroyed memory where mapping == nullptr
    ASSERT_THROW({
        view_column->insertDefault();
    }, Exception);

    // Disable failpoint
    FailPointInjection::disableFailPoint(FailPoints::column_aggregate_function_ensureOwnership_exception);

    /// Previously leads to a crash
    view_column->insertDefault();
}

/// `createView` and the copy constructor used to drop the aggregate-state `version`, so a column
/// produced by `permute`, `filter`, `cloneResized`, ... serialized its states with the default
/// format instead of the one named by its type. `type_string` was even lost entirely in copies.
TEST(ColumnAggregateFunction, ViewsAndCopiesPreserveVersion)
{
    tryRegisterAggregateFunctions();

    using namespace DB;

    AggregateFunctionFactory & factory = AggregateFunctionFactory::instance();
    DataTypes argument_types
        = {std::make_shared<DataTypeArray>(std::make_shared<DataTypeUInt8>()),
           std::make_shared<DataTypeArray>(std::make_shared<DataTypeUInt8>())};
    AggregateFunctionProperties properties;
    /// `sumMap` is versioned: version 0 and version 1 serialize the values differently.
    auto aggregate_function = factory.get("sumMap", NullsAction::EMPTY, argument_types, {}, properties);
    ASSERT_EQ(aggregate_function->getDefaultVersion(), size_t{1});

    /// A non-zero version is the one that shows up in the type name.
    const size_t version = 1;
    auto column = ColumnAggregateFunction::create(aggregate_function, version);
    column->insertDefault();
    column->insertDefault();

    const String expected_type_string = (*column)[0].safeGet<AggregateFunctionStateData>().name;
    /// The version is part of the type name, which is what makes it observable here.
    ASSERT_TRUE(expected_type_string.starts_with("AggregateFunction(1, sumMap")) << expected_type_string;

    IColumn::Permutation permutation = {1, 0};
    auto view = column->permute(permutation, 0);
    EXPECT_EQ((*view)[0].safeGet<AggregateFunctionStateData>().name, expected_type_string);

    auto copy = ColumnAggregateFunction::create(assert_cast<const ColumnAggregateFunction &>(*column));
    EXPECT_EQ((*copy)[0].safeGet<AggregateFunctionStateData>().name, expected_type_string);

    /// An explicit version 0 is not shown in the type name, even though it must still be
    /// used to serialize and deserialize the aggregate state.
    auto version_zero_column = ColumnAggregateFunction::create(aggregate_function, size_t{0});
    auto keys = ColumnUInt8::create();
    keys->insert(1);
    auto key_offsets = ColumnArray::ColumnOffsets::create();
    key_offsets->insert(1);
    auto values = ColumnUInt8::create();
    values->insert(2);
    auto value_offsets = ColumnArray::ColumnOffsets::create();
    value_offsets->insert(1);
    auto keys_array = ColumnArray::create(std::move(keys), std::move(key_offsets));
    auto values_array = ColumnArray::create(std::move(values), std::move(value_offsets));
    const IColumn * columns[] = {keys_array.get(), values_array.get()};

    version_zero_column->insertDefault();
    Arena arena;
    aggregate_function->add(version_zero_column->getData()[0], columns, 0, &arena);

    const auto expected_version_zero_state = (*version_zero_column)[0].safeGet<AggregateFunctionStateData>();
    EXPECT_TRUE(expected_version_zero_state.name.starts_with("AggregateFunction(sumMap")) << expected_version_zero_state.name;

    auto version_zero_view = version_zero_column->permute(IColumn::Permutation{0}, 0);
    EXPECT_EQ((*version_zero_view)[0].safeGet<AggregateFunctionStateData>().data, expected_version_zero_state.data);

    auto version_zero_copy = ColumnAggregateFunction::create(assert_cast<const ColumnAggregateFunction &>(*version_zero_column));
    EXPECT_EQ((*version_zero_copy)[0].safeGet<AggregateFunctionStateData>().data, expected_version_zero_state.data);
}

/// The name inside a state `Field` is compared against the state type's name, so the two must spell
/// a parameter the same way. A `Decimal` level is where the two printers can diverge: the type name
/// suffixes it with `::Type`, and an unsuffixed copy reparses as a `String` the level check rejects.
TEST(ColumnAggregateFunction, StateFieldNameMatchesStateTypeName)
{
    tryRegisterAggregateFunctions();

    using namespace DB;

    DataTypes argument_types = {std::make_shared<DataTypeFloat64>()};
    Array params = {DecimalField<Decimal32>(5, 1)};
    AggregateFunctionProperties properties;
    auto aggregate_function
        = AggregateFunctionFactory::instance().get("quantile", NullsAction::EMPTY, argument_types, params, properties);

    auto column = ColumnAggregateFunction::create(aggregate_function);
    column->insertDefault();

    Field field;
    column->get(0, field);

    const auto state_type = std::make_shared<DataTypeAggregateFunction>(aggregate_function, argument_types, params);
    ASSERT_EQ(field.safeGet<AggregateFunctionStateData>().name, state_type->getName());
    ASSERT_EQ(state_type->getName(), "AggregateFunction(quantile('0.5'::Decimal32(1)), Float64)");
}

/// A `Field` taken from a type that kept parameters `argMin` never reads names parameters its own
/// state type does not. No SQL construct produces such a name, so both places that accept one are
/// covered here.
TEST(ColumnAggregateFunction, AcceptsStateNameSpellingUnreadParameters)
{
    tryRegisterAggregateFunctions();

    using namespace DB;

    AggregateFunctionFactory & factory = AggregateFunctionFactory::instance();
    DataTypes argument_types = {std::make_shared<DataTypeUInt8>(), std::make_shared<DataTypeUInt8>()};
    Array parameters = {Field(Map{Tuple{Field(UInt64(1)), Field(UInt64(2))}})};
    AggregateFunctionProperties properties;
    auto function = factory.get("argMin", NullsAction::EMPTY, argument_types, parameters, properties);

    /// What `decodeAggregateFunction` builds out of an encoding that carried the parameters.
    auto decoded_type = std::make_shared<DataTypeAggregateFunction>(function, argument_types, parameters);
    auto state_type = function->getStateType();
    ASSERT_NE(decoded_type->getName(), state_type->getName());

    Field state = decoded_type->getDefault();
    auto column = state_type->createColumn();
    ASSERT_TRUE(column->tryInsert(state));
    ASSERT_NO_THROW(convertFieldToType(state, *state_type));

    /// A name that denotes another state is still rejected, parameters or not.
    auto other_function = factory.get("argMax", NullsAction::EMPTY, argument_types, parameters, properties);
    Field other_state = DataTypeAggregateFunction(other_function, argument_types, parameters).getDefault();
    ASSERT_FALSE(column->tryInsert(other_state));
    ASSERT_THROW(convertFieldToType(other_state, *state_type), Exception);
}
