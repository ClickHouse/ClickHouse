#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/SingleValueData.h>
#include <Columns/ColumnNullable.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TypeTree.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{
/** The aggregate function 'singleValueOrNull' is used to implement subquery operators,
  * such as x = ALL (SELECT ...)
  * It checks if there is only one unique non-NULL value in the data.
  * If there is only one unique value - returns it.
  * If there are zero or at least two distinct values - returns NULL.
  */

struct AggregateFunctionSingleValueOrNullData
{
    using Self = AggregateFunctionSingleValueOrNullData;

private:
    /// Raw storage populated by `generateSingleValueFromType` via placement construction in the
    /// `DataTypePtr` constructor. Default-initializing with `{}` would zero the whole block on every
    /// aggregate-state creation (hot for high-cardinality `GROUP BY`); skip it deliberately.
    SingleValueDataBaseMemoryBlock v_data; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    bool first_value = true;
    bool is_null = false;

public:
    [[noreturn]] explicit AggregateFunctionSingleValueOrNullData() // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AggregateFunctionSingleValueOrNullData initialized empty");
    }

    explicit AggregateFunctionSingleValueOrNullData(const DataTypePtr & value_type) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    {
        generateSingleValueFromType(value_type, v_data);
    }

    ~AggregateFunctionSingleValueOrNullData() { data().~SingleValueDataBase(); }

    SingleValueDataBase & data() { return v_data.get(); }
    [[nodiscard]] const SingleValueDataBase & data() const { return v_data.get(); }

    [[nodiscard]] bool isNull() const { return is_null; }

    void add(const IColumn & column, size_t row_num, Arena * arena)
    {
        if (first_value)
        {
            first_value = false;
            data().set(column, row_num, arena);
        }
        else if (!data().isEqualTo(column, row_num))
        {
            is_null = true;
        }
    }

    void add(const Self & to, Arena * arena)
    {
        if (to.is_null)
        {
            is_null = true;
            return;
        }

        if (!to.data().has())
            return;

        if (first_value && !to.first_value)
        {
            first_value = false;
            data().set(to.data(), arena);
        }
        else if (!data().isEqualTo(to.data()))
        {
            is_null = true;
        }
    }

    /// TODO: Methods write and read lose data (first_value and is_null)
    /// Fixing it requires a breaking change (but it's probably necessary)
    void write(WriteBuffer & buf, const ISerialization & serialization) const { data().write(buf, serialization); }

    void read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & data_type, Arena * arena) { data().read(buf, serialization, data_type, arena); }

    void insertResultInto(IColumn & to, const DataTypePtr & result_type) const
    {
        if (is_null || first_value)
        {
            to.insertDefault();
        }
        else
        {
            ColumnNullable & col = typeid_cast<ColumnNullable &>(to);
            col.getNullMapColumn().insertDefault();
            data().insertResultInto(col.getNestedColumn(), removeNullable(result_type));
        }
    }
};


class AggregateFunctionSingleValueOrNull final
    : public IAggregateFunctionDataHelper<AggregateFunctionSingleValueOrNullData, AggregateFunctionSingleValueOrNull>
{
private:
    SerializationPtr serialization;
    const DataTypePtr value_type;

public:
    explicit AggregateFunctionSingleValueOrNull(const DataTypePtr & type)
        : IAggregateFunctionDataHelper<AggregateFunctionSingleValueOrNullData, AggregateFunctionSingleValueOrNull>(
            {type}, {}, makeNullable(removeSimpleAggregateFunction(type)))
        , serialization(type->getDefaultSerialization())
        , value_type(type)
    {
    }

    void create(AggregateDataPtr __restrict place) const override { new (place) AggregateFunctionSingleValueOrNullData(value_type); }

    String getName() const override { return "singleValueOrNull"; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        data(place).add(*columns[0], row_num, arena);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (data(place).isNull())
            return;
        IAggregateFunctionDataHelper<Data, AggregateFunctionSingleValueOrNull>::addBatchSinglePlace(
            row_begin, row_end, place, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        const UInt8 * __restrict null_map,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (data(place).isNull())
            return;
        IAggregateFunctionDataHelper<Data, AggregateFunctionSingleValueOrNull>::addBatchSinglePlaceNotNull(
            row_begin, row_end, place, columns, null_map, arena, if_argument_pos);
    }

    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t, Arena * arena) const override
    {
        data(place).add(*columns[0], 0, arena);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        data(place).add(data(rhs), arena);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        data(place).write(buf, *serialization);
    }

    void deserialize(AggregateDataPtr place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        data(place).read(buf, *serialization, value_type, arena);
    }

    bool allocatesMemoryInArena() const override { return singleValueTypeAllocatesMemoryInArena(value_type->getTypeId()); }

    /// A value equal to the kept one leaves the state unchanged. Floating point is excluded: a `NaN` is not
    /// equal to itself, so a repeated `NaN` turns the result into `NULL`.
    AggregateFunctionRowSelection getRowSelection() const override
    {
        if (anyInTypeTree(*value_type, [](const IDataType & type) { return isFloat(type); }))
            return {};
        return {.kind = AggregateFunctionRowSelection::Kind::DistinctRows};
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        data(place).insertResultInto(to, result_type);
    }
};

AggregateFunctionPtr createAggregateFunctionSingleValueOrNull(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertNoParameters(name, parameters);
    assertUnary(name, argument_types);

    const DataTypePtr & res_type = argument_types[0];
    return AggregateFunctionPtr(new AggregateFunctionSingleValueOrNull(res_type));
}

}

void registerAggregateFunctionSingleValueOrNull(AggregateFunctionFactory & factory);
void registerAggregateFunctionSingleValueOrNull(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description_singleValueOrNull = R"(
The aggregate function `singleValueOrNull` is used to implement subquery operators, such as `x = ALL (SELECT ...)`. It checks if there is only one unique non-NULL value in the data.
If there is only one unique value, it returns it. If there are zero or at least two distinct values, it returns NULL.
    )";
    FunctionDocumentation::Syntax syntax_singleValueOrNull = R"(
singleValueOrNull(x)
    )";
    FunctionDocumentation::Parameters parameters_singleValueOrNull = {};
    FunctionDocumentation::Arguments arguments_singleValueOrNull = {
        {"x", "A column of any data type except Map, Array or Tuple which cannot be of type Nullable.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_singleValueOrNull = {"Returns the unique value if there is only one unique non-NULL value in `x`. Returns `NULL` if there are zero or at least two distinct values.", {"Any", "NULL"}};
    FunctionDocumentation::Examples examples_singleValueOrNull = {
    {
        "Single unique value",
        R"(
CREATE TABLE test (x UInt8 NULL) ENGINE=Log;
INSERT INTO test (x) VALUES (NULL), (NULL), (5), (NULL), (NULL);
SELECT singleValueOrNull(x) FROM test;
        )",
        R"(
┌─singleValueOrNull(x)─┐
│                    5 │
└──────────────────────┘
        )"
    },
    {
        "Multiple distinct values",
        R"(
INSERT INTO test (x) VALUES (10);
SELECT singleValueOrNull(x) FROM test;
        )",
        R"(
┌─singleValueOrNull(x)─┐
│                 ᴺᵁᴸᴸ │
└──────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_singleValueOrNull = {21, 9};
    FunctionDocumentation::Category category_singleValueOrNull = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_singleValueOrNull = {description_singleValueOrNull, syntax_singleValueOrNull, arguments_singleValueOrNull, parameters_singleValueOrNull, returned_value_singleValueOrNull, examples_singleValueOrNull, introduced_in_singleValueOrNull, category_singleValueOrNull};

    factory.registerFunction("singleValueOrNull", {createAggregateFunctionSingleValueOrNull, documentation_singleValueOrNull, {.variant_arguments_conversion = VariantArgumentsConversion::All}});
}
}
