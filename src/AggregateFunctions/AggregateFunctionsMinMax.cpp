#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/SingleValueData.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int NOT_IMPLEMENTED;
}

namespace
{

template <typename Data, bool isMin>
class AggregateFunctionMinMax final : public IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionMinMax<Data, isMin>>
{
private:
    SerializationPtr serialization;

public:
    explicit AggregateFunctionMinMax(const DataTypes & argument_types_)
        : IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionMinMax<Data, isMin>>(argument_types_, {}, argument_types_[0])
        , serialization(this->result_type->getDefaultSerialization())
    {
        if (!this->result_type->isComparable())
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of aggregate function {} because the values of that data type are not comparable",
                this->result_type->getName(),
                getName());

        auto check_not_dynamic_or_variant = [&](const IDataType & type)
        {
            if (isDynamic(type) || isVariant(type))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument of aggregate function {} because the values of that data type can contain values with "
                    "different data types. Consider using typed subcolumns or cast column to a specific data type{}",
                    this->result_type->getName(),
                    getName(),
                    getNumericVariantSupertypeHint(type.getPtr()));
        };
        forEachInTypeTree(*this->result_type, check_not_dynamic_or_variant);
    }

    [[nodiscard]] String getName() const override
    {
        if constexpr (isMin)
            return "min";
        else
            return "max";
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        if constexpr (isMin)
            this->data(place).setIfSmaller(*columns[0], row_num, arena);
        else
            this->data(place).setIfGreater(*columns[0], row_num, arena);
    }

    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t, Arena * arena) const override
    {
        add(place, columns, 0, arena);
    }

    /// For a value that is neither a number nor a string, the batch search compares with `IColumn::compareAt`,
    /// which orders NaN and NULL nested in the value differently than `add`.
    [[nodiscard]] bool canOptimizeEqualKeysRanges() const override
    {
        return !std::is_same_v<Data, SingleValueDataGeneric> && !std::is_same_v<Data, SingleValueDataGenericWithColumn>;
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (if_argument_pos >= 0)
        {
            const auto & if_map = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            if constexpr (isMin)
                this->data(place).setSmallestNotNullIf(*columns[0], nullptr, if_map.data(), row_begin, row_end, arena);
            else
                this->data(place).setGreatestNotNullIf(*columns[0], nullptr, if_map.data(), row_begin, row_end, arena);
        }
        else
        {
            if constexpr (isMin)
                this->data(place).setSmallest(*columns[0], row_begin, row_end, arena);
            else
                this->data(place).setGreatest(*columns[0], row_begin, row_end, arena);
        }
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
        if (if_argument_pos >= 0)
        {
            const auto & if_map = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            if constexpr (isMin)
                this->data(place).setSmallestNotNullIf(*columns[0], null_map, if_map.data(), row_begin, row_end, arena);
            else
                this->data(place).setGreatestNotNullIf(*columns[0], null_map, if_map.data(), row_begin, row_end, arena);
        }
        else
        {
            if constexpr (isMin)
                this->data(place).setSmallestNotNullIf(*columns[0], null_map, nullptr, row_begin, row_end, arena);
            else
                this->data(place).setGreatestNotNullIf(*columns[0], null_map, nullptr, row_begin, row_end, arena);
        }
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        if constexpr (isMin)
            this->data(place).setIfSmaller(this->data(rhs), arena);
        else
            this->data(place).setIfGreater(this->data(rhs), arena);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).write(buf, *serialization);
    }

    [[nodiscard]] std::optional<size_t> getSerializedSizeBound(std::optional<size_t> /* version */) const override
    {
        return singleValueSerializedSizeBound<Data>();
    }

    char * serializeToMemory(ConstAggregateDataPtr __restrict place, char * dst, std::optional<size_t> version) const override
    {
        if constexpr (HasSerializedSizeBound<Data>)
        {
            this->data(place).write(dst, *serialization);
            return dst;
        }
        else
            return IAggregateFunction::serializeToMemory(place, dst, version);
    }

    void deserialize(AggregateDataPtr place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        this->data(place).read(buf, *serialization, this->result_type, arena);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return Data::allocatesMemoryInArena(); }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        this->data(place).insertResultInto(to, this->result_type);
    }

    /// The merged value is exactly the extremum of the partial values (a group's state is never
    /// empty in GROUP BY: the group exists because at least one row was added to it). This holds
    /// only for types with a total order that the merge respects: floating point is excluded,
    /// because the merge skips `NaN` (partials `NaN` and `1` of `max` merge to `1`, which is not
    /// the maximum of the two under any `NaN` placement), and so are compound types, which may
    /// contain floating-point elements.
    [[nodiscard]] MergedValueBound getMergedValueBound() const override
    {
        if (!singleValueTypeIsTotallyOrdered(this->result_type))
            return MergedValueBound::Unknown;
        return isMin ? MergedValueBound::Minimum : MergedValueBound::Maximum;
    }

    /// The result is the value of the row with the extreme value, which needs a total order of the values as
    /// the merge does.
    [[nodiscard]] AggregateFunctionRowSelection getRowSelection() const override
    {
        if (!singleValueTypeIsTotallyOrdered(this->result_type))
            return {};
        return {.kind = AggregateFunctionRowSelection::Kind::BestRow, .ordering_argument = 0, .largest = !isMin};
    }

    /// Floating point is excluded: a repeated `NaN` replaces another `NaN` kept as the result.
    [[nodiscard]] bool ignoresRepeatedValues() const override { return !WhichDataType(removeLowCardinality(this->result_type)).isFloat(); }

#if USE_EMBEDDED_COMPILER
    [[nodiscard]] bool isCompilable() const override
    {
        if constexpr (!Data::is_compilable)
            return false;
        else
            return Data::isCompilable(*this->argument_types[0]);
    }

    void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        if constexpr (Data::is_compilable)
            Data::compileCreate(builder, aggregate_data_ptr);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        if constexpr (Data::is_compilable)
            if constexpr (isMin)
                Data::compileMin(builder, aggregate_data_ptr, arguments[0].value);
            else
                Data::compileMax(builder, aggregate_data_ptr, arguments[0].value);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
    }

    void
    compileMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr) const override
    {
        if constexpr (Data::is_compilable)
            if constexpr (isMin)
                Data::compileMinMerge(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
            else
                Data::compileMaxMerge(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
    }

    llvm::Value * compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        if constexpr (Data::is_compilable)
            return Data::compileGetResult(builder, aggregate_data_ptr);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
    }
#endif
};

template <bool isMin>
AggregateFunctionPtr createAggregateFunctionMinMax(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings * settings)
{
    return AggregateFunctionPtr(
        createAggregateFunctionSingleValue<AggregateFunctionMinMax, /* unary */ true, isMin>(name, argument_types, parameters, settings));
}
}

void registerAggregateFunctionsMinMax(AggregateFunctionFactory & factory);
void registerAggregateFunctionsMinMax(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description min_description = R"(
Aggregate function that calculates the minimum across a group of values.
    )";
    FunctionDocumentation::Syntax min_syntax = R"(
min(column)
    )";
    FunctionDocumentation::Arguments min_arguments = {
        {"column", "Column name or expression.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue min_returned_value = {"Returns the minimum value across the group with type equal to that of the input.", {"Any"}};
    FunctionDocumentation::Examples min_examples = {
    {
        "Simple min example",
        R"(
CREATE TABLE employees (name String, salary UInt32) ENGINE = Memory;
INSERT INTO employees VALUES ('Alice', 3000), ('Bob', 4000), ('Charlie', 3500);

SELECT min(salary) FROM employees;
        )",
        R"(
┌─min(salary)─┐
│        3000 │
└─────────────┘
        )"
    },
    {
        "Min with GROUP BY",
        R"(
CREATE TABLE sales (department String, revenue UInt32) ENGINE = Memory;
INSERT INTO sales VALUES ('Engineering', 100000), ('Engineering', 120000), ('Marketing', 80000), ('Marketing', 90000);

SELECT department, min(revenue) FROM sales GROUP BY department ORDER BY department;
        )",
        R"(
┌─department──┬─min(revenue)─┐
│ Engineering │       100000 │
│ Marketing   │        80000 │
└─────────────┴──────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn min_introduced_in = {1, 1};
    FunctionDocumentation::Category min_category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation min_documentation = {min_description, min_syntax, min_arguments, {}, min_returned_value, min_examples, min_introduced_in, min_category};

    factory.registerFunction("min", {createAggregateFunctionMinMax<true>, min_documentation, {.variant_arguments_conversion = VariantArgumentsConversion::All, .ignores_identical_values = true}}, AggregateFunctionFactory::Case::Insensitive);
    /// For boolean arguments, the minimum is the logical AND.
    factory.registerAlias("bool_and", "min", AggregateFunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description max_description = R"(
Aggregate function that calculates the maximum across a group of values.
    )";
    FunctionDocumentation::Syntax max_syntax = R"(
max(column)
    )";
    FunctionDocumentation::Arguments max_arguments = {
        {"column", "Column name or expression.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue max_returned_value = {"The maximum value across the group with type equal to that of the input.", {"Any"}};
    FunctionDocumentation::Examples max_examples = {
    {
        "Simple max example",
        R"(
CREATE TABLE employees (name String, salary UInt32) ENGINE = Memory;
INSERT INTO employees VALUES ('Alice', 3000), ('Bob', 4000), ('Charlie', 3500);

SELECT max(salary) FROM employees;
        )",
        R"(
┌─max(salary)─┐
│        4000 │
└─────────────┘
        )"
    },
    {
        "Max with GROUP BY",
        R"(
CREATE TABLE sales (department String, revenue UInt32) ENGINE = Memory;
INSERT INTO sales VALUES ('Engineering', 100000), ('Engineering', 120000), ('Marketing', 80000), ('Marketing', 90000);

SELECT department, max(revenue) FROM sales GROUP BY department ORDER BY department;
        )",
        R"(
┌─department──┬─max(revenue)─┐
│ Engineering │       120000 │
│ Marketing   │        90000 │
└─────────────┴──────────────┘
        )"
    },
    {
        "Note about non-aggregate maximum",
        R"(
-- If you need non-aggregate function to choose a maximum of two values, see greatest():
SELECT greatest(a, b) FROM values('a Int32, b Int32', (1, 2), (5, 3));
        )",
        R"(
┌─greatest(a, b)─┐
│              2 │
│              5 │
└────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn max_introduced_in = {1, 1};
    FunctionDocumentation::Category max_category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation max_documentation = {max_description, max_syntax, max_arguments, {}, max_returned_value, max_examples, max_introduced_in, max_category};

    factory.registerFunction("max", {createAggregateFunctionMinMax<false>, max_documentation, {.variant_arguments_conversion = VariantArgumentsConversion::All, .ignores_identical_values = true}}, AggregateFunctionFactory::Case::Insensitive);
    /// For boolean arguments, the maximum is the logical OR.
    factory.registerAlias("bool_or", "max", AggregateFunctionFactory::Case::Insensitive);
}

}
