#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/getVariantGlobalDiscriminator.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/NullableUtils.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnQBit.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnVariant.h>
#include <Common/assert_cast.h>

#include <memory>
#include <optional>
#include <variant>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
}

namespace
{

/** Extract element of tuple by constant index or name. The operation is essentially free.
  * Also the function looks through Arrays: you can get Array of tuple elements from Array of Tuples.
  * The same for `FixedArray`: the result is `FixedArray` of the same size, so the default implementation for `FixedArray` is not used.
  * The logic of qbitElement and named Variant subcolumns is integrated into this function because AST makes
  * dot syntax (vec.i or variant.Type) a tupleElement call.
  */
class FunctionTupleElement final : public IFunction
{
public:
    static constexpr auto name = "tupleElement";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionTupleElement>(); }
    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// Keep nested LowCardinality element types intact: the default implementation would strip them via
    /// `recursiveRemoveLowCardinality` before extraction, making `tupleElement(t, 'a')` disagree with the
    /// subcolumn path `t.a` (which preserves `LowCardinality(...)`). tupleElement only extracts a column, so
    /// it is naturally correct for any element type without the framework's LowCardinality unwrapping.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForFixedArray() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForDynamic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// Documentation-only. The result type is the requested element, looked up from the const
    /// second argument (an integer index — negative indices count from the end — or a string
    /// element/sub-column name) against the first argument's type structure. This is a value- and
    /// structure-dependent lookup rather than a settings-dependent one (so, unlike CAST or
    /// `dateTrunc`, it could in principle be expressed with a bespoke type function), but the logic
    /// is substantial and specialised — Array nesting is peeled and re-applied, `Nullable(Tuple)`
    /// wraps the element when it can hold NULL, `QBit` resolves a bit-plane element, `JSON` resolves
    /// a combined `@` sub-column, and the optional third argument is the type used when the element
    /// is missing — so it stays in the dedicated `getReturnTypeImpl` below. The signature string is
    /// purely descriptive; it is only rendered, never applied.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Tuple | Nullable(Tuple) | Variant | Array | QBit | JSON | Nullable(JSON), const index_or_name, [Any default]) -> Any";
    }

    /// The declarative signature above is documentation-only: the exact result type is not
    /// expressible in the DSL, so the `ColumnsWithTypeAndName` override below is authoritative.
    /// Route the types-only path to it as well, so the base
    /// `IFunction::getReturnTypeImpl(DataTypes)` never applies the documentation string (which
    /// would reject valid calls or evaluate an uncaptured return-type name).
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        const size_t number_of_arguments = arguments.size();

        if (number_of_arguments < 2 || number_of_arguments > 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Number of arguments for function {} doesn't match: passed {}, should be 2 or 3",
                            getName(), number_of_arguments);

        /// The sizes of the enclosing arrays, from the outermost: `FixedArray(N, ...)` is N and `Array(...)` is nothing.
        VectorWithMemoryTracking<std::optional<size_t>> arrays;
        const IDataType * input_type = arguments[0].type.get();
        while (true)
        {
            if (const DataTypeArray * array = checkAndGetDataType<DataTypeArray>(input_type))
            {
                input_type = array->getNestedType().get();
                arrays.emplace_back();
            }
            else if (const DataTypeFixedArray * fixed_array = checkAndGetDataType<DataTypeFixedArray>(input_type))
            {
                input_type = fixed_array->getNestedType().get();
                arrays.emplace_back(fixed_array->getArraySize());
            }
            else
                break;
        }

        /// Need later to decide whether to wrap result_type with Nullable
        bool is_input_type_nullable = false;
        if (const DataTypeNullable * nullable_type = checkAndGetDataType<DataTypeNullable>(input_type))
        {
            is_input_type_nullable = true;
            input_type = nullable_type->getNestedType().get();
        }

        if (const DataTypeTuple * tuple = checkAndGetDataType<DataTypeTuple>(input_type))
        {
            std::optional<size_t> index = getTupleElementIndex(arguments[1].column, *tuple, number_of_arguments);
            if (index.has_value())
            {
                DataTypePtr element_type = tuple->getElements()[index.value()];

                /// For a Nullable(Tuple(...)) input, promote the element so it can represent the outer NULLs,
                /// using the same rule as the subcolumn path (`t.a`): `Nullable(T)` for wrappable types and
                /// `LowCardinality(Nullable(T))` for a non-nullable `LowCardinality(T)` element.
                if (is_input_type_nullable)
                    element_type = makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(element_type);

                return wrapInArrays(std::move(element_type), arrays);
            }
            return arguments[2].type;
        }
        else if (const DataTypeQBit * qbit = checkAndGetDataType<DataTypeQBit>(input_type))
        {
            if (is_input_type_nullable)
            {
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "First argument for function {} cannot be Nullable(QBit). Actual {}",
                    getName(),
                    arguments[0].type->getName());
            }

            std::optional<size_t> index = getQBitElementIndex(arguments[1].column, *qbit, number_of_arguments);
            if (index.has_value())
                return wrapInArrays(qbit->getNestedTupleElementType(), arrays);

            return arguments[2].type;
        }
        else if (const DataTypeVariant * variant = checkAndGetDataType<DataTypeVariant>(input_type))
        {
            auto discriminator = getVariantGlobalDiscriminator(getName(), arguments[1].column, *variant, number_of_arguments);
            if (!discriminator)
                return arguments[2].type;

            return wrapInArrays(
                makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(variant->getVariant(*discriminator)),
                count_arrays);
        }
        else if (const DataTypeObject * object = checkAndGetDataType<DataTypeObject>(input_type))
        {
            if (number_of_arguments != 2)
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} with {} first argument doesn't match: passed {}, should be 2",
                getName(), input_type->getName(), number_of_arguments);

            const auto * subcolumn_name_col = checkAndGetColumnConst<ColumnString>(arguments[1].column.get());
            if (!subcolumn_name_col)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument of {} with {} first argument must be a constant String", getName(), input_type->getName());

            auto subcolumn_name = subcolumn_name_col->getValue<String>();
            auto element_type = getObjectElementType(*object, subcolumn_name);

            /// Same promotion as the Nullable(Tuple(...)) case above, so the extracted path can carry the
            /// outer NULLs. A `Dynamic` path stays `Dynamic` and represents them itself. A typed path that
            /// can do neither (e.g. `Array`, `Map`) keeps its type and is default-filled in `executeImpl`.
            if (is_input_type_nullable)
                element_type = makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(element_type);

            return wrapInArrays(std::move(element_type), arrays);
        }

        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "First argument for function {} must be Tuple, Nullable(Tuple), Variant, QBit, JSON, Nullable(JSON) or array of these. Actual {}",
            getName(),
            arguments[0].type->getName());
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & input_arg = arguments[0];
        const IDataType * input_type = input_arg.type.get();
        const IColumn * input_col = input_arg.column.get();

        bool input_arg_is_const = false;
        if (typeid_cast<const ColumnConst *>(input_col))
        {
            input_col = assert_cast<const ColumnConst *>(input_col)->getDataColumnPtr().get();
            input_arg_is_const = true;
        }

        /// The enclosing arrays, from the outermost: the offsets of `Array` or the size of `FixedArray`.
        VectorWithMemoryTracking<std::variant<ColumnPtr, size_t>> arrays;
        while (true)
        {
            if (const DataTypeArray * array_type = checkAndGetDataType<DataTypeArray>(input_type))
            {
                const ColumnArray * array_col = assert_cast<const ColumnArray *>(input_col);

                input_type = array_type->getNestedType().get();
                input_col = &array_col->getData();
                arrays.emplace_back(array_col->getOffsetsPtr());
            }
            else if (const DataTypeFixedArray * fixed_array_type = checkAndGetDataType<DataTypeFixedArray>(input_type))
            {
                const ColumnFixedArray * fixed_array_col = assert_cast<const ColumnFixedArray *>(input_col);

                input_type = fixed_array_type->getNestedType().get();
                input_col = &fixed_array_col->getData();
                arrays.emplace_back(fixed_array_col->getArraySize());
            }
            else
                break;
        }

        /// Handle Nullable(Tuple)
        bool is_nullable = false;
        ColumnPtr null_map_column = nullptr;
        if (const ColumnNullable * nullable_col = checkAndGetColumn<ColumnNullable>(input_col))
        {
            is_nullable = true;
            null_map_column = nullable_col->tryGetNullMapColumnPtr();
            input_col = &nullable_col->getNestedColumn();

            if (const DataTypeNullable * nullable_type = checkAndGetDataType<DataTypeNullable>(input_type))
            {
                input_type = nullable_type->getNestedType().get();
            }
        }

        ColumnPtr res;
        if (const DataTypeTuple * input_type_as_tuple = checkAndGetDataType<DataTypeTuple>(input_type))
        {
            const ColumnTuple & input_col_as_tuple = checkAndGetColumn<ColumnTuple>(*input_col);
            std::optional<size_t> index = getTupleElementIndex(arguments[1].column, *input_type_as_tuple, arguments.size());

            if (!index.has_value())
                return arguments[2].column;

            res = input_col_as_tuple.getColumnPtr(index.value());

            if (is_nullable)
                res = applyOuterNullMap(res, input_type_as_tuple->getElements()[index.value()], null_map_column);
        }
        else if (const DataTypeQBit * input_type_as_qbit = checkAndGetDataType<DataTypeQBit>(input_type))
        {
            if (is_nullable)
            {
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "First argument for function {} cannot be Nullable(QBit). Actual {}",
                    getName(),
                    input_arg.type->getName());
            }

            const ColumnQBit & input_col_as_qbit = checkAndGetColumn<ColumnQBit>(*input_col);
            std::optional<size_t> index = getQBitElementIndex(arguments[1].column, *input_type_as_qbit, arguments.size());

            if (!index.has_value())
                return arguments[2].column;

            res = assert_cast<const ColumnTuple &>(input_col_as_qbit.getTupleColumn()).getColumnPtr(index.value());
        }
        else if (const DataTypeVariant * input_type_as_variant = checkAndGetDataType<DataTypeVariant>(input_type))
        {
            auto discriminator = getVariantGlobalDiscriminator(getName(), arguments[1].column, *input_type_as_variant, arguments.size());
            if (!discriminator)
                return arguments[2].column;

            res = input_type_as_variant->getSubcolumn(
                input_type_as_variant->getVariant(*discriminator)->getName(),
                assert_cast<const ColumnVariant &>(*input_col).getPtr());
        }
        else if (const DataTypeObject * input_type_as_object = checkAndGetDataType<DataTypeObject>(input_type))
        {
            const auto * subcolumn_name_col = checkAndGetColumnConst<ColumnString>(arguments[1].column.get());
            if (!subcolumn_name_col)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Second argument of {} with {} first argument must be a constant String",
                    getName(),
                    input_type->getName());

            auto subcolumn_name = subcolumn_name_col->getValue<String>();
            res = getObjectElement(*input_type_as_object, input_col->getPtr(), subcolumn_name);

            /// Fold the outer `Nullable(JSON)` null map into the extracted path, matching `getReturnTypeImpl`.
            if (is_nullable)
                res = applyOuterNullMap(res, getObjectElementType(*input_type_as_object, subcolumn_name), null_map_column);
        }
        else
        {
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be Tuple, Nullable(Tuple), Variant, QBit, JSON, Nullable(JSON) or array of these. Actual {}",
                getName(),
                input_arg.type->getName());
        }

        /// Wrap into Arrays
        for (auto it = arrays.rbegin(); it != arrays.rend(); ++it)
        {
            if (const auto * offsets = std::get_if<ColumnPtr>(&*it))
                res = ColumnArray::create(res, *offsets);
            else
                res = ColumnFixedArray::create(res, std::get<size_t>(*it));
        }

        if (input_arg_is_const)
            res = ColumnConst::create(res, input_rows_count);

        return res;
    }

private:
    [[nodiscard]] std::optional<size_t> getTupleElementIndex(const ColumnPtr & index_column, const DataTypeTuple & tuple, size_t argument_size) const
    {
        if (checkAndGetColumnConst<ColumnUInt8>(index_column.get()) || checkAndGetColumnConst<ColumnUInt16>(index_column.get())
            || checkAndGetColumnConst<ColumnUInt32>(index_column.get()) || checkAndGetColumnConst<ColumnUInt64>(index_column.get()))
        {
            const size_t index = index_column->getUInt(0);

            if (index > 0 && index <= tuple.getElements().size())
                return {index - 1};

            if (argument_size == 2)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Tuple doesn't have element with index '{}'", index);
            return std::nullopt;
        }

        if (checkAndGetColumnConst<ColumnInt8>(index_column.get()) || checkAndGetColumnConst<ColumnInt16>(index_column.get())
            || checkAndGetColumnConst<ColumnInt32>(index_column.get()) || checkAndGetColumnConst<ColumnInt64>(index_column.get()))
        {
            const ssize_t index = index_column->getInt(0);
            const ssize_t size = tuple.getElements().size();

            if (index > 0 && index <= size)
                return {index - 1};

            if (index < 0 && index >= -size)
                return {index + size};

            if (argument_size == 2)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Tuple doesn't have element with index '{}'", index);
            return std::nullopt;
        }

        if (const auto * name_col = checkAndGetColumnConst<ColumnString>(index_column.get()))
        {
            std::optional<size_t> index = tuple.tryGetPositionByName(name_col->getValue<String>());

            if (index.has_value())
                return index;

            if (argument_size == 2)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Tuple doesn't have element with name '{}'", name_col->getValue<String>());
            return std::nullopt;
        }
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument to {} must be a constant Int, UInt or String", getName());
    }

    [[nodiscard]] std::optional<size_t> getQBitElementIndex(const ColumnPtr & index_column, const DataTypeQBit & qbit, size_t argument_size) const
    {
        if (checkAndGetColumnConst<ColumnUInt8>(index_column.get()) || checkAndGetColumnConst<ColumnUInt16>(index_column.get())
            || checkAndGetColumnConst<ColumnUInt32>(index_column.get()) || checkAndGetColumnConst<ColumnUInt64>(index_column.get()))
        {
            const size_t index = index_column->getUInt(0);

            /// The tuple holds element_size bit planes per stride group, grouped as [group][bit]. Index N (1-based) addresses
            /// bit plane (N-1) % element_size of stride group (N-1) / element_size.
            if (index > 0 && index <= qbit.getElementSize() * qbit.getNumStrides())
                return {index - 1};

            if (argument_size == 2)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "QBit doesn't have an element with index '{}'", index);

            return std::nullopt;
        }
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument to {} must be a constant UInt", getName());
    }

    static DataTypePtr wrapInArrays(DataTypePtr nested_type, const VectorWithMemoryTracking<std::optional<size_t>> & arrays)
    {
        for (auto it = arrays.rbegin(); it != arrays.rend(); ++it)
        {
            if (*it)
                nested_type = make_intrusive<DataTypeFixedArray>(**it, nested_type);
            else
                nested_type = make_intrusive<DataTypeArray>(nested_type);
        }

        return nested_type;
    }

    /// Use combined `@` subcolumn that merges literal value and sub-object.
    /// For rows with a literal at requested path we return the literal, for rows with a nested object
    /// we return the nested object as JSON column, so nested `tupleElement` calls can be applied to it.
    static String getObjectCombinedSubcolumnName(const String & element_name)
    {
        return DataTypeObject::getCombinedSubcolumnName(element_name);
    }

    [[nodiscard]] ColumnPtr getObjectElement(const DataTypeObject & object_type, const ColumnPtr & object_column, const String & element_name) const
    {
        return object_type.getSubcolumn(getObjectCombinedSubcolumnName(element_name), object_column);
    }

    [[nodiscard]] DataTypePtr getObjectElementType(const DataTypeObject & object_type, const String & element_name) const
    {
        return object_type.getSubcolumnType(getObjectCombinedSubcolumnName(element_name));
    }

    /// Fold the null map of a `Nullable(Tuple(...))` / `Nullable(JSON)` first argument into the element
    /// extracted from its nested column, so that outer NULLs are visible in the result. A null `null_map_column` means no NULLs.
    [[nodiscard]] ColumnPtr applyOuterNullMap(const ColumnPtr & element_column, const DataTypePtr & element_type, const ColumnPtr & null_map_column) const
    {
        if (canExtractedSubcolumnsBeInsideNullableOrLowCardinalityNullable(element_type) || canContainNull(*element_type))
        {
            /// The element can represent NULL: fold the outer null map in with the exact same logic as the
            /// subcolumn path (`t.a`) -- wrap wrappable elements in `ColumnNullable`, OR the mask into an
            /// element that already carries NULLs (Nullable / LowCardinality(Nullable) / Dynamic / Variant),
            /// and promote a non-nullable `LowCardinality(T)` element to `LowCardinality(Nullable(T))` first.
            /// Keeps the (type, column) pair consistent with `getReturnTypeImpl` and the subcolumn reader.
            return NullableSubcolumnCreator(null_map_column).create(element_column, element_type);
        }

        /// The element (e.g. Map, Array) can neither be wrapped in `Nullable` nor carry NULL itself, so it
        /// has no NULL representation. Write the element's default for outer-NULL rows -- matching
        /// `NestedUtils::unwrapNullableTuple` and the stored subcolumn -- instead of leaking whatever payload
        /// sits under the null map in the hidden nested column.
        if (!null_map_column)
            return element_column;

        const auto & null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();

        auto result_column = element_type->createColumn();
        result_column->reserve(element_column->size());

        Field default_field = element_type->getDefault();
        for (size_t i = 0; i < element_column->size(); ++i)
        {
            if (null_map[i])
                result_column->insert(default_field);
            else
                result_column->insertFrom(*element_column, i);
        }

        return std::move(result_column);
    }
};

}

REGISTER_FUNCTION(TupleElement)
{
    FunctionDocumentation::Description description = R"(
Extracts an element from a tuple by index or name, or a named alternative from a Variant.

For tuple and QBit access by index, a 1-based numeric index is expected.
For access by name, use a constant string (a named tuple field or a Variant alternative type such as 'String').
Negative tuple indexes count from the end. For example, `tuple.-1` is the last element in the tuple.

An optional third argument specifies a default value which is returned instead of throwing an exception when the accessed element does not exist.
The index or name must be constant; the input and default value can be expressions.

This function implements the operators `x.index` and `x.name`. Tuple extraction normally reuses the underlying column;
Variant alternative extraction may materialize null or default values.
)";
    FunctionDocumentation::Syntax syntax = "tupleElement(tuple_or_variant, index|name[, default_value])";
    FunctionDocumentation::Arguments arguments = {
        {"tuple_or_variant", "A tuple, Variant, or array of tuples or Variants.", {"Tuple(T)", "Variant(T1, T2)", "Array(Tuple(T))", "Array(Variant(T1, T2))"}},
        {"index", "Column index, starting from 1.", {"const UInt8/16/32/64"}},
        {"name", "Name of the element.", {"const String"}},
        {"default_value", "Default value returned when index is out of bounds or element doesn't exist.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the element at the specified index or name.", {"Any"}};
    FunctionDocumentation::Examples examples = {
    {
         "Index access",
         "SELECT tupleElement((1, 'hello'), 2)",
         "hello"
    },
    {
         "Negative indexing",
         "SELECT tupleElement((1, 'hello'), -1)",
         "hello"
    },
    {
        "Named tuple with table",
         R"(
CREATE TABLE example (values Tuple(name String, age UInt32)) ENGINE = Memory;
INSERT INTO example VALUES (('Alice', 30));
SELECT tupleElement(values, 'name') FROM example;
         )",
         "Alice"
    },
    {
        "Variant alternative",
        "SELECT tupleElement(CAST(toUInt64(42), 'Variant(String, UInt64)'), 'UInt64')",
        "42"
    },
    {
        "With default value",
        "SELECT tupleElement((1, 2), 5, 'not_found')",
        "not_found"
    },
    {
        "Operator syntax",
        "SELECT (1, 'hello').2",
        "hello"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Tuple;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTupleElement>(documentation);
}

}
