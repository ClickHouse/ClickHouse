#include <algorithm>
#include <limits>
#include <mutex>
#include <optional>
#include <base/bit_cast.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnNullable.h>
#include <Common/SipHash.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/LowCardinalityOfKnownValues.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Common/HashTable/HashMap.h>
#include <Common/typeid_cast.h>
#include <Common/FieldAccurateComparison.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace Setting
{
    extern const SettingsBool optimize_if_transform_const_strings_to_lowcardinality;
    extern const SettingsBool optimize_if_transform_strings_to_enum;
}

namespace
{
    /** transform(x, [from...], [to...], default)
      * - converts the values according to the explicitly specified mapping.
      *
      * x - what to transform.
      * from - a constant array of values for the transformation.
      * to - a constant array of values into which values from `from` must be transformed.
      * default - what value to use if x is not equal to any of the values in `from`.
      * `from` and `to` - arrays of the same size.
      *
      * Types:
      * transform(T, Array(T), Array(U), U) -> U
      *
      * transform(x, [from...], [to...])
      * - if `default` is not specified, then for values of `x` for which there is no corresponding element in `from`, the unchanged value of `x` is returned.
      *
      * Types:
      * transform(T, Array(T), Array(T)) -> T
      *
      * Note: the implementation is rather cumbersome.
      */
    /// Different versions of the hash tables to implement the mapping.
    struct TransformCache
    {
        using NumToIdx = HashMap<UInt64, size_t, HashCRC32<UInt64>>;
        using StringToIdx = HashMap<std::string_view, size_t, StringViewHash>;
        using AnythingToIdx = HashMap<UInt128, size_t>;

        /// Shared with the cache of the `LowCardinality` result, which maps to dictionary indexes instead of values.
        std::shared_ptr<NumToIdx> table_num_to_idx;
        std::shared_ptr<StringToIdx> table_string_to_idx;
        std::shared_ptr<AnythingToIdx> table_anything_to_idx;

        ColumnPtr from_column;
        ColumnPtr to_column;
        ColumnPtr default_column;

        /// For a `Nullable` `x`, the tables hold the nested values of the non-NULL `from` entries, and a NULL `x`
        /// maps to the first NULL `from` entry, if any.
        bool lookup_nested = false;
        std::optional<size_t> null_from_idx;
        /// The `to` values followed by the constant default, to gather the result of a nested lookup from.
        ColumnPtr to_column_with_default;

        bool is_empty = false;
    };

    using TransformCachePtr = std::shared_ptr<const TransformCache>;

    /// Forward declaration; defined after FunctionTransform.
    TransformCachePtr initializeTransformCache(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type);

    class FunctionTransform final : public IFunction
    {
    public:
        static constexpr auto name = "transform";

        explicit FunctionTransform(TransformCachePtr cache_) : cache(std::move(cache_)) {}
        FunctionTransform() = default;

        String getName() const override { return name; }

        bool isVariadic() const override { return true; }
        bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
        size_t getNumberOfArguments() const override { return 0; }
        bool useDefaultImplementationForConstants() const override { return false; }
        bool useDefaultImplementationForNulls() const override { return false; }
        bool useDefaultImplementationForNothing() const override { return false; }
        ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2}; }

        /// Documentation-only — looks up `value` in `array_from` and returns
        /// the parallel element from `array_to`; otherwise returns `default`
        /// (or `value` itself if no default is provided). The result type is
        /// the least common supertype of `array_to`'s element type and
        /// (optionally) `default`'s type — too dynamic to model in the DSL.
        /// transform(x, array_from, array_to[, default]) returns the least supertype of the
        /// `array_to` element type and either `x` (3-arg form) or `default` (4-arg form). The
        /// declarative path computes that; `getReturnTypeImpl` below is authoritative-but-examined:
        /// it defers the type to the signature and only applies `checkAllowedType`.
        String getSignatureString() const override
        {
            return "(T : Any, Array(Any), Array(U : Any)) -> leastSupertype(U, T)"
                   " OR (T : Any, Array(Any), Array(U : Any), D : Any) -> leastSupertype(U, D)";
        }

        DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
        {
            DataTypes data_types(arguments.size());
            for (size_t i = 0; i < arguments.size(); ++i)
                data_types[i] = arguments[i].type;
            return getReturnTypeImpl(data_types);
        }

        DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
        {
            /// The 3-argument form additionally requires that `x` and the `array_to` element are
            /// both numeric or both strings — a constraint the declarative `leastSupertype` does not
            /// express (e.g. it would happily unify Enum and String). Keep enforcing it here.
            if (arguments.size() == 3)
            {
                const DataTypePtr & type_x = arguments[0];
                if (const auto * type_arr_to = checkAndGetDataType<DataTypeArray>(arguments[2].get()))
                {
                    const DataTypePtr & type_arr_to_nested = type_arr_to->getNestedType();
                    if ((type_x->isValueRepresentedByNumber() != type_arr_to_nested->isValueRepresentedByNumber())
                        || (isString(type_x) != isString(type_arr_to_nested)))
                        throw Exception(
                            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Function {} has signature: "
                            "transform(T, Array(T), Array(U), U) -> U; "
                            "or transform(T, Array(T), Array(T)) -> T; where T and U are types",
                            getName());
                }
            }

            auto ret = IFunction::getReturnTypeImpl(arguments);
            checkAllowedType(ret);
            return ret;
        }

        ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
        {
            /// If cache was not initialized at build time (e.g. columns were not available during analysis),
            /// initialize it now from the actual arguments.
            std::call_once(cache_once_flag, [&]
            {
                if (!cache)
                    cache = initializeTransformCache(arguments, result_type);
            });

            const auto * in = arguments[0].column.get();

            if (isColumnConst(*in))
                return executeConst(arguments, result_type, input_rows_count);

            ColumnPtr default_non_const;
            if (!cache->default_column && arguments.size() == 4)
            {
                if (arguments[1].column.get()->size() > arguments[3].column.get()->size() || arguments[2].column.get()->size() > arguments[3].column.get()->size())
                {
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Fourth argument of function {} must be a constant or at least as big as the second and third arguments",
                        getName());
                }
                default_non_const = castColumn(arguments[3], result_type);
                /// The column might be const on some blocks (e.g. when all values are NULL),
                /// but the code below uses insertFrom which requires matching column types.
                /// Convert to full column to avoid ColumnNullable.insertFrom(ColumnConst) mismatch.
                if (isColumnConst(*default_non_const))
                    default_non_const = default_non_const->convertToFullColumnIfConst();
            }

            ColumnPtr in_cast = arguments[0].column;
            if (arguments.size() == 3)
                in_cast = castColumn(arguments[0], result_type);

            auto column_result = result_type->createColumn();
            if (cache->is_empty)
            {
                return default_non_const
                    ? default_non_const
                    : castColumn(arguments[0], result_type);
            }
            if (cache->lookup_nested)
            {
                if (const auto * in_nullable = checkAndGetColumn<ColumnNullable>(in))
                    return executeNullable(*in_nullable, result_type, default_non_const, *in_cast, input_rows_count);
            }
            if (cache->table_num_to_idx)
            {
                if (!executeNum<ColumnVector<UInt8>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<UInt16>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<UInt32>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<UInt64>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<Int8>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<Int16>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<Int32>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<Int64>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<Float32>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnVector<Float64>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnDecimal<Decimal32>>(in, *column_result, default_non_const, *in_cast, input_rows_count)
                    && !executeNum<ColumnDecimal<Decimal64>>(in, *column_result, default_non_const, *in_cast, input_rows_count))
                {
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", in->getName(), getName());
                }
            }
            else if (cache->table_string_to_idx)
            {
                if (!executeString(in, *column_result, default_non_const, *in_cast, input_rows_count))
                    executeContiguous(in, *column_result, default_non_const, *in_cast, input_rows_count);
            }
            else if (cache->table_anything_to_idx)
            {
                executeAnything(in, *column_result, default_non_const, *in_cast, input_rows_count);
            }
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "State of the function `transform` is not initialized");

            return column_result;
        }

        /// The `LowCardinality` result for a constant default (see `optimize_if_transform_const_strings_to_lowcardinality`).
        /// The dictionary holds the values of `array_to` and the default, and is built once. Then the mapping runs
        /// as usual, but with the dictionary indexes in place of the values, instead of inserting every row into a new
        /// dictionary.
        [[nodiscard]] ColumnPtr executeForLowCardinalityResultImpl(
            const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
        {
            if (arguments.size() != 4)
                return nullptr;

            /// The default implementation evaluates the function over the dictionary of a `LowCardinality` input,
            /// which is less work than a lookup for every row.
            if (arguments[0].type->lowCardinality())
                return nullptr;

            /// The same conversion as in the default implementation for `LowCardinality`.
            ColumnsWithTypeAndName args = arguments;
            for (auto & arg : args)
            {
                arg.column = recursiveRemoveLowCardinality(arg.column);
                arg.type = recursiveRemoveLowCardinality(arg.type);
            }

            if (isColumnConst(*args[0].column))
                return nullptr;

            const auto & low_cardinality_type = assert_cast<const DataTypeLowCardinality &>(*result_type);
            const auto & dictionary_type = low_cardinality_type.getDictionaryType();

            std::call_once(cache_once_flag, [&]
            {
                if (!cache)
                    cache = initializeTransformCache(args, dictionary_type);
            });

            if (cache->is_empty || !cache->default_column)
                return nullptr;

            std::call_once(low_cardinality_once_flag, [&] { low_cardinality = buildLowCardinalityResult(low_cardinality_type); });

            auto indexes = FunctionTransform(low_cardinality->index_cache).executeImpl(args, low_cardinality->index_type, input_rows_count);
            indexes = indexes->convertToFullColumnIfConst();
            auto result = ColumnLowCardinality::create(low_cardinality->dictionary, indexes, /*is_shared=*/true);

            /// The dictionary of the result holds only the values that some row refers to (see `LowCardinalityOfKnownValues`),
            /// so the shared dictionary is used only for the blocks that refer to all of its values.
            /// Not `assert_cast`: it requires the exact type, and `IColumnUnique` is an abstract base class.
            const auto & dictionary = result->getDictionary();
            bool all_values_are_referenced = false;
            if (const auto * indexes_uint8 = typeid_cast<const ColumnUInt8 *>(indexes.get()))
                all_values_are_referenced = allDictionaryValuesAreReferenced(dictionary, indexes_uint8->getData());
            else if (const auto * indexes_uint16 = typeid_cast<const ColumnUInt16 *>(indexes.get()))
                all_values_are_referenced = allDictionaryValuesAreReferenced(dictionary, indexes_uint16->getData());
            else
                all_values_are_referenced = allDictionaryValuesAreReferenced(dictionary, assert_cast<const ColumnUInt32 &>(*indexes).getData());

            if (all_values_are_referenced)
                return result;
            return result->cutAndCompact(0, input_rows_count);
        }

    private:
        struct LowCardinalityResult
        {
            /// Shared by the results of all blocks that refer to all of its values.
            ColumnPtr dictionary;
            /// Like `cache`, but maps to the indexes in `dictionary`.
            TransformCachePtr index_cache;
            DataTypePtr index_type;
        };

        std::shared_ptr<const LowCardinalityResult> buildLowCardinalityResult(const DataTypeLowCardinality & type) const
        {
            const size_t num_mapped_values = cache->to_column->size();
            auto values = cache->to_column->cloneEmpty();
            values->reserve(num_mapped_values + 1);
            values->insertRangeFrom(*cache->to_column, 0, num_mapped_values);
            values->insertFrom(*cache->default_column, 0);

            LowCardinalityOfKnownValues known_values(type, *values);

            auto result = std::make_shared<LowCardinalityResult>();
            const size_t dictionary_size = known_values.dictionary->size();
            if (dictionary_size <= std::numeric_limits<UInt8>::max() + 1)
                result->index_type = std::make_shared<DataTypeUInt8>();
            else if (dictionary_size <= std::numeric_limits<UInt16>::max() + 1)
                result->index_type = std::make_shared<DataTypeUInt16>();
            else
                result->index_type = std::make_shared<DataTypeUInt32>();

            auto positions = ColumnUInt64::create();
            positions->getData().assign(known_values.positions.begin(), known_values.positions.end());
            auto indexes = castColumn({std::move(positions), std::make_shared<DataTypeUInt64>(), ""}, result->index_type);

            auto index_cache = std::make_shared<TransformCache>();
            index_cache->table_num_to_idx = cache->table_num_to_idx;
            index_cache->table_string_to_idx = cache->table_string_to_idx;
            index_cache->table_anything_to_idx = cache->table_anything_to_idx;
            index_cache->from_column = cache->from_column;
            index_cache->to_column = indexes->cut(0, num_mapped_values);
            index_cache->default_column = indexes->cut(num_mapped_values, 1);

            result->index_cache = std::move(index_cache);
            result->dictionary = std::move(known_values.dictionary);
            return result;
        }

        ColumnPtr executeConst(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
        {
            /// Materialize the input column and compute the function as usual.

            ColumnsWithTypeAndName args = arguments;
            args[0].column = args[0].column->cloneResized(input_rows_count)->convertToFullColumnIfConst();

            auto impl = std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionTransform>(cache))->build(args);

            return impl->execute(args, result_type, input_rows_count, /* dry_run = */ false);
        }

        void executeAnything(const IColumn * in, IColumn & column_result, const ColumnPtr default_non_const, const IColumn & in_cast, size_t input_rows_count) const
        {
            const auto & table = *cache->table_anything_to_idx;
            column_result.reserve(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                SipHash hash;
                in->updateHashWithValue(i, hash);

                const auto * it = table.find(hash.get128());
                if (it)
                    column_result.insertFrom(*cache->to_column, it->getMapped());
                else if (cache->default_column)
                    column_result.insertFrom(*cache->default_column, 0);
                else if (default_non_const)
                    column_result.insertFrom(*default_non_const, i);
                else
                    column_result.insertFrom(in_cast, i);
            }
        }

        ColumnPtr executeNullable(
            const ColumnNullable & in, const DataTypePtr & result_type, const ColumnPtr & default_non_const,
            const IColumn & in_cast, size_t input_rows_count) const
        {
            const size_t not_found = cache->to_column->size();
            auto indexes_column = ColumnUInt64::create(input_rows_count);
            auto & indexes = indexes_column->getData();

            /// The value under a NULL is ignored.
            const auto & null_map = in.getNullMapData();
            const size_t null_idx = cache->null_from_idx.value_or(not_found);

            const IColumn & nested = in.getNestedColumn();
            if (cache->table_num_to_idx)
            {
                if (!lookupNum<ColumnVector<UInt8>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<UInt16>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<UInt32>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<UInt64>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<Int8>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<Int16>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<Int32>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<Int64>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<Float32>>(nested, indexes, not_found)
                    && !lookupNum<ColumnVector<Float64>>(nested, indexes, not_found)
                    && !lookupNum<ColumnDecimal<Decimal32>>(nested, indexes, not_found)
                    && !lookupNum<ColumnDecimal<Decimal64>>(nested, indexes, not_found))
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", in.getName(), getName());

                for (size_t i = 0; i < input_rows_count; ++i)
                    if (null_map[i])
                        indexes[i] = null_idx;
            }
            else if (const auto * nested_string = checkAndGetColumn<ColumnString>(&nested))
                lookupString(*nested_string, null_map, null_idx, indexes, not_found);
            else
                lookupString(nested, null_map, null_idx, indexes, not_found);

            if (cache->to_column_with_default)
                return cache->to_column_with_default->index(*indexes_column, 0);

            auto column_result = result_type->createColumn();
            column_result->reserve(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                if (indexes[i] != not_found)
                    column_result->insertFrom(*cache->to_column, indexes[i]);
                else if (default_non_const)
                    column_result->insertFrom(*default_non_const, i);
                else
                    column_result->insertFrom(in_cast, i);
            }
            return column_result;
        }

        template <typename T>
        bool lookupNum(const IColumn & column, PaddedPODArray<UInt64> & indexes, size_t not_found) const
        {
            const auto * typed = checkAndGetColumn<T>(&column);
            if (!typed)
                return false;
            const auto & table = *cache->table_num_to_idx;
            const auto & data = typed->getData();
            for (size_t i = 0; i < data.size(); ++i)
            {
                const auto * it = table.find(bit_cast<UInt64>(data[i]));
                indexes[i] = it ? it->getMapped() : not_found;
            }
            return true;
        }

        template <typename Column>
        void lookupString(
            const Column & column, const NullMap & null_map, size_t null_idx, PaddedPODArray<UInt64> & indexes, size_t not_found) const
        {
            const auto & table = *cache->table_string_to_idx;
            for (size_t i = 0; i < column.size(); ++i)
            {
                if (null_map[i])
                {
                    indexes[i] = null_idx;
                    continue;
                }
                const auto * it = table.find(column.getDataAt(i));
                indexes[i] = it ? it->getMapped() : not_found;
            }
        }

        void executeContiguous(const IColumn * in, IColumn & column_result, const ColumnPtr default_non_const, const IColumn & in_cast, size_t input_rows_count) const
        {
            const auto & table = *cache->table_string_to_idx;
            column_result.reserve(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const auto * it = table.find(in->getDataAt(i));
                if (it)
                    column_result.insertFrom(*cache->to_column, it->getMapped());
                else if (cache->default_column)
                    column_result.insertFrom(*cache->default_column, 0);
                else if (default_non_const)
                    column_result.insertFrom(*default_non_const, i);
                else
                    column_result.insertFrom(in_cast, i);
            }
        }

        template <typename T>
        bool executeNum(const IColumn * in_untyped, IColumn & column_result, const ColumnPtr default_non_const, const IColumn & in_cast, size_t input_rows_count) const
        {
            const auto * const in = checkAndGetColumn<T>(in_untyped);
            if (!in)
                return false;
            const auto & pod = in->getData();
            UInt32 in_scale = 0;
            if constexpr (std::is_same_v<ColumnDecimal<Decimal32>, T> || std::is_same_v<ColumnDecimal<Decimal64>, T>)
                in_scale = in->getScale();

            if (!executeNumToString(pod, column_result, default_non_const, input_rows_count)
                && !executeNumToNum<ColumnVector<UInt8>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<UInt16>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<UInt32>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<UInt64>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<Int8>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<Int16>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<Int32>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<Int64>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<Float32>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnVector<Float64>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnDecimal<Decimal32>>(pod, column_result, default_non_const, in_scale, input_rows_count)
                && !executeNumToNum<ColumnDecimal<Decimal64>>(pod, column_result, default_non_const, in_scale, input_rows_count))
            {
                const auto & table = *cache->table_num_to_idx;
                column_result.reserve(input_rows_count);
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    const auto * it = table.find(bit_cast<UInt64>(pod[i]));
                    if (it)
                        column_result.insertFrom(*cache->to_column, it->getMapped());
                    else if (cache->default_column)
                        column_result.insertFrom(*cache->default_column, 0);
                    else if (default_non_const)
                        column_result.insertFrom(*default_non_const, i);
                    else
                        column_result.insertFrom(in_cast, i);
                }
            }
            return true;
        }

        template <typename T>
        bool executeNumToString(const PaddedPODArray<T> & pod, IColumn & column_result, const ColumnPtr default_non_const, size_t input_rows_count) const
        {
            auto * out = typeid_cast<ColumnString *>(&column_result);
            if (!out)
                return false;
            auto & out_offs = out->getOffsets();
            out_offs.resize(input_rows_count);
            auto & out_chars = out->getChars();

            const auto * to_col = assert_cast<const ColumnString *>(cache->to_column.get());
            const auto & to_chars = to_col->getChars();
            const auto & to_offs = to_col->getOffsets();
            const auto & table = *cache->table_num_to_idx;

            if (cache->default_column)
            {
                const auto * def = assert_cast<const ColumnString *>(cache->default_column.get());
                const auto & def_chars = def->getChars();
                const auto & def_offs = def->getOffsets();
                const auto * def_data = def_chars.data();
                auto def_size = def_offs[0];
                executeNumToStringHelper(table, pod, out_chars, out_offs, to_chars, to_offs, def_data, def_size, input_rows_count);
            }
            else
            {
                const auto * def = assert_cast<const ColumnString *>(default_non_const.get());
                const auto & def_chars = def->getChars();
                const auto & def_offs = def->getOffsets();
                executeNumToStringHelper(table, pod, out_chars, out_offs, to_chars, to_offs, def_chars, def_offs, input_rows_count);
            }
            return true;
        }

        template <typename Table, typename In, typename DefData, typename DefOffs>
        void executeNumToStringHelper(
            const Table & table,
            const PaddedPODArray<In> & pod,
            ColumnString::Chars & out_data,
            ColumnString::Offsets & out_offsets,
            const ColumnString::Chars & to_data,
            const ColumnString::Offsets & to_offsets,
            const DefData & def_data,
            const DefOffs & def_offsets,
            size_t input_rows_count) const
        {
            size_t out_cur_off = 0;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const char8_t * to = nullptr;
                size_t to_size = 0;
                const auto * it = table.find(bit_cast<UInt64>(pod[i]));
                if (it)
                {
                    const auto idx = it->getMapped();
                    const auto start = to_offsets[static_cast<ssize_t>(idx) - 1];
                    to = &to_data[start];
                    to_size = to_offsets[idx] - start;
                }
                else if constexpr (std::is_same_v<DefData, ColumnString::Chars>)
                {
                    const auto start = def_offsets[static_cast<ssize_t>(i) - 1];
                    to = &def_data[start];
                    to_size = def_offsets[i] - start;
                }
                else
                {
                    to = def_data;
                    to_size = def_offsets;
                }
                out_data.resize(out_cur_off + to_size);
                memcpy(&out_data[out_cur_off], to, to_size);
                out_cur_off += to_size;
                out_offsets[i] = out_cur_off;
            }
        }

        template <typename T, typename U>
        bool executeNumToNum(
            const PaddedPODArray<U> & pod, IColumn & column_result, ColumnPtr default_non_const, UInt32 in_scale, size_t input_rows_count) const
        {
            auto * out = typeid_cast<T *>(&column_result);
            if (!out)
                return false;
            auto & out_pod = out->getData();
            out_pod.resize(input_rows_count);
            UInt32 out_scale = 0;
            if constexpr (std::is_same_v<ColumnDecimal<Decimal32>, T> || std::is_same_v<ColumnDecimal<Decimal64>, T>)
                out_scale = out->getScale();

            const auto & to_pod = assert_cast<const T *>(cache->to_column.get())->getData();
            const auto & table = *cache->table_num_to_idx;
            if (cache->default_column)
            {
                const auto const_def = assert_cast<const T *>(cache->default_column.get())->getData()[0];
                executeNumToNumHelper(table, pod, out_pod, to_pod, const_def, input_rows_count, out_scale, out_scale);
            }
            else if (default_non_const)
            {
                const auto & nconst_def = assert_cast<const T *>(default_non_const.get())->getData();
                executeNumToNumHelper(table, pod, out_pod, to_pod, nconst_def, input_rows_count, out_scale, out_scale);
            }
            else
                executeNumToNumHelper(table, pod, out_pod, to_pod, pod, input_rows_count, out_scale, in_scale);
            return true;
        }

        template <typename Table, typename In, typename Out, typename Def>
        void executeNumToNumHelper(
            const Table & table,
            const PaddedPODArray<In> & pod,
            PaddedPODArray<Out> & out_pod,
            const PaddedPODArray<Out> & to_pod,
            const Def & def,
            size_t input_rows_count,
            UInt32 out_scale,
            UInt32 def_scale) const
        {
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const auto * it = table.find(bit_cast<UInt64>(pod[i]));
                if (it)
                {
                    const auto idx = it->getMapped();
                    out_pod[i] = to_pod[idx];
                }
                else if constexpr (std::is_same_v<Def, Out>)
                    out_pod[i] = def;
                else if constexpr (is_decimal<Out> && !is_decimal<typename Def::value_type>)
                    out_pod[i] = DecimalUtils::decimalFromComponents<Out>(static_cast<typename Out::NativeType>(def[i]), 0, out_scale);
                else if constexpr (is_decimal<Out>)
                {
                    if (def_scale == out_scale)
                        out_pod[i] = static_cast<typename Out::NativeType>(def[i]);
                    else
                    {
                        const auto whole = static_cast<typename Out::NativeType>(DecimalUtils::getWholePart(def[i], def_scale));
                        const auto fract = static_cast<typename Out::NativeType>(DecimalUtils::getFractionalPart(def[i], def_scale));
                        out_pod[i] = DecimalUtils::decimalFromComponents<Out>(whole, fract, out_scale);
                    }
                }
                else
                    out_pod[i] = static_cast<Out>(def[i]); // NOLINT(bugprone-signed-char-misuse,cert-str34-c)
            }
        }

        bool executeString(const IColumn * in_untyped, IColumn & column_result, const ColumnPtr default_non_const, const IColumn & in_cast, size_t input_rows_count) const
        {
            const auto * const in = checkAndGetColumn<ColumnString>(in_untyped);
            if (!in)
                return false;
            const auto & data = in->getChars();
            const auto & offsets = in->getOffsets();

            if (!executeStringToString(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<UInt8>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<UInt16>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<UInt32>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<UInt64>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<Int8>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<Int16>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<Int32>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<Int64>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<Float32>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnVector<Float64>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnDecimal<Decimal32>>(data, offsets, column_result, default_non_const, input_rows_count)
                && !executeStringToNum<ColumnDecimal<Decimal64>>(data, offsets, column_result, default_non_const, input_rows_count))
            {
                const size_t size = offsets.size();
                const auto & table = *cache->table_string_to_idx;
                ColumnString::Offset current_offset = 0;
                for (size_t i = 0; i < size; ++i)
                {
                    const std::string_view ref{reinterpret_cast<const char *>(&data[current_offset]), offsets[i] - current_offset};
                    current_offset = offsets[i];
                    const auto * it = table.find(ref);
                    if (it)
                        column_result.insertFrom(*cache->to_column, it->getMapped());
                    else if (cache->default_column)
                        column_result.insertFrom(*cache->default_column, 0);
                    else if (default_non_const)
                        column_result.insertFrom(*default_non_const, i);
                    else
                        column_result.insertFrom(in_cast, i);
                }
            }
            return true;
        }

        bool executeStringToString(
            const ColumnString::Chars & data,
            const ColumnString::Offsets & offsets,
            IColumn & column_result,
            const ColumnPtr default_non_const,
            size_t input_rows_count) const
        {
            auto * out = typeid_cast<ColumnString *>(&column_result);
            if (!out)
                return false;
            auto & out_offs = out->getOffsets();
            out_offs.resize(input_rows_count);
            auto & out_chars = out->getChars();

            const auto * to_col = assert_cast<const ColumnString *>(cache->to_column.get());
            const auto & to_chars = to_col->getChars();
            const auto & to_offs = to_col->getOffsets();

            const auto & table = *cache->table_string_to_idx;
            if (cache->default_column)
            {
                const auto * def = assert_cast<const ColumnString *>(cache->default_column.get());
                const auto & def_chars = def->getChars();
                const auto & def_offs = def->getOffsets();
                const auto * def_data = def_chars.data();
                auto def_size = def_offs[0];
                executeStringToStringHelper(table, data, offsets, out_chars, out_offs, to_chars, to_offs, def_data, def_size, input_rows_count);
            }
            else if (default_non_const)
            {
                const auto * def = assert_cast<const ColumnString *>(default_non_const.get());
                const auto & def_chars = def->getChars();
                const auto & def_offs = def->getOffsets();
                executeStringToStringHelper(table, data, offsets, out_chars, out_offs, to_chars, to_offs, def_chars, def_offs, input_rows_count);
            }
            else
            {
                executeStringToStringHelper(table, data, offsets, out_chars, out_offs, to_chars, to_offs, data, offsets, input_rows_count);
            }
            return true;
        }

        template <typename Table, typename DefData, typename DefOffs>
        void executeStringToStringHelper(
            const Table & table,
            const ColumnString::Chars & data,
            const ColumnString::Offsets & offsets,
            ColumnString::Chars & out_data,
            ColumnString::Offsets & out_offsets,
            const ColumnString::Chars & to_data,
            const ColumnString::Offsets & to_offsets,
            const DefData & def_data,
            const DefOffs & def_offsets,
            size_t input_rows_count) const
        {
            ColumnString::Offset current_offset = 0;
            size_t out_cur_off = 0;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const char8_t * to = nullptr;
                size_t to_size = 0;
                const std::string_view ref{reinterpret_cast<const char *>(&data[current_offset]), offsets[i] - current_offset};
                current_offset = offsets[i];
                const auto * it = table.find(ref);
                if (it)
                {
                    const auto idx = it->getMapped();
                    const auto start = to_offsets[static_cast<ssize_t>(idx) - 1];
                    to = &to_data[start];
                    to_size = to_offsets[idx] - start;
                }
                else if constexpr (std::is_same_v<DefData, ColumnString::Chars>)
                {
                    const auto start = def_offsets[static_cast<ssize_t>(i) - 1];
                    to = &def_data[start];
                    to_size = def_offsets[i] - start;
                }
                else
                {
                    to = def_data;
                    to_size = def_offsets;
                }
                out_data.resize(out_cur_off + to_size);
                memcpy(&out_data[out_cur_off], to, to_size);
                out_cur_off += to_size;
                out_offsets[i] = out_cur_off;
            }
        }

        template <typename T>
        bool executeStringToNum(
            const ColumnString::Chars & data,
            const ColumnString::Offsets & offsets,
            IColumn & column_result,
            const ColumnPtr default_non_const,
            size_t input_rows_count) const
        {
            auto * out = typeid_cast<T *>(&column_result);
            if (!out)
                return false;
            auto & out_pod = out->getData();
            out_pod.resize(input_rows_count);

            const auto & to_pod = assert_cast<const T *>(cache->to_column.get())->getData();
            const auto & table = *cache->table_string_to_idx;
            if (cache->default_column)
            {
                const auto const_def = assert_cast<const T *>(cache->default_column.get())->getData()[0];
                executeStringToNumHelper(table, data, offsets, out_pod, to_pod, const_def, input_rows_count);
            }
            else
            {
                const auto & nconst_def = assert_cast<const T *>(default_non_const.get())->getData();
                executeStringToNumHelper(table, data, offsets, out_pod, to_pod, nconst_def, input_rows_count);
            }
            return true;
        }

        template <typename Table, typename Out, typename Def>
        void executeStringToNumHelper(
            const Table & table,
            const ColumnString::Chars & data,
            const ColumnString::Offsets & offsets,
            PaddedPODArray<Out> & out_pod,
            const PaddedPODArray<Out> & to_pod,
            const Def & def,
            size_t input_rows_count) const
        {
            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const std::string_view ref{reinterpret_cast<const char *>(&data[current_offset]), offsets[i] - current_offset};
                current_offset = offsets[i];
                const auto * it = table.find(ref);
                if (it)
                {
                    const auto idx = it->getMapped();
                    out_pod[i] = to_pod[idx];
                }
                else if constexpr (std::is_same_v<Def, Out>)
                    out_pod[i] = def;
                else if constexpr (is_decimal<Out>)
                    out_pod[i] = static_cast<typename Out::NativeType>(def[i]);
                else
                    out_pod[i] = static_cast<Out>(def[i]); // NOLINT(bugprone-signed-char-misuse,cert-str34-c)
            }
        }

        mutable TransformCachePtr cache;
        mutable std::once_flag cache_once_flag;

        mutable std::shared_ptr<const LowCardinalityResult> low_cardinality;
        mutable std::once_flag low_cardinality_once_flag;

    public:
        static void checkAllowedType(const DataTypePtr & type)
        {
            if (type->isNullable())
                checkAllowedTypeHelper(static_cast<const DataTypeNullable *>(type.get())->getNestedType());
            else
                checkAllowedTypeHelper(type);
        }

    private:
        static void checkAllowedTypeHelper(const DataTypePtr & type)
        {
            if (isStringOrFixedString(type))
                return;

            if (type->lowCardinality())
                return;

            if (type->haveMaximumSizeOfValue())
            {
                auto data_type_size = type->getMaximumSizeOfValueInMemory();
                if (data_type_size <= sizeof(UInt64))
                    return;
            }

            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unexpected type {} in function 'transform'", type->getName());
        }

    };


    /// Initialize the transform cache from the constant arguments.
    TransformCachePtr initializeTransformCache(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
    {
        auto cache = std::make_shared<TransformCache>();

        const DataTypePtr & from_type = arguments[0].type;

        if (from_type->onlyNull())
        {
            cache->is_empty = true;
            return cache;
        }

        const ColumnArray * array_from = checkAndGetColumnConstData<ColumnArray>(arguments[1].column.get());
        const ColumnArray * array_to = checkAndGetColumnConstData<ColumnArray>(arguments[2].column.get());

        if (!array_from || !array_to)
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN, "Second and third arguments of function {} must be constant arrays", "transform");

        const ColumnPtr & from_column_uncast = array_from->getDataPtr();
        const DataTypePtr & from_array_nested_type
            = typeid_cast<const DataTypeArray &>(*arguments[1].type).getNestedType();

        cache->from_column = castColumn(
            {
                from_column_uncast,
                from_array_nested_type,
                arguments[1].name
            },
            from_type);

        cache->to_column = castColumn(
            {
                array_to->getDataPtr(),
                typeid_cast<const DataTypeArray &>(*arguments[2].type).getNestedType(),
                arguments[2].name
            },
            result_type);

        const size_t size = cache->from_column->size();
        if (0 == size)
        {
            cache->is_empty = true;
            return cache;
        }

        if (cache->to_column->size() != size)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Second and third arguments of function {} must be arrays of same size", "transform");

        /// Whether the default value is set.
        if (arguments.size() == 4)
        {
            const IColumn * default_col = arguments[3].column.get();
            if (default_col && isColumnConst(*default_col))
            {
                if (default_col->onlyNull())
                {
                    auto default_column = result_type->createColumn();
                    default_column->insertDefault();
                    cache->default_column = std::move(default_column);
                }
                else
                {
                    /// Cast through the proper cast pipeline (like `from_column` and `to_column`
                    /// above) so source-type-aware conversions kick in: `Date`/`Date32` to
                    /// `DateTime`/`DateTime64` multiplies days by seconds-per-day, `Enum` to
                    /// `String` resolves the value name, `FixedString` trims trailing NULs.
                    /// Going through `convertFieldToType` here loses the source type and
                    /// silently falls back to raw numeric conversions, producing wrong values.
                    ColumnPtr cast_column = castColumn(arguments[3], result_type);
                    if (const auto * cast_const = checkAndGetColumn<ColumnConst>(cast_column.get()))
                        cache->default_column = cast_const->getDataColumnPtr();
                    else
                        cache->default_column = cast_column->cut(0, 1);
                }
            }
        }

        DataTypePtr lookup_type = from_type;
        const IColumn * lookup_from = cache->from_column.get();
        const NullMap * from_null_map = nullptr;
        if (const auto * from_nullable = checkAndGetColumn<ColumnNullable>(cache->from_column.get()))
        {
            DataTypePtr nested_type = removeNullable(from_type);
            if (nested_type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion())
            {
                lookup_type = std::move(nested_type);
                lookup_from = &from_nullable->getNestedColumn();
                from_null_map = &from_nullable->getNullMapData();
                cache->lookup_nested = true;
                if (cache->default_column)
                {
                    auto to_column_with_default = cache->to_column->cloneEmpty();
                    to_column_with_default->insertRangeFrom(*cache->to_column, 0, size);
                    to_column_with_default->insertFrom(*cache->default_column, 0);
                    cache->to_column_with_default = std::move(to_column_with_default);
                }
            }
        }

        WhichDataType which(lookup_type);

        /// A `String`/`FixedString` entry that is not an `Enum` member is already rejected by the cast
        /// above, and comparing it below would put the member's numeric value against its name.
        /// A numeric entry is cast without a membership check, so it still needs the comparison.
        const bool cast_checked_enum_membership = isEnum(removeNullable(from_type))
            && isStringOrFixedString(removeNullable(from_array_nested_type));

        /// Conversions within the `String`/`FixedString` family only add (String -> FixedString) or trim
        /// (FixedString -> String) trailing NULs, and the cast above already produces the value the lookup
        /// needs. Such values compare equal under `String`/`FixedString` semantics but are not Field-accurate
        /// equal, so the comparison below would wrongly drop the entry and the lookup would never match.
        /// Overlong values throw during the cast for non-nullable targets; for a nullable target the cast
        /// produces NULL instead of throwing, so only successful (non-NULL) conversions are exempted below.
        /// A conversion that acquired NULL falls through to `accurateEquals`, which rejects it exactly as
        /// before; a genuine NULL entry is still admitted by that same comparison.
        const bool cast_is_string_family_conversion = isStringOrFixedString(removeNullable(from_type))
            && isStringOrFixedString(removeNullable(from_array_nested_type));

        /// Whether the `from` entry `i` goes into the table; a NULL entry of a nested lookup is kept aside.
        auto use_from_entry = [&](size_t i)
        {
            const bool accepted = cast_checked_enum_membership
                || (cast_is_string_family_conversion && !(*cache->from_column)[i].isNull())
                || accurateEquals((*cache->from_column)[i], (*from_column_uncast)[i]);
            if (!accepted)
                return false;
            if (from_null_map && (*from_null_map)[i])
            {
                if (!cache->null_from_idx)
                    cache->null_from_idx = i;
                return false;
            }
            return true;
        };

        /// Field may be of Float type, but for the purpose of bitwise equality we can treat them as UInt64
        if (isNativeNumber(which) || which.isDecimal32() || which.isDecimal64() || which.isEnum())
        {
            cache->table_num_to_idx = std::make_shared<TransformCache::NumToIdx>();
            auto & table = *cache->table_num_to_idx;
            for (size_t i = 0; i < size; ++i)
            {
                if (use_from_entry(i))
                {
                    UInt64 key = 0;
                    auto * dst = reinterpret_cast<char *>(&key);
                    const auto ref = lookup_from->getDataAt(i);

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunreachable-code"
                    if constexpr (std::endian::native == std::endian::big)
                        dst += sizeof(key) - ref.size();
#pragma clang diagnostic pop

                    memcpy(dst, ref.data(), ref.size());
                    table.insertIfNotPresent(key, i);
                }
            }
        }
        else if (lookup_type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion())
        {
            cache->table_string_to_idx = std::make_shared<TransformCache::StringToIdx>();
            auto & table = *cache->table_string_to_idx;
            for (size_t i = 0; i < size; ++i)
            {
                if (use_from_entry(i))
                {
                    std::string_view ref = lookup_from->getDataAt(i);
                    table.insertIfNotPresent(ref, i);
                }
            }
        }
        else
        {
            cache->table_anything_to_idx = std::make_shared<TransformCache::AnythingToIdx>();
            auto & table = *cache->table_anything_to_idx;
            for (size_t i = 0; i < size; ++i)
            {
                if (cast_checked_enum_membership || (cast_is_string_family_conversion && !(*cache->from_column)[i].isNull()) || accurateEquals((*cache->from_column)[i], (*from_column_uncast)[i]))
                {
                    SipHash hash;
                    cache->from_column->updateHashWithValue(i, hash);
                    table.insertIfNotPresent(hash.get128(), i);
                }
            }
        }

        return cache;
    }


    class FunctionTransformOverloadResolver final : public IFunctionOverloadResolver
    {
    public:
        static constexpr auto name = "transform";
        static FunctionOverloadResolverPtr create(ContextPtr context)
        {
            const auto & settings = context->getSettingsRef();
            const bool use_low_cardinality_optimisation
                = settings[Setting::optimize_if_transform_const_strings_to_lowcardinality]
                && !settings[Setting::optimize_if_transform_strings_to_enum];
            return std::make_unique<FunctionTransformOverloadResolver>(use_low_cardinality_optimisation);
        }

        explicit FunctionTransformOverloadResolver(bool use_low_cardinality_optimisation_ = false)
            : use_low_cardinality_optimisation(use_low_cardinality_optimisation_)
        {
        }

        String getName() const override { return name; }
        bool isVariadic() const override { return true; }
        size_t getNumberOfArguments() const override { return 0; }
        bool useDefaultImplementationForNulls() const override { return false; }
        bool useDefaultImplementationForNothing() const override { return false; }
        ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2}; }

        /// Documentation-only — see `FunctionTransform`. The result type is
        /// the least common supertype of `array_to`'s element type and
        /// (optionally) `default`'s type, which isn't expressible in the DSL.
        String getSignatureString() const override
        {
            return "(Any, Array(Any), Array(Any), [Any]) -> Any";
        }

        DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
        {
            ColumnsWithTypeAndName columns;
            columns.reserve(arguments.size());
            for (const auto & type : arguments)
                columns.emplace_back(nullptr, type, String{});
            return getReturnTypeImpl(columns);
        }

        /// The `LowCardinality` result for a constant string default depends on the constness of the arguments.
        DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
        {
            const auto args_size = arguments.size();
            if (args_size != 3 && args_size != 4)
                throw Exception(
                    ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Number of arguments for function {} doesn't match: "
                    "passed {}, should be 3 or 4",
                    getName(),
                    args_size);

            const DataTypePtr & type_x = arguments[0].type;
            const bool is_x_constant = arguments[0].column && isColumnConst(*arguments[0].column);

            const DataTypeArray * type_arr_from = checkAndGetDataType<DataTypeArray>(arguments[1].type.get());

            if (!type_arr_from)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Second argument of function {}, must be array of source values to transform from",
                    getName());

            const DataTypeArray * type_arr_to = checkAndGetDataType<DataTypeArray>(arguments[2].type.get());

            if (!type_arr_to)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Third argument of function {}, must be array of destination values to transform to",
                    getName());

            const DataTypePtr & type_arr_to_nested = type_arr_to->getNestedType();

            auto wrap_in_low_cardinality = [&](DataTypePtr ret)
            {
                if (isString(ret))
                    return std::make_shared<DataTypeLowCardinality>(ret)->getPtr();
                if (isString(removeNullable(ret)))
                {
                    /// Require at least one non-NULL string among the constant mapped values and the
                    /// default: a typed all-NULL case like
                    /// `transform(x, [1], [CAST(NULL AS Nullable(String))], CAST(NULL AS Nullable(String)))`
                    /// must keep plain `Nullable(String)` - there is no dictionary-compression benefit
                    /// when no actual string value exists.
                    bool has_string_value = !arguments[3].column->isNullAt(0);
                    if (!has_string_value && arguments[2].column && isColumnConst(*arguments[2].column))
                    {
                        const auto & array_to_values = (*arguments[2].column)[0].safeGet<Array>();
                        has_string_value = std::any_of(
                            array_to_values.begin(), array_to_values.end(), [](const Field & value) { return !value.isNull(); });
                    }
                    if (has_string_value)
                        return std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>()))->getPtr();
                }
                return ret;
            };

            if (args_size == 3)
            {
                if ((type_x->isValueRepresentedByNumber() != type_arr_to_nested->isValueRepresentedByNumber())
                    || (isString(type_x) != isString(type_arr_to_nested)))
                    throw Exception(
                        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} has signature: "
                        "transform(T, Array(T), Array(U), U) -> U; "
                        "or transform(T, Array(T), Array(T)) -> T; where T and U are types",
                        getName());

                auto ret = tryGetLeastSupertype(DataTypes{type_arr_to_nested, type_x});
                if (!ret)
                    throw Exception(
                        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} has signature: "
                        "transform(T, Array(T), Array(U), U) -> U; "
                        "or transform(T, Array(T), Array(T)) -> T; where T and U are types",
                        getName());
                /// No `LowCardinality` here: without a default, unmatched non-constant values pass through
                /// unchanged (potentially high cardinality), and with a constant input the whole expression
                /// is constant and gets folded, where `LowCardinality` gives no benefit while breaking
                /// functions that expect their constant string arguments as `Const(String)`
                /// (e.g. `arrayReduce`, `joinGet`, `tupleElement`).
                FunctionTransform::checkAllowedType(ret);
                return ret;
            }

            auto ret = tryGetLeastSupertype(DataTypes{type_arr_to_nested, arguments[3].type});
            if (!ret)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} has signature: "
                    "transform(T, Array(T), Array(U), U) -> U; "
                    "or transform(T, Array(T), Array(T)) -> T; where T and U are types",
                    getName());
            /// If the input is constant too, the whole expression is constant and gets folded into a single
            /// `Const(LowCardinality(String))` value. `LowCardinality` gives no benefit for a constant, and
            /// functions that opt out of the default LowCardinality implementation (e.g. `arrayReduce`,
            /// `joinGet`, `tupleElement`) expect their constant string arguments as `Const(String)`,
            /// so keep plain `String` then.
            if (use_low_cardinality_optimisation && !is_x_constant && arguments[3].column && isColumnConst(*arguments[3].column))
                ret = wrap_in_low_cardinality(ret);
            FunctionTransform::checkAllowedType(ret);
            return ret;
        }

        FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
        {
            /// buildImpl receives original arguments which may still have LowCardinality wrappers.
            /// Strip them so that type checks and cache initialization work correctly.
            ColumnsWithTypeAndName args = arguments;
            for (auto & arg : args)
            {
                arg.type = recursiveRemoveLowCardinality(arg.type);
                arg.column = recursiveRemoveLowCardinality(arg.column);
            }

            /// Check if constant columns are available. During analysis passes (e.g. IfTransformStringsToEnumPass),
            /// columns may not be populated yet. In that case, defer cache initialization to execution time.
            const ColumnArray * array_from = args.size() > 1 && args[1].column
                ? checkAndGetColumnConstData<ColumnArray>(args[1].column.get()) : nullptr;
            const ColumnArray * array_to = args.size() > 2 && args[2].column
                ? checkAndGetColumnConstData<ColumnArray>(args[2].column.get()) : nullptr;

            std::shared_ptr<FunctionTransform> function;
            if (array_from && array_to)
            {
                auto stripped_return_type = recursiveRemoveLowCardinality(return_type);
                function = std::make_shared<FunctionTransform>(initializeTransformCache(args, stripped_return_type));
            }
            else
                function = std::make_shared<FunctionTransform>();

            DataTypes data_types(arguments.size());
            for (size_t i = 0; i < arguments.size(); ++i)
                data_types[i] = arguments[i].type;

            return std::make_unique<FunctionToFunctionBaseAdaptor>(function, data_types, return_type);
        }

    private:
        bool use_low_cardinality_optimisation = false;
    };

}

REGISTER_FUNCTION(Transform)
{
    FunctionDocumentation::Description description = R"(
Transforms a value according to the explicitly defined mapping of some elements to other elements.

There are two variations of this function:
- `transform(x, array_from, array_to, default)` - transforms `x` using mapping arrays with a default value for unmatched elements
- `transform(x, array_from, array_to)` - same transformation but returns the original `x` if no match is found

The function searches for `x` in `array_from` and returns the corresponding element from `array_to` at the same index.
If `x` is not found in `array_from`, it returns either the `default` value (4-parameter version) or the original `x` (3-parameter version).
If multiple matching elements exist in `array_from`, it returns the element corresponding to the first match.

Requirements:
- `array_from` and `array_to` must have the same number of elements
- For 4-parameter version: `transform(T, Array(T), Array(U), U) -> U` where `T` and `U` can be different compatible types
- For 3-parameter version: `transform(T, Array(T), Array(T)) -> T` where all types must be the same
)";

    FunctionDocumentation::Syntax syntax = "transform(x, array_from, array_to[, default])";
    FunctionDocumentation::Arguments arguments = {
        {"x", "Value to transform.", {"(U)Int*", "Decimal", "Float*", "String", "Date", "DateTime"}},
        {"array_from", "Constant array of values to search for matches.", {"Array((U)Int*)", "Array(Decimal)", "Array(Float*)", "Array(String)", "Array(Date)", "Array(DateTime)"}},
        {"array_to", "Constant array of values to return for corresponding matches in `array_from`.", {"Array((U)Int*)", "Array(Decimal)", "Array(Float*)", "Array(String)", "Array(Date)", "Array(DateTime)"}},
        {"default", "Optional. Value to return if `x` is not found in `array_from`. If omitted, returns x unchanged.", {"(U)Int*", "Decimal", "Float*", "String", "Date", "DateTime"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the corresponding value from `array_to` if x matches an element in `array_from`, otherwise returns default (if provided) or x (if default not provided).",
        {"Any"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "transform(T, Array(T), Array(U), U) -> U",
        R"(
CREATE TABLE hits (SearchEngineID UInt8, Referer String) ENGINE = Memory;

INSERT INTO hits VALUES
    (2, 'http://yandex.ru/search'),
    (2, 'http://yandex.ru/news'),
    (2, 'http://mail.yandex.ru/'),
    (3, 'http://google.ru/search'),
    (4, 'http://duckduckgo.com/'),
    (0, 'http://vkontakte.ru/feed'),
    (0, '');

SELECT
transform(SearchEngineID, [2, 3], ['Yandex', 'Google'], 'Other') AS title,
count() AS c
FROM hits
WHERE SearchEngineID != 0
GROUP BY title
ORDER BY c DESC, title
        )",
        R"(
┌─title──┬─c─┐
│ Yandex │ 3 │
│ Google │ 1 │
│ Other  │ 1 │
└────────┴───┘
        )"
    },
    {
        "transform(T, Array(T), Array(T)) -> T",
        R"(
-- Without a default, a domain that is not listed is returned unchanged.
SELECT
transform(domain(Referer), ['yandex.ru', 'google.ru', 'vkontakte.ru'], ['www.yandex', 'example.com', 'vk.com']) AS s, count() AS c
FROM hits
GROUP BY domain(Referer)
ORDER BY count() DESC, s
LIMIT 10
        )",
        R"(
┌─s──────────────┬─c─┐
│ www.yandex     │ 2 │
│                │ 1 │
│ duckduckgo.com │ 1 │
│ example.com    │ 1 │
│ mail.yandex.ru │ 1 │
│ vk.com         │ 1 │
└────────────────┴───┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction<FunctionTransformOverloadResolver>(documentation);
}

}
