#include <Functions/FunctionsConversion.h>
#include <Columns/ColumnsCommon.h>
#include <Common/NaNUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/iota.h>
#include <Common/re2.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/Serializations/SerializationDynamic.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationObject.h>
#include <Interpreters/castColumn.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <Formats/JSONExtractTree.h>
#include <Formats/SchemaInferenceUtils.h>

#if USE_SIMDJSON
#include <Common/JSONParsers/SimdJSONParser.h>
#elif USE_RAPIDJSON
#include <Common/JSONParsers/RapidJSONParser.h>
#else
#include <Common/JSONParsers/DummyJSONParser.h>
#endif

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/IRBuilder.h>
#    include <DataTypes/Native.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_CONVERT_TYPE;
    extern const int CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int TOO_DEEP_AST;
    extern const int TYPE_MISMATCH;
}

namespace detail
{

UInt32 extractToDecimalScale(const ColumnWithTypeAndName & named_column)
{
    const auto * arg_type = named_column.type.get();
    bool ok = checkAndGetDataType<DataTypeUInt64>(arg_type)
        || checkAndGetDataType<DataTypeUInt32>(arg_type)
        || checkAndGetDataType<DataTypeUInt16>(arg_type)
        || checkAndGetDataType<DataTypeUInt8>(arg_type);
    if (!ok)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type of toDecimal() scale {}", named_column.type->getName());

    Field field;
    named_column.column->get(0, field);
    return static_cast<UInt32>(field.safeGet<UInt32>());
}

ColumnUInt8::MutablePtr copyNullMap(ColumnPtr col)
{
    ColumnUInt8::MutablePtr null_map = nullptr;
    if (const auto * col_nullable = checkAndGetColumn<ColumnNullable>(col.get()))
    {
        /// Do not create the null map of a column without NULLs.
        if (const auto * col_null_map = col_nullable->tryGetNullMapColumn())
        {
            null_map = ColumnUInt8::create();
            null_map->insertRangeFrom(*col_null_map, 0, col_nullable->size());
        }
        else
        {
            null_map = ColumnUInt8::create(col_nullable->size(), static_cast<UInt8>(0));
        }
    }
    return null_map;
}

ColumnPtr createNullableResult(IColumn::MutablePtr col_to, ColumnUInt8::MutablePtr null_map)
{
    const auto & null_map_data = null_map->getData();
    if (memoryIsZero(null_map_data.data(), 0, null_map_data.size()))
        return ColumnNullable::create(std::move(col_to));
    return ColumnNullable::create(std::move(col_to), std::move(null_map));
}

bool conversionCanRejectValue(const IDataType & from, const IDataType & to, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior)
{
    const WhichDataType which_from(from);
    const WhichDataType which_to(to);
    if (which_from.isIPv6() && which_to.isIPv4())
        return true;

    /// Parsing of text can throw.
    if (which_from.isStringOrFixedString())
        return !which_to.isStringOrFixedString();

    /// The kernels of these types read the null map of the source.
    if (!from.isValueRepresentedByNumber() || which_to.isFloat())
        return false;

    /// Outside the `throw` overflow mode, only a non-finite float is rejected by these types.
    if (date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Throw
        && (which_to.isDate() || which_to.isDate32() || which_to.isDateTime() || which_to.isTime()))
        return which_from.isFloat();

    return which_from.isFloat() || which_from.isDecimal() || which_from.isDateTime64() || which_from.isTime64() || which_to.isDecimal()
        || (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw
            && which_to.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64());
}

}

namespace detail
{

/// When assembling the result of a Variant/Dynamic-to-column conversion, the result column must have
/// the exact type of the converted columns it is filled from, otherwise `insertFrom` fails the column
/// type check. Under `accurateCastOrNull` a per-variant conversion may return a `Nullable` column even
/// when `result_type` is not `Nullable` (a NULL marks a value that could not be converted), so the
/// result column cannot always be created from `result_type` directly. All convertible variants share
/// the same target type, so the type of any non-empty converted column is a valid template. Returns
/// `nullptr` when there is no converted column to copy the type from.
static MutableColumnPtr cloneEmptyFromFirstConvertedColumn(const VectorWithMemoryTracking<ColumnPtr> & cast_columns)
{
    for (const auto & column : cast_columns)
        if (column)
            return column->cloneEmpty();
    return nullptr;
}

/// `IColumn::insertDefault` inserts 0, which is not the default of an `Enum` (its first value).
/// A `Nullable` `res` made by `accurateCastOrNull` conversions keeps NULL as its default.
static auto makeDefaultInserter(IColumn & res, const IDataType & result_type)
{
    const bool use_type_default = !result_type.isDefaultInsertTrivial() && !isColumnNullable(res);
    return [&res, &result_type, use_type_default]
    {
        if (use_type_default)
            result_type.insertDefaultInto(res);
        else
            res.insertDefault();
    };
}

/// Under `accurateCastOrNull` the per-variant conversions to the same target type can DISAGREE on
/// nullability: a conversion that can never fail (e.g. UInt16 -> Float32) returns a plain column,
/// while one that can fail (e.g. DateTime -> Float32) returns a Nullable column to mark failures.
/// The result is assembled by `insertFrom`-ing each converted column into a single result column,
/// which requires every source to have the exact same column type. So if any converted column is
/// Nullable, wrap every other converted column in Nullable too, making the whole set homogeneous.
static void unifyConvertedColumnsNullability(std::initializer_list<VectorWithMemoryTracking<ColumnPtr> *> cast_column_groups)
{
    bool any_nullable = false;
    for (const auto * group : cast_column_groups)
        for (const auto & column : *group)
            if (column && isColumnNullable(*column))
                any_nullable = true;

    if (!any_nullable)
        return;

    for (auto * group : cast_column_groups)
        for (auto & column : *group)
            if (column && !isColumnNullable(*column))
                column = makeNullable(column);
}

ColumnPtr ConvertImplFromDynamicToColumn::execute(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    const std::function<ColumnPtr(ColumnsWithTypeAndName &, const DataTypePtr &)> & nested_convert,
    bool throw_on_null)
{
    /// When casting Dynamic to regular column we should cast all variants from current Dynamic column
    /// and construct the result based on discriminators.
    const auto & column_dynamic = assert_cast<const ColumnDynamic &>(*arguments.front().column.get());
    const auto & variant_column = column_dynamic.getVariantColumn();
    const auto & variant_info = column_dynamic.getVariantInfo();

    /// First, cast usual variants to result type.
    const auto & variant_types = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
    VectorWithMemoryTracking<ColumnPtr> cast_variant_columns(variant_types.size());
    VectorWithMemoryTracking<bool> cast_variant_columns_is_const(variant_types.size(), false);
    for (size_t i = 0; i != variant_types.size(); ++i)
    {
        /// Skip shared variant, it will be processed later.
        if (i == column_dynamic.getSharedVariantDiscriminator())
            continue;

        ColumnsWithTypeAndName new_args = arguments;
        new_args[0] = {variant_column.getVariantPtrByGlobalDiscriminator(i), variant_types[i], ""};
        cast_variant_columns[i] = nested_convert(new_args, result_type);
        if (cast_variant_columns[i] && isColumnConst(*cast_variant_columns[i]))
        {
            cast_variant_columns[i] = assert_cast<const ColumnConst &>(*cast_variant_columns[i]).getDataColumnPtr();
            cast_variant_columns_is_const[i] = true;
        }
    }

    /// Second, collect all variants stored in shared variant and cast them to result type.
    VectorWithMemoryTracking<MutableColumnPtr> variant_columns_from_shared_variant;
    DataTypes variant_types_from_shared_variant;
    /// We will need to know what variant to use when we see discriminator of a shared variant.
    /// To do it, we remember what variant was extracted from each row and what was it's offset.
    PaddedPODArray<UInt64> shared_variant_indexes;
    PaddedPODArray<UInt64> shared_variant_offsets;
    UnorderedMapWithMemoryTracking<String, UInt64> shared_variant_to_index;
    const auto & shared_variant = column_dynamic.getSharedVariant();
    const auto shared_variant_discr = column_dynamic.getSharedVariantDiscriminator();
    const auto & local_discriminators = variant_column.getLocalDiscriminators();
    const auto & offsets = variant_column.getOffsets();
    if (!shared_variant.empty())
    {
        shared_variant_indexes.reserve(input_rows_count);
        shared_variant_offsets.reserve(input_rows_count);
        FormatSettings format_settings;
        const auto shared_variant_local_discr = variant_column.localDiscriminatorByGlobal(shared_variant_discr);
        for (size_t i = 0; i != input_rows_count; ++i)
        {
            if (local_discriminators[i] == shared_variant_local_discr)
            {
                auto value = shared_variant.getDataAt(offsets[i]);
                ReadBufferFromMemory buf(value);
                auto type = decodeDataType(buf);
                auto type_name = type->getName();
                auto it = shared_variant_to_index.find(type_name);
                /// Check if we didn't create column for this variant yet.
                if (it == shared_variant_to_index.end())
                {
                    it = shared_variant_to_index.emplace(type_name, variant_columns_from_shared_variant.size()).first;
                    variant_columns_from_shared_variant.push_back(type->createColumn());
                    variant_types_from_shared_variant.push_back(type);
                }

                shared_variant_indexes.push_back(it->second);
                shared_variant_offsets.push_back(variant_columns_from_shared_variant[it->second]->size());
                type->getDefaultSerialization()->deserializeBinary(*variant_columns_from_shared_variant[it->second], buf, format_settings);
            }
            else
            {
                shared_variant_indexes.emplace_back();
                shared_variant_offsets.emplace_back();
            }
        }
    }

    /// Cast all extracted variants into result type.
    VectorWithMemoryTracking<ColumnPtr> cast_shared_variant_columns(variant_types_from_shared_variant.size());
    VectorWithMemoryTracking<bool> cast_shared_variant_columns_is_const(variant_types_from_shared_variant.size(), false);
    for (size_t i = 0; i != variant_types_from_shared_variant.size(); ++i)
    {
        ColumnsWithTypeAndName new_args = arguments;
        new_args[0] = {variant_columns_from_shared_variant[i]->getPtr(), variant_types_from_shared_variant[i], ""};
        cast_shared_variant_columns[i] = nested_convert(new_args, result_type);
        if (cast_shared_variant_columns[i] && isColumnConst(*cast_shared_variant_columns[i]))
        {
            cast_shared_variant_columns[i] = assert_cast<const ColumnConst &>(*cast_shared_variant_columns[i]).getDataColumnPtr();
            cast_shared_variant_columns_is_const[i] = true;
        }
    }

    /// Construct result column from all cast variants. Different variants may have converted to the
    /// same target type but with different nullability under accurateCastOrNull; unify them so the
    /// result column type matches every column we insert from.
    unifyConvertedColumnsNullability({&cast_variant_columns, &cast_shared_variant_columns});
    auto res = cloneEmptyFromFirstConvertedColumn(cast_variant_columns);
    if (!res)
        res = cloneEmptyFromFirstConvertedColumn(cast_shared_variant_columns);
    if (!res)
        res = result_type->createColumn();
    res->reserve(input_rows_count);
    auto insert_default = makeDefaultInserter(*res, *result_type);
    for (size_t i = 0; i != input_rows_count; ++i)
    {
        auto global_discr = variant_column.globalDiscriminatorByLocal(local_discriminators[i]);
        if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        {
            if (throw_on_null)
                throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
                    "Cannot convert NULL value to non-Nullable type");
            insert_default();
        }
        else if (global_discr == shared_variant_discr)
        {
            if (cast_shared_variant_columns[shared_variant_indexes[i]])
            {
                size_t offset = cast_shared_variant_columns_is_const[shared_variant_indexes[i]] ? 0 : shared_variant_offsets[i];
                res->insertFrom(*cast_shared_variant_columns[shared_variant_indexes[i]], offset);
            }
            else
            {
                insert_default();
            }
        }
        else
        {
            if (cast_variant_columns[global_discr])
            {
                size_t offset = cast_variant_columns_is_const[global_discr] ? 0 : offsets[i];
                res->insertFrom(*cast_variant_columns[global_discr], offset);
            }
            else
            {
                insert_default();
            }
        }
    }

    return res;
}

ColumnPtr ConvertImplFromVariantToColumn::execute(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    const std::function<ColumnPtr(ColumnsWithTypeAndName &, const DataTypePtr &)> & nested_convert,
    bool throw_on_null)
{
    const auto & variant_column = assert_cast<const ColumnVariant &>(*arguments.front().column.get());
    const auto & variant_type = assert_cast<const DataTypeVariant &>(*arguments.front().type);
    const auto & variant_types = variant_type.getVariants();

    /// Optimization: if all rows are NULLs, return early.
    if (variant_column.hasOnlyNulls())
    {
        if (throw_on_null && input_rows_count > 0)
            throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
                "Cannot convert NULL value to non-Nullable type");
        auto res = result_type->createColumn();
        res->insertManyDefaults(input_rows_count);
        return res;
    }

    /// Optimization: if there is only one variant and no NULLs, convert it directly.
    if (auto single_discr = variant_column.getGlobalDiscriminatorOfOneNoneEmptyVariantNoNulls())
    {
        ColumnsWithTypeAndName new_args = arguments;
        new_args[0] = {variant_column.getVariantPtrByGlobalDiscriminator(*single_discr), variant_types[*single_discr], ""};
        auto res = nested_convert(new_args, result_type);
        return res ? res : result_type->createColumnConstWithDefaultValue(input_rows_count);
    }

    /// Optimization: if there is only one variant but with NULLs, convert the variant
    /// and expand the result back to the original size.
    if (auto single_discr = variant_column.getGlobalDiscriminatorOfOneNoneEmptyVariant())
    {
        if (throw_on_null)
            throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
                "Cannot convert NULL value to non-Nullable type");

        auto global_discr = *single_discr;
        auto local_discr = variant_column.localDiscriminatorByGlobal(global_discr);
        const auto & local_discriminators = variant_column.getLocalDiscriminators();

        /// Build filter: 1 for variant rows, 0 for NULL rows.
        PaddedPODArray<UInt8> filter;
        filter.reserve(input_rows_count);
        for (size_t i = 0; i != input_rows_count; ++i)
            filter.push_back(local_discriminators[i] == local_discr);

        /// Convert the single variant column directly (it's already compact).
        ColumnsWithTypeAndName new_args = arguments;
        new_args[0] = {variant_column.getVariantPtrByGlobalDiscriminator(global_discr), variant_types[global_discr], ""};
        /// Filter other arguments to match non-NULL rows.
        size_t variant_size = variant_column.getVariantPtrByGlobalDiscriminator(global_discr)->size();
        for (size_t i = 1; i < new_args.size(); ++i)
            new_args[i].column = new_args[i].column->filter(filter, variant_size);

        auto nested_result = nested_convert(new_args, result_type);
        if (!nested_result)
        {
            auto res = result_type->createColumn();
            res->insertManyDefaults(input_rows_count);
            return res;
        }

        nested_result = nested_result->convertToFullColumnIfConst();

        /// Expand the result back to original size, filling filtered-out rows with defaults.
        /// nested_convert may return the input variant subcolumn unchanged (e.g. toString of a
        /// String variant), so nested_result can alias it; mutate() clones when shared, unlike
        /// assumeMutable() which would expand the shared subcolumn in place and corrupt the source.
        auto mutable_result = IColumn::mutate(std::move(nested_result));
        mutable_result->expand(filter, false);
        return mutable_result;
    }

    /// General case: multiple variants. Convert each variant separately and assemble row-by-row.
    const auto & local_discriminators = variant_column.getLocalDiscriminators();
    const auto & offsets = variant_column.getOffsets();

    VectorWithMemoryTracking<ColumnPtr> cast_variant_columns(variant_types.size());
    VectorWithMemoryTracking<bool> cast_variant_columns_is_const(variant_types.size(), false);
    for (size_t i = 0; i != variant_types.size(); ++i)
    {
        if (variant_column.getVariantPtrByGlobalDiscriminator(i)->empty())
            continue;

        ColumnsWithTypeAndName new_args = arguments;
        new_args[0] = {variant_column.getVariantPtrByGlobalDiscriminator(i), variant_types[i], ""};

        /// Filter secondary arguments to match the compact variant subcolumn.
        if (new_args.size() > 1)
        {
            auto local_discr = variant_column.localDiscriminatorByGlobal(static_cast<UInt8>(i));
            PaddedPODArray<UInt8> variant_filter;
            variant_filter.reserve(input_rows_count);
            for (size_t row = 0; row != input_rows_count; ++row)
                variant_filter.push_back(local_discriminators[row] == local_discr);
            size_t variant_size = variant_column.getVariantPtrByGlobalDiscriminator(i)->size();
            for (size_t j = 1; j < new_args.size(); ++j)
                new_args[j].column = new_args[j].column->filter(variant_filter, variant_size);
        }

        cast_variant_columns[i] = nested_convert(new_args, result_type);
        if (cast_variant_columns[i] && isColumnConst(*cast_variant_columns[i]))
        {
            cast_variant_columns[i] = assert_cast<const ColumnConst &>(*cast_variant_columns[i]).getDataColumnPtr();
            cast_variant_columns_is_const[i] = true;
        }
    }

    /// Different variants may have converted to the same target type but with different nullability
    /// under accurateCastOrNull; unify them so the result column type matches every column we insert from.
    unifyConvertedColumnsNullability({&cast_variant_columns});
    auto res = cloneEmptyFromFirstConvertedColumn(cast_variant_columns);
    if (!res)
        res = result_type->createColumn();
    res->reserve(input_rows_count);
    for (size_t i = 0; i != input_rows_count; ++i)
    {
        auto global_discr = variant_column.globalDiscriminatorByLocal(local_discriminators[i]);
        if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        {
            if (throw_on_null)
                throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
                    "Cannot convert NULL value to non-Nullable type");
            res->insertDefault();
        }
        else
        {
            if (cast_variant_columns[global_discr])
            {
                size_t offset = cast_variant_columns_is_const[global_discr] ? 0 : offsets[i];
                res->insertFrom(*cast_variant_columns[global_discr], offset);
            }
            else
            {
                res->insertDefault();
            }
        }
    }

    return res;
}

}

namespace detail
{

ExecutableFunctionPtr FunctionCast::prepare(const ColumnsWithTypeAndName & /*sample_columns*/) const
{
    try
    {
        return std::make_unique<ExecutableFunctionCast>(
            prepareUnpackDictionaries(
                getArgumentTypes()[0], getResultType(), /*report_failures_as_null=*/ false, nulls_from_source_only),
            cast_name,
            diagnostic);
    }
    catch (Exception & e)
    {
        if (diagnostic)
            e.addMessage("while converting source column " + backQuoteIfNeed(diagnostic->column_from) +
                         " to destination column " + backQuoteIfNeed(diagnostic->column_to));
        throw;
    }
}

/// `adaptor` of `function`, which converts the nested column of a `Nullable` source with its null map when `skips_source_nulls`:
/// the conversion can throw on a value, and the value under a NULL is any value.
template <typename Function>
static FunctionCast::WrapperType createConvertFunctionAdaptor(std::shared_ptr<Function> function, FunctionCast::WrapperType adaptor, bool skips_source_nulls)
{
    if (!skips_source_nulls)
        return adaptor;

    return [adaptor, function](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t input_rows_count) -> ColumnPtr
    {
        if (nullable_source)
        {
            if (auto null_map = nullable_source->tryGetNullMapData())
                return function->executeNestedOfNullable(arguments, result_type, input_rows_count, null_map->data());
        }
        return adaptor(arguments, result_type, nullable_source, input_rows_count);
    };
}

template <typename ToDataType>
FunctionCast::WrapperType FunctionCast::createWrapper(const DataTypePtr & from_type, const ToDataType * const to_type, bool requested_result_is_nullable) const
{
    const TypeIndex source_type_index = from_type->getTypeId();
    /// An `Enum8`/`Enum16` column is the `ColumnVector<Int8>`/`ColumnVector<Int16>` holding its
    /// underlying values, so the accurate path can dispatch it as that integer.
    TypeIndex from_type_index = source_type_index;
    if (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
    {
        if (source_type_index == TypeIndex::Enum8)
            from_type_index = TypeIndex::Int8;
        else if (source_type_index == TypeIndex::Enum16)
            from_type_index = TypeIndex::Int16;
    }
    WhichDataType which(from_type_index);
    TypeIndex to_type_index = to_type->getTypeId();
    WhichDataType to(to_type_index);
    bool can_apply_accurate_cast = (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
        && (which.isInt() || which.isUInt() || which.isFloat()
            || (which.isDecimal() && (to.isInt() || to.isUInt())));
    /// `Time` and `Time64` share the accurate temporal path: widening an exact `Time` value to
    /// `Time64(0)` must not change what `accurateCast` accepts.
    can_apply_accurate_cast |= (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
        && which.isTimeOrTime64() && (to.isTime() || to.isDateOrDate32() || to.isDateTimeOrDateTime64());
    can_apply_accurate_cast |= (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
        && ((to.isDateTime() && (which.isDateOrDate32() || which.isDateTime64()))
            || (to.isDate() && (which.isDate32() || which.isDateTime() || which.isDateTime64())));
    can_apply_accurate_cast |= (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
        && which.isStringOrFixedString() && to.isInteger();

    if (requested_result_is_nullable && (which.isString() || (cast_type == CastType::accurateOrNull && which.isFixedString())))
    {
        /// A text cast asked for a `Nullable` result reports parse failures as NULL, and a `FixedString` one
        /// does so only under `accurateCastOrNull`.
        FunctionPtr function;
        switch (settings.cast_string_to_date_time_mode)
        {
            case FormatSettings::DateTimeInputFormat::Basic:
                function = FunctionConvertFromString<ToDataType, FunctionCastName, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::Basic>::createFromSettings(settings);
                break;
            case FormatSettings::DateTimeInputFormat::BestEffort:
                function = FunctionConvertFromString<ToDataType, FunctionCastName, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>::createFromSettings(settings);
                break;
            case FormatSettings::DateTimeInputFormat::BestEffortUS:
                function = FunctionConvertFromString<ToDataType, FunctionCastName, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffortUS>::createFromSettings(settings);
                break;
        }
        return createFunctionAdaptor(function, from_type);
    }
    else if (!can_apply_accurate_cast)
    {
        auto function = std::make_shared<typename FunctionTo<ToDataType>::Type>(settings);
        return createConvertFunctionAdaptor(
            function, createFunctionAdaptor(function, from_type),
            conversionCanRejectValue(*from_type, *to_type, settings.date_time_overflow_behavior));
    }

    /// Only a conversion asked for a nullable result reports a failure as NULL, see prepareUnpackDictionaries.
    const bool reports_failures = requested_result_is_nullable && cast_type == CastType::accurateOrNull;

    return [this, from_type_index, source_type_index, to_type, reports_failures]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * column_nullable, size_t input_rows_count)
    {
        ColumnPtr result_column;
        auto res = callOnIndexAndDataType<ToDataType>(from_type_index, [&](const auto & types) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using LeftDataType = typename Types::LeftType;
            using RightDataType = typename Types::RightType;

            if constexpr (IsDataTypeNumber<LeftDataType> || is_any_of<LeftDataType, DataTypeTime, DataTypeTime64>
                || (IsDataTypeDecimal<LeftDataType> && !is_any_of<LeftDataType, DataTypeDateTime64, DataTypeTime64>
                    && IsDataTypeNumber<RightDataType>))
            {
                if constexpr (IsDataTypeDateOrDateTimeOrTime<RightDataType>)
                {
#define GENERATE_OVERFLOW_MODE_CASE(OVERFLOW_MODE, ADDITIONS) \
case FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE: \
    result_column \
        = ConvertImpl<LeftDataType, RightDataType, FunctionCastName, FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE>:: \
            execute(arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, ADDITIONS()); \
    break;
                    if (!reports_failures)
                    {
                        switch (settings.date_time_overflow_behavior)
                        {
                            GENERATE_OVERFLOW_MODE_CASE(Throw, DateTimeAccurateConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Ignore, DateTimeAccurateConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Saturate, DateTimeAccurateConvertStrategyAdditions)
                        }
                    }
                    else
                    {
                        switch (settings.date_time_overflow_behavior)
                        {
                            GENERATE_OVERFLOW_MODE_CASE(Throw, DateTimeAccurateOrNullConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Ignore, DateTimeAccurateOrNullConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Saturate, DateTimeAccurateOrNullConvertStrategyAdditions)
                        }
                    }
#undef GENERATE_OVERFLOW_MODE_CASE

                    return true;
                }
                else if constexpr (IsDataTypeNumber<RightDataType>)
                {
                    if (!reports_failures)
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateConvertStrategyAdditions());
                    }
                    else
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateOrNullConvertStrategyAdditions());
                    }

                    return true;
                }
                /// IPv4/IPv6 are not DataTypeNumber, so without this arm the accurate casts fall through
                /// below and never examine the value, unlike the plain CAST of the same pair.
                else if constexpr (
                    (std::is_same_v<RightDataType, DataTypeIPv4>
                        && is_any_of<LeftDataType, DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64>)
                    || (std::is_same_v<RightDataType, DataTypeIPv6> && std::is_same_v<LeftDataType, DataTypeUInt128>))
                {
                    if (!reports_failures)
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateConvertStrategyAdditions());
                    }
                    else
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateOrNullConvertStrategyAdditions());
                    }

                    return true;
                }
            }
            else if constexpr (is_any_of<LeftDataType, DataTypeDate, DataTypeDate32, DataTypeDateTime, DataTypeDateTime64>
                && is_any_of<RightDataType, DataTypeDate, DataTypeDateTime> && !std::is_same_v<LeftDataType, RightDataType>)
            {
                /// The range is checked up front, and only `Ignore` converts every value in range exactly.
                using Convert = ConvertImpl<LeftDataType, RightDataType, FunctionCastName, FormatSettings::DateTimeOverflowBehavior::Ignore>;
                if (!reports_failures)
                    result_column = Convert::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings,
                        DateTimeAccurateConvertStrategyAdditions());
                else
                    result_column = Convert::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings,
                        DateTimeAccurateOrNullConvertStrategyAdditions());

                return true;
            }
            else if constexpr (IsDataTypeStringOrFixedString<LeftDataType>)
            {
                if constexpr (IsDataTypeNumber<RightDataType>)
                {
                    chassert(cast_type != CastType::nonAccurate && !reports_failures);
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments,
                        result_type,
                        input_rows_count,
                        BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                        settings,
                        AccurateConvertStrategyAdditions());
                }
                return true;
            }

            return false;
        });

        /// Additionally check if callOnIndexAndDataType wasn't called at all.
        if (!res)
        {
            if (reports_failures)
            {
                auto nullable_column_wrapper = FunctionCast::createToNullableColumnWrapper();
                return nullable_column_wrapper(arguments, result_type, column_nullable, input_rows_count);
            }
            else
            {
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE,
                    "Conversion from {} to {} is not supported",
                    source_type_index, to_type->getName());
            }
        }

        return result_column;
    };
}

FunctionCast::WrapperType FunctionCast::createStringParsingWrapper(bool requested_result_is_nullable) const
{
    return [this, requested_result_is_nullable](
        ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type,
        const ColumnNullable * column_nullable, size_t input_rows_count) -> ColumnPtr
    {
        /// `Nullable` cannot wrap a `SimpleAggregateFunction`, so its storage type parses the text.
        const auto parsing_type = requested_result_is_nullable ? makeNullable(getSimpleAggregateFunctionStorageType(result_type)) : result_type;
        if (requested_result_is_nullable && cast_type == CastType::accurateOrNull)
            return ConvertImplGenericFromString<false>::execute(
                arguments, parsing_type, column_nullable, input_rows_count, settings);
        return ConvertImplGenericFromString<true>::execute(
            arguments, parsing_type, column_nullable, input_rows_count, settings);
    };
}

FunctionCast::WrapperType FunctionCast::createUInt8ToBoolWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type) const
{
    return [from_type, to_type] (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t /*input_rows_count*/) -> ColumnPtr
    {
        /// Special case when we convert UInt8 column to Bool column.
        /// both columns have type UInt8, but we shouldn't use identity wrapper,
        /// because Bool column can contain only 0 and 1.
        auto res_column = to_type->createColumn();
        const auto & data_from = checkAndGetColumn<ColumnUInt8>(*arguments[0].column).getData();
        auto & data_to = assert_cast<ColumnUInt8 *>(res_column.get())->getData();
        data_to.resize(data_from.size());
        for (size_t i = 0; i != data_from.size(); ++i)
            data_to[i] = static_cast<bool>(data_from[i]);
        return res_column;
    };
}

FunctionCast::WrapperType FunctionCast::createStringWrapper(const DataTypePtr & from_type) const
{
    FunctionPtr function = FunctionToString::createFromSettings(settings);
    return createFunctionAdaptor(function, from_type);
}

FunctionCast::WrapperType FunctionCast::createFixedStringWrapper(const DataTypePtr & from_type, const size_t N, bool requested_result_is_nullable) const
{
    if (!isStringOrFixedString(from_type))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CAST AS FixedString is only implemented for types String and FixedString");

    /// Return NULL instead of throwing when a nullable result is requested: an explicitly Nullable target
    /// (e.g. CAST('abc', 'Nullable(FixedString(2))')), or accurateCastOrNull, whose result is Nullable.
    bool exception_mode_null = requested_result_is_nullable;
    return [exception_mode_null, N] (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t /*input_rows_count*/)
    {
        if (exception_mode_null)
            return FunctionToFixedString::executeForN<ConvertToFixedStringExceptionMode::Null>(arguments, N);
        else
            return FunctionToFixedString::executeForN<ConvertToFixedStringExceptionMode::Throw>(arguments, N);
    };
}

#define GENERATE_INTERVAL_CASE(INTERVAL_KIND) \
        case IntervalKind::Kind::INTERVAL_KIND: \
        { \
            auto function = std::make_shared<FunctionConvert<DataTypeInterval, NameToInterval##INTERVAL_KIND, PositiveMonotonicity>>(settings); \
            return createConvertFunctionAdaptor( \
                function, createFunctionAdaptor(function, from_type), \
                conversionCanRejectValue(*from_type, DataTypeInterval(kind), settings.date_time_overflow_behavior)); \
        }

FunctionCast::WrapperType FunctionCast::createIntervalWrapper(const DataTypePtr & from_type, IntervalKind kind) const
{
    switch (kind.getKind())
    {
        GENERATE_INTERVAL_CASE(Nanosecond)
        GENERATE_INTERVAL_CASE(Microsecond)
        GENERATE_INTERVAL_CASE(Millisecond)
        GENERATE_INTERVAL_CASE(Second)
        GENERATE_INTERVAL_CASE(Minute)
        GENERATE_INTERVAL_CASE(Hour)
        GENERATE_INTERVAL_CASE(Day)
        GENERATE_INTERVAL_CASE(Week)
        GENERATE_INTERVAL_CASE(Month)
        GENERATE_INTERVAL_CASE(Quarter)
        GENERATE_INTERVAL_CASE(Year)
    }
    throw Exception{ErrorCodes::CANNOT_CONVERT_TYPE, "Conversion to unexpected IntervalKind: {}", kind.toString()};
}

#undef GENERATE_INTERVAL_CASE

template <typename ToDataType>
requires IsDataTypeDecimal<ToDataType>
FunctionCast::WrapperType FunctionCast::createDecimalWrapper(const DataTypePtr & from_type, const ToDataType * to_type, bool requested_result_is_nullable) const
{
    TypeIndex type_index = from_type->getTypeId();
    UInt32 scale = to_type->getScale();

    WhichDataType which(type_index);
    /// A 128- or 256-bit integer is admitted like the native widths: `ConvertImpl` routes it through the same
    /// overflow-aware transforms that `toDecimal*`, `toDateTime64` and `toTime64` use. Otherwise
    /// `CAST(toInt256(1), 'Decimal256(0)')` or `CAST(toUInt128(1), 'DateTime64(3)')` is rejected while the
    /// corresponding `to*` function succeeds, and `accurateCastOrNull` / `accurateCastOrDefault` report a
    /// representable value as NULL / the default.
    bool ok = which.isInt() || which.isUInt()
        || which.isDecimal() || which.isFloat() || which.isDateOrDate32() || which.isDateTime() || which.isDateTime64()
        || which.isTime() || which.isTime64() || which.isStringOrFixedString();
    const bool reports_failures = requested_result_is_nullable && cast_type == CastType::accurateOrNull;
    if (!ok)
    {
        if (reports_failures)
            return createToNullableColumnWrapper();
        else
            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Conversion from {} to {} is not supported",
                from_type->getName(), to_type->getName());
    }

    const bool skips_source_nulls = conversionCanRejectValue(*from_type, *to_type, settings.date_time_overflow_behavior);

    return [this, type_index, scale, to_type, requested_result_is_nullable, reports_failures, skips_source_nulls]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *column_nullable, size_t input_rows_count)
    {
        /// The conversion skips the values under the NULLs of the source, where it can throw.
        const UInt8 * source_null_map = nullptr;
        if (skips_source_nulls && column_nullable)
        {
            if (auto null_map = column_nullable->tryGetNullMapData())
                source_null_map = null_map->data();
        }

        ColumnPtr result_column;
        auto res = callOnIndexAndDataType<ToDataType>(type_index, [&](const auto & types) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using LeftDataType = typename Types::LeftType;
            using RightDataType = typename Types::RightType;

            /// `DateTime64` and `Time64` are `Decimal` carriers, so tell a plain `Decimal` source apart from them.
            static constexpr bool left_is_plain_decimal
                = IsDataTypeDecimal<LeftDataType> && !IsDataTypeDateOrDateTimeOrTime<LeftDataType>;

            if constexpr (IsDataTypeDecimalOrNumber<LeftDataType> && IsDataTypeDecimalOrNumber<RightDataType> && !(std::is_same_v<DataTypeDateTime64, RightDataType> || std::is_same_v<DataTypeTime64, RightDataType>))
            {
                if (!reports_failures && cast_type != CastType::nonAccurate)
                {
                    AccurateConvertStrategyAdditions additions;
                    additions.scale = scale;
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                    return true;
                }
                else if (reports_failures)
                {
                    AccurateOrNullConvertStrategyAdditions additions;
                    additions.scale = scale;
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                    return true;
                }
            }
            else if constexpr ((IsDataTypeNumber<LeftDataType> || left_is_plain_decimal || IsDataTypeDateOrDateTimeOrTime<LeftDataType>)
                && (std::is_same_v<RightDataType, DataTypeDateTime64> || std::is_same_v<RightDataType, DataTypeTime64>))
            {
                /// These are the conversions handled by this wrapper that can overflow the target: the whole-seconds
                /// value of the source does not always fit the `Int64` ticks of the target (a scale-9 `DateTime64`
                /// ends at 2262-04-11, and `Time64` holds at most 999:59:59), so `date_time_overflow_behavior` has to
                /// reach the transform - unlike the other branches here, which cannot lose a value and therefore use
                /// the default mode.
                if constexpr (IsDataTypeNumber<LeftDataType> || left_is_plain_decimal
                    || (std::is_same_v<LeftDataType, DataTypeDate32> && std::is_same_v<RightDataType, DataTypeDateTime64>)
                    || (std::is_same_v<LeftDataType, DataTypeDateTime64> && std::is_same_v<RightDataType, DataTypeDateTime64>)
                    || (std::is_same_v<LeftDataType, DataTypeDateTime64> && std::is_same_v<RightDataType, DataTypeTime64>)
                    || std::is_same_v<LeftDataType, DataTypeTime64>)
                {
                    /// `accurateCast` rejects an unrepresentable value regardless of the overflow mode, and
                    /// `accurateCastOrNull` reports it as NULL, so neither of them may reach the mode-specific
                    /// transform, which would throw or clamp: the accurate additions check the range up front.
                    /// `Date32` is the only whole-day or whole-second source that can overflow the target - the
                    /// others stay inside the representable window of every scale - so it needs the same treatment.
                    /// A `DateTime64` source needs it as well: widening the scale of a value outside the target's
                    /// window (a scale-0 value in the year 2299 has no scale-9 representation) overflows the ticks.
                    /// A plain `Decimal` source is a count of seconds just like a number, only with a fractional
                    /// part, so it belongs to the same family: `CAST('10500000000.1' AS Decimal64(1))` has no
                    /// scale-9 `DateTime64` representation either.
                    /// A `Time64` source needs it for the same reason as a `DateTime64` one - widening the scale of
                    /// a large value overflows the ticks - and it is also the path that keeps an accurate `Time64`
                    /// cast parameterized by the target scale.
                    /// `DateTime64` to `Time64` projects the value to the seconds of the local day, which always fits,
                    /// but a reduction of the scale drops a part of the fraction, and an accurate cast must reject
                    /// such a lossy conversion instead of truncating it like `CAST` does.
                    if (!reports_failures && cast_type != CastType::nonAccurate)
                    {
                        AccurateConvertStrategyAdditions additions;
                        additions.scale = scale;
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                        return true;
                    }
                    else if (reports_failures)
                    {
                        AccurateOrNullConvertStrategyAdditions additions;
                        additions.scale = scale;
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                        return true;
                    }
                }

                /// The remaining date and time sources cannot lose a value, so the overflow mode is irrelevant
                /// for them; still, keep `accurateCastOrNull` out of the `throw` mode, which reports an
                /// unrepresentable value as an exception instead of NULL.
                if (cast_type != CastType::accurateOrNull)
                {
#define GENERATE_OVERFLOW_MODE_CASE(OVERFLOW_MODE) \
    case FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE: \
        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName, FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE>::execute( \
            arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, scale, source_null_map); \
        break;
                    switch (settings.date_time_overflow_behavior)
                    {
                        GENERATE_OVERFLOW_MODE_CASE(Throw)
                        GENERATE_OVERFLOW_MODE_CASE(Ignore)
                        GENERATE_OVERFLOW_MODE_CASE(Saturate)
                    }
#undef GENERATE_OVERFLOW_MODE_CASE

                    return true;
                }
            }
            else if constexpr (is_any_of<LeftDataType, DataTypeString, DataTypeFixedString>)
            {
                if (requested_result_is_nullable
                    && (cast_type == CastType::accurateOrNull || std::is_same_v<LeftDataType, DataTypeString>))
                {
                    /// Consistent with `CAST(Nullable(String) AS Nullable(Numbers))`: when converting to a
                    /// `Nullable` type, we apply a different parsing rule, which does not throw an exception
                    /// but returns NULL in case of malformed input. Ordinary `FixedString` casts retain
                    /// strict parsing even for nullable destinations, and only `accurateCastOrNull` parses
                    /// them this way.
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertReturnNullOnErrorTag, settings, scale);

                    return true;
                }
            }

            result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, scale, source_null_map);

            return true;
        });

        /// Additionally check if callOnIndexAndDataType wasn't called at all.
        if (!res)
        {
            if (reports_failures)
            {
                auto nullable_column_wrapper = FunctionCast::createToNullableColumnWrapper();
                return nullable_column_wrapper(arguments, result_type, column_nullable, input_rows_count);
            }
            else
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE,
                    "Conversion from {} to {} is not supported",
                    type_index, to_type->getName());
        }

        return result_column;
    };
}

FunctionCast::WrapperType FunctionCast::createAggregateFunctionWrapper(
    const DataTypePtr & from_type_untyped, const DataTypeAggregateFunction * to_type, bool requested_result_is_nullable) const
{
    /// Conversion from String through parsing.
    if (checkAndGetDataType<DataTypeString>(from_type_untyped.get()))
    {
        return [this](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * column_nullable, size_t input_rows_count) -> ColumnPtr
        {
            return ConvertImplGenericFromString<true>::execute(arguments, result_type, column_nullable, input_rows_count, settings);
        };
    }
    else if (const auto * agg_type = checkAndGetDataType<DataTypeAggregateFunction>(from_type_untyped.get()))
    {
        if (agg_type->getFunction()->haveSameStateRepresentation(*to_type->getFunction()))
        {
            /// The states are shared as they are, but the result column must take the state version
            /// of the target type (e.g. `AggregateFunction(1, uniq, UInt64)`), because the version
            /// affects how the states are serialized on a later round trip through an arena.
            return [function = to_type->getFunction(), version = to_type->getVersionIfExplicit()](
                       ColumnsWithTypeAndName & arguments,
                       const DataTypePtr & /* result_type */,
                       const ColumnNullable * /* nullable_source */,
                       size_t /*input_rows_count*/) -> ColumnPtr
            {
                const auto & argument_column = arguments.front();
                const auto * col_agg = checkAndGetColumn<ColumnAggregateFunction>(argument_column.column.get());
                if (col_agg)
                {
                    auto new_col_agg = ColumnAggregateFunction::create(*col_agg);
                    new_col_agg->set(function, version);
                    return new_col_agg;
                }
                else
                {
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Illegal column {} for function CAST AS AggregateFunction",
                        argument_column.column->getName());
                }
            };
        }
    }

    if (cast_type == CastType::accurateOrNull && requested_result_is_nullable)
        return createToNullableColumnWrapper();
    else
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Conversion from {} to {} is not supported",
            from_type_untyped->getName(), to_type->getName());
}

namespace
{

/// The number of `Array` dimensions of a type as `CAST` sees it. It is a range rather than a single
/// number, because `Map(K, V)` is physically an `Array(Tuple(K, V))` and `CAST` converts between the
/// two spellings: a `Map` can be matched either by another `Map`, contributing no dimension of its
/// own, or by the `Array(Tuple(K, V))` it stands for, contributing one. A `Tuple` adds no dimension,
/// hence a `Map` is at most one dimension whatever its value type is.
///
/// The array spelling is how a `Map` constant is written down when the analyzer serializes a query
/// for a remote server: `ConstantNode::toASTImpl` renders the field as an array of tuples and wraps
/// it into `_CAST(..., 'Array(Map(K, V))')`.
struct DimensionsRange
{
    size_t min;
    size_t max;
};

DimensionsRange getNumberOfDimensionsForCast(const IDataType & type)
{
    if (const auto * type_array = typeid_cast<const DataTypeArray *>(&type))
    {
        const DimensionsRange nested = getNumberOfDimensionsForCast(*type_array->getNestedType());
        return {nested.min + 1, nested.max + 1};
    }
    if (typeid_cast<const DataTypeMap *>(&type))
        return {0, 1};
    return {0, 0};
}

/// The nesting depths have to be reconcilable under some spelling of the `Map`s the two types
/// contain. This rejects a genuine depth mismatch, such as `Array(String)` to `Array(Array(String))`,
/// before an element wrapper does something unexpected with it (`CAST` from a `String` parses it).
/// Anything else is left to the element wrappers, which name the types that cannot be converted.
bool canHaveSameNumberOfDimensions(const IDataType & from, const IDataType & to)
{
    const DimensionsRange from_dimensions = getNumberOfDimensionsForCast(from);
    const DimensionsRange to_dimensions = getNumberOfDimensionsForCast(to);
    return from_dimensions.min <= to_dimensions.max && to_dimensions.min <= from_dimensions.max;
}

bool isGeometryToMultiGeometry(const IDataType & from, const IDataType & to)
{
    const auto * from_name = from.getCustomName();
    const auto * to_name = to.getCustomName();
    if (!from_name || !to_name)
        return false;

    const String from_geometry = from_name->getName();
    const String to_geometry = to_name->getName();
    return (from_geometry == "Point" && to_geometry == "MultiPoint")
        || (from_geometry == "LineString" && to_geometry == "MultiLineString")
        || (from_geometry == "Polygon" && to_geometry == "MultiPolygon");
}

bool isGeometryToMultiGeometryUnderArrays(const IDataType & from, const IDataType & to)
{
    if (isGeometryToMultiGeometry(from, to))
        return true;

    if (const auto * from_nullable = typeid_cast<const DataTypeNullable *>(&from))
        return isGeometryToMultiGeometryUnderArrays(*from_nullable->getNestedType(), to);

    /// Some alternative is promoted, and every other one already has the depth of `to`.
    if (const auto * from_variant = typeid_cast<const DataTypeVariant *>(&from))
    {
        bool has_promoted_alternative = false;
        for (const auto & alternative : from_variant->getVariants())
        {
            if (isGeometryToMultiGeometryUnderArrays(*alternative, to))
                has_promoted_alternative = true;
            else if (!canHaveSameNumberOfDimensions(*alternative, to))
                return false;
        }
        return has_promoted_alternative;
    }

    const auto * from_array = typeid_cast<const DataTypeArray *>(&from);
    const auto * to_array = typeid_cast<const DataTypeArray *>(&to);
    return from_array && to_array && isGeometryToMultiGeometryUnderArrays(*from_array->getNestedType(), *to_array->getNestedType());
}

}

FunctionCast::WrapperType FunctionCast::createArrayWrapper(const DataTypePtr & from_type_untyped, const DataTypeArray & to_type) const
{
    /// A single geometry becomes a collection of one element.
    if (isGeometryToMultiGeometry(*from_type_untyped, to_type))
    {
        return [](ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
        {
            auto offsets = ColumnArray::ColumnOffsets::create(input_rows_count);
            iota(offsets->getData().data(), input_rows_count, ColumnArray::Offset(1));
            return ColumnArray::create(arguments.front().column, std::move(offsets));
        };
    }

    /// Conversion from String through parsing.
    if (checkAndGetDataType<DataTypeString>(from_type_untyped.get()))
    {
        return [this](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * column_nullable, size_t input_rows_count) -> ColumnPtr
        {
            return ConvertImplGenericFromString<true>::execute(arguments, result_type, column_nullable, input_rows_count, settings);
        };
    }

    /// Convert from QBit by reconstructing the original vector from the bit-transposed representation.
    if (const auto * from_type_qbit = checkAndGetDataType<DataTypeQBit>(from_type_untyped.get()))
    {
        switch (from_type_qbit->getElementSize())
        {
            case 8:
                return createQBitToArrayWrapper<Int8>(*from_type_qbit, to_type);
            case 16:
                return createQBitToArrayWrapper<BFloat16>(*from_type_qbit, to_type);
            case 32:
                return createQBitToArrayWrapper<Float32>(*from_type_qbit, to_type);
            case 64:
                return createQBitToArrayWrapper<Float64>(*from_type_qbit, to_type);
            default:
                UNREACHABLE();
        }
    }

    DataTypePtr from_type_holder;
    const auto * from_type = checkAndGetDataType<DataTypeArray>(from_type_untyped.get());
    const auto * from_type_map = checkAndGetDataType<DataTypeMap>(from_type_untyped.get());

    /// Convert from Map
    if (from_type_map)
    {
        /// Recreate array of unnamed tuples because otherwise it may work
        /// unexpectedly while converting to array of named tuples.
        from_type_holder = from_type_map->getNestedTypeWithUnnamedTuple();
        from_type = assert_cast<const DataTypeArray *>(from_type_holder.get());
    }

    if (!from_type)
    {
        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "CAST AS Array can only be performed between same-dimensional Array, Map or String types");
    }

    DataTypePtr from_nested_type = from_type->getNestedType();

    /// In query SELECT CAST([] AS Array(Array(String))) from type is Array(Nothing)
    bool from_empty_array = isNothing(from_nested_type);

    if (!canHaveSameNumberOfDimensions(*from_type, to_type) && !from_empty_array && !isGeometryToMultiGeometryUnderArrays(*from_type, to_type))
        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "CAST AS Array can only be performed between same-dimensional array types");

    const DataTypePtr & to_nested_type = to_type.getNestedType();

    /// Prepare nested type conversion
    const auto nested_function = prepareUnpackDictionaries(from_nested_type, to_nested_type);

    return [nested_function, from_nested_type, to_nested_type](
            ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable * /*nullable_source*/, size_t /*input_rows_count*/) -> ColumnPtr
    {
        const auto & argument_column = arguments.front();

        const ColumnArray * col_array = nullptr;

        if (const ColumnMap * col_map = checkAndGetColumn<ColumnMap>(argument_column.column.get()))
            col_array = &col_map->getNestedColumn();
        else
            col_array = checkAndGetColumn<ColumnArray>(argument_column.column.get());

        if (col_array)
        {
            /// create columns for converting nested column containing original and result columns
            ColumnsWithTypeAndName nested_columns{{ col_array->getDataPtr(), from_nested_type, "" }};

            /// convert nested column
            /// Don't propagate nullable_source into array elements — the inner data column
            /// has a different size (total elements vs. number of rows), which would cause
            /// "ColumnNullable is not compatible with original" in createStringToEnumWrapper.
            auto result_column = nested_function(nested_columns, to_nested_type, nullptr, nested_columns.front().column->size());

            /// set converted nested column to result
            return ColumnArray::create(result_column, col_array->getOffsetsPtr());
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Illegal column {} for function CAST AS Array",
                argument_column.column->getName());
        }
    };
}

FunctionCast::ElementWrappers FunctionCast::getElementWrappers(const DataTypes & from_element_types, const DataTypes & to_element_types) const
{
    ElementWrappers element_wrappers;
    element_wrappers.reserve(from_element_types.size());

    /// Create conversion wrapper for each element in tuple
    for (size_t i = 0; i < from_element_types.size(); ++i)
    {
        const DataTypePtr & from_element_type = from_element_types[i];
        const DataTypePtr & to_element_type = to_element_types[i];
        element_wrappers.push_back(prepareUnpackDictionaries(from_element_type, to_element_type));
    }

    return element_wrappers;
}

/// For `accurateCastOrNull` to a tuple, returns the null map of the rows where the conversion of an element
/// failed. A failure at any element makes the conversion of the tuple inaccurate, so the whole tuple is NULL.
/// - An element type that cannot hold NULL fails on every NULL: one that the conversion reports by wrapping
///   the element in `Nullable`, which is removed from `converted_columns`, and one of the source element.
/// - An element type that can hold NULL (`Nullable`, `LowCardinality(Nullable)`, `Variant` or `Dynamic`)
///   keeps the NULLs of its source element as values, so only the NULLs that the conversion adds are
///   failures. These column kinds encode NULLs differently, and `getOuterNullMap` reads each of them.
/// - An element without a source element never fails, even when its default value is NULL: casting
///   `Tuple(a Int32)` to `Tuple(a Float32, b Nullable(UInt8))` fills `b` with NULL.
static ColumnPtr extractTupleElementConversionFailures(
    Columns & converted_columns,
    const DataTypes & to_element_types,
    const ColumnTuple & source,
    const VectorWithMemoryTracking<std::optional<size_t>> & source_positions,
    size_t rows)
{
    auto failures_column = ColumnUInt8::create(rows, UInt8(0));
    auto & failures = failures_column->getData();

    for (size_t i = 0; i < converted_columns.size(); ++i)
    {
        if (!source_positions[i])
            continue;

        const ColumnPtr source_null_map = getOuterNullMap(*source.getColumns()[*source_positions[i]]);
        if (canContainNull(*to_element_types[i]))
        {
            /// A `Nullable` column without a null map has no NULLs, so no conversion failed.
            const ColumnPtr result_null_map = getOuterNullMap(*converted_columns[i]);
            if (!result_null_map)
                continue;

            const auto & result_nulls = assert_cast<const ColumnUInt8 &>(*result_null_map).getData();
            if (source_null_map)
            {
                const auto & source_nulls = assert_cast<const ColumnUInt8 &>(*source_null_map).getData();
                for (size_t row = 0; row < rows; ++row)
                    failures[row] |= static_cast<UInt8>(result_nulls[row] != 0) & !source_nulls[row];
            }
            else
            {
                for (size_t row = 0; row < rows; ++row)
                    failures[row] |= result_nulls[row];
            }
        }
        else
        {
            if (const auto * converted_nullable = checkAndGetColumn<ColumnNullable>(converted_columns[i].get()))
            {
                if (auto result_nulls = converted_nullable->tryGetNullMapData())
                {
                    for (size_t row = 0; row < rows; ++row)
                        failures[row] |= (*result_nulls)[row];
                }
                converted_columns[i] = converted_nullable->getNestedColumnPtr();
            }

            /// The conversion does not always report a NULL of the source element: a `Variant` or `Dynamic`
            /// source without a convertible row yields a plain column of default values.
            if (source_null_map)
            {
                const auto & source_nulls = assert_cast<const ColumnUInt8 &>(*source_null_map).getData();
                for (size_t row = 0; row < rows; ++row)
                    failures[row] |= source_nulls[row];
            }
        }
    }

    return failures_column;
}

FunctionCast::WrapperType FunctionCast::createTupleWrapper(
    const DataTypePtr & from_type_untyped, const DataTypeTuple * to_type, bool requested_result_is_nullable) const
{
    /// Under `accurateCastOrNull`, a tuple asked for a nullable result reports a failed conversion of any
    /// element as a NULL tuple. So it asks the conversions of its elements to report their failures as NULL
    /// (see `prepareUnpackDictionaries`). A tuple in an array or a map is not asked and converts strictly.
    const bool reports_failures = requested_result_is_nullable && cast_type == CastType::accurateOrNull;

    /// Conversion from String through parsing.
    if (checkAndGetDataType<DataTypeString>(from_type_untyped.get()))
        return createStringParsingWrapper(reports_failures);

    const auto * from_type = checkAndGetDataType<DataTypeTuple>(from_type_untyped.get());
    if (!from_type)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "CAST AS Tuple can only be performed between tuple types or from String.\n"
                        "Left type: {}, right type: {}", from_type_untyped->getName(), to_type->getName());

    const auto & from_element_types = from_type->getElements();
    const auto & to_element_types = to_type->getElements();

    const auto source_positions = getTupleCastElementPositions(*from_type, *to_type, settings.tuple_elements_matching);
    ElementWrappers element_wrappers;
    element_wrappers.reserve(to_element_types.size());
    for (size_t i = 0; i < to_element_types.size(); ++i)
    {
        if (source_positions[i])
            element_wrappers.emplace_back(
                prepareUnpackDictionaries(from_element_types[*source_positions[i]], to_element_types[i], reports_failures));
        else
            element_wrappers.emplace_back();
    }

    return [element_wrappers, from_element_types, to_element_types, source_positions, reports_failures]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable * nullable_source, size_t input_rows_count) -> ColumnPtr
    {
        const auto * col = arguments.front().column.get();

        size_t tuple_size = to_element_types.size();

        if (tuple_size == 0)
        {
            /// Preserve the number of rows for empty tuple columns. No need to wrap in `ColumnNullable` for
            /// `accurateCastOrNull`. The outer `prepareRemoveNullable` handles the `Nullable` wrapping via
            /// `wrapInNullable`.
            return ColumnTuple::create(col->size());
        }

        const ColumnTuple & column_tuple = typeid_cast<const ColumnTuple &>(*col);

        Columns converted_columns(tuple_size);

        /// Convert each mapped field and initialize added fields with their defaults.
        for (size_t i = 0; i < tuple_size; ++i)
        {
            if (source_positions[i])
            {
                const size_t source_position = *source_positions[i];
                ColumnsWithTypeAndName element = {{column_tuple.getColumns()[source_position], from_element_types[source_position], "" }};
                converted_columns[i] = element_wrappers[i](element, to_element_types[i], nullable_source, input_rows_count);
            }
            else
            {
                const auto & to_element_type = to_element_types[i];
                if (to_element_type->isDefaultInsertTrivial())
                {
                    converted_columns[i] = to_element_type->createColumn()->cloneResized(input_rows_count);
                }
                else
                {
                    auto column = to_element_type->createColumn();
                    to_element_type->insertManyDefaultsInto(*column, input_rows_count);
                    converted_columns[i] = std::move(column);
                }
            }
        }

        if (reports_failures)
        {
            auto failures = extractTupleElementConversionFailures(
                converted_columns, to_element_types, column_tuple, source_positions, input_rows_count);
            return ColumnNullable::create(ColumnTuple::create(converted_columns), failures);
        }

        return ColumnTuple::create(converted_columns);
    };
}

FunctionCast::WrapperType FunctionCast::createQBitWrapper(
    const DataTypePtr & from_type_untyped, const DataTypeQBit & to_type, bool requested_result_is_nullable) const
{
    const bool reports_failures = requested_result_is_nullable && cast_type == CastType::accurateOrNull;

    /// Conversion from String through parsing.
    if (checkAndGetDataType<DataTypeString>(from_type_untyped.get()))
    {
        return [this](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * column_nullable, size_t input_rows_count) -> ColumnPtr
        {
            return ConvertImplGenericFromString<true>::execute(arguments, result_type, column_nullable, input_rows_count, settings);
        };
    }

    const auto * from_qbit_type = checkAndGetDataType<DataTypeQBit>(from_type_untyped.get());
    const auto * from_array_type = checkAndGetDataType<DataTypeArray>(from_type_untyped.get());

    /// TODO: possible to add from Map to QBit too
    /// From another QBit
    if (from_qbit_type)
    {
        /// A QBit -> QBit cast keeps the dimension (the number of vector elements), but may change the element type
        /// and/or the stride (the number of stride groups). Changing the dimension would change the vector itself, so
        /// it is rejected. Identical types never reach here — they take createIdentityWrapper in prepareImpl.
        if (from_qbit_type->getDimension() != to_type.getDimension())
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "CAST AS between two QBits can only be performed if they have the same number of elements (dimension). "
                "From: {}, To: {}",
                from_qbit_type->getName(),
                to_type.getName());

        return createQBitToQBitWrapper(*from_qbit_type, to_type, reports_failures);
    }

    /// From Array to QBit
    if (from_array_type)
    {
        switch (to_type.getElementSize())
        {
            case 8:
                return createArrayToQBitWrapper<Int8>(*from_array_type, to_type, reports_failures);
            case 16:
                return createArrayToQBitWrapper<BFloat16>(*from_array_type, to_type, reports_failures);
            case 32:
                return createArrayToQBitWrapper<Float32>(*from_array_type, to_type, reports_failures);
            case 64:
                return createArrayToQBitWrapper<Float64>(*from_array_type, to_type, reports_failures);
            default:
                UNREACHABLE();
        }
    }

    if (reports_failures)
        return createToNullableColumnWrapper();

    throw Exception(
        ErrorCodes::TYPE_MISMATCH,
        "CAST AS QBit can only be performed from String, Array or another QBit. Left type: {}, right type: {}",
        from_type_untyped->getName(),
        to_type.getName());
}

template <typename FloatType>
ColumnPtr FunctionCast::convertArrayToQBit(
    ColumnsWithTypeAndName & arguments,
    const DataTypePtr &,
    const ColumnNullable * nullable_source,
    size_t n,
    size_t size,
    size_t stride)
{
    /// Note: the 8-bit word is `uint8_t` (not ClickHouse's `UInt8`, which is `char8_t` and does not satisfy `std::countr_zero`).
    using Word = std::conditional_t<
        sizeof(FloatType) == 1,
        uint8_t,
        std::conditional_t<sizeof(FloatType) == 2, UInt16, std::conditional_t<sizeof(FloatType) == 4, UInt32, UInt64>>>;

    ColumnPtr src_col = arguments.front().column;
    const auto * col_array = checkAndGetColumn<ColumnArray>(src_col.get());

    if (!col_array)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Unexpected column type {} for Array source when converting to QBit", src_col->getName());

    const auto & offsets = col_array->getOffsets();
    const auto & data = typeid_cast<const ColumnVector<FloatType> &>(col_array->getData()).getData();
    const size_t arrays_count = offsets.size();
    const size_t num_strides = n / stride;
    /// One FixedString per (stride group, bit plane), grouped as [group][bit].
    const size_t num_columns = size * num_strides;
    const size_t bytes_per_fixedstring = DataTypeQBit::bitsToBytes(stride);
    const size_t padded_stride = bytes_per_fixedstring * 8;

    /// Use the null map to skip NULL rows — their nested arrays may have default (empty) values
    /// that don't match the expected dimension, but the result will be masked by NULL anyway.
    std::optional<NullMapView> null_map;
    if (nullable_source)
        null_map = nullable_source->tryGetNullMapData();

    /// Verify array size matches expected QBit size (skip NULL rows)
    size_t prev_offset = 0;
    for (size_t row = 0; row < arrays_count; ++row)
    {
        size_t array_size = offsets[row] - prev_offset;
        if (!(null_map && (*null_map)[row]) && array_size != n)
            throw Exception(
                ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Array arguments must have size {} for QBit conversion, got {}", n, array_size);
        prev_offset = offsets[row];
    }

    /// Handle empty input column
    if (arrays_count == 0)
    {
        MutableColumns empty_tuple_columns(num_columns);

        for (size_t i = 0; i < num_columns; ++i)
            empty_tuple_columns[i] = ColumnFixedString::create(bytes_per_fixedstring);

        ColumnPtr tuple = ColumnTuple::create(std::move(empty_tuple_columns));
        return ColumnQBit::create(tuple, n, stride);
    }

    MutableColumns tuple_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
    {
        auto column = ColumnFixedString::create(bytes_per_fixedstring);
        column->reserve(arrays_count);
        tuple_columns[i] = std::move(column);
    }

    prev_offset = 0;
    for (size_t row = 0; row < arrays_count; ++row)
    {
        auto off = offsets[row];

        /// For NULL rows, insert default (zero) values — the result will be masked by NULL.
        if (null_map && (*null_map)[row])
        {
            for (size_t j = 0; j < num_columns; ++j)
                assert_cast<ColumnFixedString &>(*tuple_columns[j]).insertDefault();
            prev_offset = off;
            continue;
        }

        /// Insert default values for each FixedString column and keep pointers to them
        VectorWithMemoryTracking<char *> row_ptrs(num_columns);
        for (size_t j = 0; j < num_columns; ++j)
        {
            auto & fixed_string_column = assert_cast<ColumnFixedString &>(*tuple_columns[j]);
            fixed_string_column.insertDefault();
            auto & chars = fixed_string_column.getChars();
            row_ptrs[j] = reinterpret_cast<char *>(&chars[chars.size() - bytes_per_fixedstring]);
        }

        /// Transpose bits right inside the FixedStrings. Dimension `i` belongs to stride group `i / stride` and is written into
        /// that group's `size` bit planes (tuple indices [group * size, group * size + size)).
        for (size_t i = 0; i < n; ++i)
        {
            Word w = 0;

            FloatType v = data[prev_offset + i];
            std::memcpy(&w, &v, sizeof(Word));

            const size_t group = i / stride;
            const size_t local_i = i - group * stride;
            SerializationQBit::transposeBits<Word>(w, local_i, padded_stride, row_ptrs.data() + group * size);
        }

        prev_offset = off;
    }

    ColumnPtr tuple = ColumnTuple::create(std::move(tuple_columns));
    return ColumnQBit::create(tuple, n, stride);
}

template <typename T>
FunctionCast::WrapperType FunctionCast::createArrayToQBitWrapper(
    const DataTypeArray & from_array_type, const DataTypeQBit & to_qbit_type, bool reports_failures) const
{
    const DataTypePtr & from_nested_type = from_array_type.getNestedType();
    const DataTypePtr & to_nested_type = to_qbit_type.getElementType();
    const size_t dimension = to_qbit_type.getDimension();
    const size_t element_size = to_qbit_type.getElementSize();
    const size_t stride = to_qbit_type.getStride();

    /// accurateOrNull conversions from a Dynamic/Variant nested source always return a Nullable
    /// column (per-variant overflow-as-NULL), while QBit elements are non-nullable. Use a Nullable
    /// nested target so the conversion assembles a consistent column; removeNullable() below strips it.
    const DataTypePtr nested_target_type
        = (reports_failures && (isDynamic(from_nested_type) || isVariant(from_nested_type)))
        ? makeNullable(getSimpleAggregateFunctionStorageType(to_nested_type))
        : to_nested_type;

    return [nested_function = prepareUnpackDictionaries(from_nested_type, nested_target_type, reports_failures),
            from_nested_type,
            nested_target_type,
            to_nested_type,
            to_array_type = make_intrusive<DataTypeArray>(to_nested_type),
            dimension,
            element_size,
            stride](
               ColumnsWithTypeAndName & arguments,
               const DataTypePtr & result_type,
               const ColumnNullable * nullable_source,
               size_t /* input_rows_count */) -> ColumnPtr
    {
        const auto & col_array = assert_cast<const ColumnArray &>(*arguments.front().column);

        /// Don't propagate nullable_source into array elements — the inner data column
        /// has a different size (total elements vs. number of rows), and the original
        /// nullable_source column may have a different type than the converted column.
        ColumnsWithTypeAndName nested_columns{{col_array.getDataPtr(), from_nested_type, ""}};
        auto converted_nested = nested_function(nested_columns, nested_target_type, nullptr, nested_columns.front().column->size());

        /// QBit elements are non-nullable, so a NULL element (a per-element accurateOrNull conversion
        /// failure or a source NULL) cannot be represented and must make the whole QBit row NULL,
        /// mirroring createTupleWrapper's non-Nullable-target branch. Aggregate the inner element null
        /// map to a per-row null map before stripping it; wrapInNullable in prepareRemoveNullable then
        /// merges this with the source null map.
        ColumnPtr row_null_map_column;
        const auto * nullable_nested = checkAndGetColumn<ColumnNullable>(converted_nested.get());
        if (nullable_nested && nullable_nested->hasNullMap())
        {
            NullMapView element_null_map = *nullable_nested->tryGetNullMapData();
            const auto & offsets = col_array.getOffsets();
            const size_t rows = offsets.size();
            auto row_null_map = ColumnUInt8::create(rows, UInt8(0));
            auto & row_null_map_data = row_null_map->getData();
            size_t prev_offset = 0;
            for (size_t row = 0; row < rows; ++row)
            {
                const size_t off = offsets[row];
                UInt8 any_null = 0;
                for (size_t i = prev_offset; i < off; ++i)
                    any_null |= element_null_map[i];
                row_null_map_data[row] = any_null;
                prev_offset = off;
            }
            row_null_map_column = std::move(row_null_map);
        }

        /// We need raw ColumnVector data for bit transposition; strip the inner nullable.
        converted_nested = removeNullable(converted_nested);
        auto converted_array = ColumnArray::create(converted_nested, col_array.getOffsetsPtr());
        ColumnsWithTypeAndName converted_arguments{{std::move(converted_array), make_intrusive<DataTypeArray>(to_nested_type), ""}};

        /// Pass nullable_source so that convertArrayToQBit can use the null map
        /// to skip NULL rows (whose nested arrays may have default/empty values).
        auto qbit_column = convertArrayToQBit<T>(converted_arguments, result_type, nullable_source, dimension, element_size, stride);

        if (row_null_map_column)
            return ColumnNullable::create(qbit_column, row_null_map_column);
        return qbit_column;
    };
}

template <typename FloatType>
ColumnPtr FunctionCast::convertQBitToArray(ColumnsWithTypeAndName & arguments, const ColumnNullable * nullable_source, size_t dimension, size_t stride)
{
    /// Note: the 8-bit word is `uint8_t` (not ClickHouse's `UInt8`, which is `char8_t` and does not satisfy `std::countr_zero`).
    using Word = std::conditional_t<
        sizeof(FloatType) == 1,
        uint8_t,
        std::conditional_t<sizeof(FloatType) == 2, UInt16, std::conditional_t<sizeof(FloatType) == 4, UInt32, UInt64>>>;

    ColumnPtr src_col = arguments.front().column;
    const auto * col_qbit = checkAndGetColumn<ColumnQBit>(src_col.get());

    if (!col_qbit)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Unexpected column type {} for QBit source when converting to Array", src_col->getName());

    const size_t rows = col_qbit->size();
    const ColumnTuple & tuple = col_qbit->getNestedData();

    constexpr size_t bits = sizeof(Word) * 8;
    const auto untranspose = SerializationQBit::resolveUntransposeBitPlane<Word>();

    /// The nested storage holds `bits` bit planes per stride group, grouped as [group][plane]; each plane is a
    /// FixedString of `bytes_per_fixedstring` bytes per row that covers one stride group's `stride` dimensions.
    /// Each group is untransposed independently into its own slice, mirroring SerializationQBit::serializeFloatsFromQBit
    /// and the inverse Array -> QBit path. When `stride == dimension` there is a single group and this reduces to the
    /// original non-strided behaviour.
    const size_t num_strides = dimension / stride;
    const size_t bytes_per_fixedstring = DataTypeQBit::bitsToBytes(stride);
    const size_t padded_stride = bytes_per_fixedstring * 8;

    /// Use the null map to skip the (expensive) bit untranspose for NULL rows: a NULL row's
    /// reconstructed value is never observed — the cast either rejects it
    /// (CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN) or masks it via wrapInNullable — so untransposing it
    /// would be wasted work. For a wide QBit a block of NULLs would dominate time. This mirrors the
    /// Array -> QBit path, which inserts default values for NULL rows instead of transposing them.
    std::optional<NullMapView> null_map;
    if (nullable_source)
        null_map = nullable_source->tryGetNullMapData();

    auto data_column = ColumnVector<FloatType>::create();
    auto & result_data = data_column->getData();
    result_data.reserve(rows * dimension);

    auto offsets_column = ColumnArray::ColumnOffsets::create();
    auto & offsets = offsets_column->getData();
    offsets.reserve(rows);

    /// Reusable scratch buffer for one stride group's padded floats. The untranspose kernel ORs bits in, so it must be zeroed before each group.
    VectorWithMemoryTracking<FloatType> reconstructed(padded_stride);

    for (size_t row = 0; row < rows; ++row)
    {
        /// For NULL rows, emit a default (all-zero) array without untransposing — the value is masked
        /// or rejected anyway. The all-zero array matches what untransposing a default (zero) QBit row
        /// would produce, so behaviour is unchanged for any row that is ultimately observed.
        if (null_map && (*null_map)[row])
        {
            result_data.resize_fill(result_data.size() + dimension, FloatType{0});
            offsets.push_back(result_data.size());
            continue;
        }

        for (size_t group = 0; group < num_strides; ++group)
        {
            /// The float value 0 has an all-zero bit pattern for BFloat16/Float32/Float64, matching the zero Word the kernel ORs into.
            std::memset(reconstructed.data(), 0, reconstructed.size() * sizeof(FloatType));

            for (size_t bit = 0; bit < bits; ++bit)
            {
                /// Stride group `group`'s bit planes occupy tuple columns [group * bits, group * bits + bits).
                const auto & fixed_string_column = assert_cast<const ColumnFixedString &>(tuple.getColumn(group * bits + bit));
                const UInt8 * src = reinterpret_cast<const UInt8 *>(fixed_string_column.getChars().data()) + row * bytes_per_fixedstring;
                const Word mask = static_cast<Word>(Word(1) << (bits - 1 - bit));
                untranspose(src, reinterpret_cast<Word *>(reconstructed.data()), padded_stride, mask);
            }

            /// Append this group's `stride` real dimensions at offset `group * stride`. Trailing padding floats
            /// (which only exist when stride is not a multiple of 8, i.e. only for the single non-strided group) are dropped.
            result_data.insert(reconstructed.data(), reconstructed.data() + stride);
        }

        offsets.push_back(result_data.size());
    }

    return ColumnArray::create(std::move(data_column), std::move(offsets_column));
}

template <typename T>
FunctionCast::WrapperType FunctionCast::createQBitToArrayWrapper(const DataTypeQBit & from_qbit_type, const DataTypeArray & to_type) const
{
    /// A QBit reconstructs into an array of its own element type; the elements are converted to the requested type afterwards.
    const DataTypePtr & from_nested_type = from_qbit_type.getElementType();
    const DataTypePtr & to_nested_type = to_type.getNestedType();
    const size_t dimension = from_qbit_type.getDimension();
    const size_t stride = from_qbit_type.getStride();

    return [nested_function = prepareUnpackDictionaries(from_nested_type, to_nested_type),
            from_nested_type,
            to_nested_type,
            dimension,
            stride](
               ColumnsWithTypeAndName & arguments,
               const DataTypePtr & /* result_type */,
               const ColumnNullable * nullable_source,
               size_t /* input_rows_count */) -> ColumnPtr
    {
        /// Reconstruct the original vector into an Array of the QBit's native element type.
        /// Pass nullable_source so NULL rows are skipped instead of being untransposed and then masked.
        ColumnPtr native_array = convertQBitToArray<T>(arguments, nullable_source, dimension, stride);
        const auto & col_array = assert_cast<const ColumnArray &>(*native_array);

        /// Convert the array elements to the requested nested type (e.g. Float32 -> Float64). Identity if they already match.
        ColumnsWithTypeAndName nested_columns{{col_array.getDataPtr(), from_nested_type, ""}};
        auto converted_nested = nested_function(nested_columns, to_nested_type, nullptr, col_array.getData().size());
        return ColumnArray::create(converted_nested, col_array.getOffsetsPtr());
    };
}

ColumnPtr FunctionCast::repackQBit(
    const ColumnQBit & src,
    size_t from_element_size,
    size_t to_element_size,
    size_t dimension,
    size_t from_stride,
    size_t to_stride)
{
    /// Repack the bit planes into the target layout without reconstructing the vector through floats. This is possible
    /// whenever the target's bit planes are made only of bytes that already exist in the source, which covers two casts:
    ///   * a stride change with the same element type — a pure regrouping of the bit-plane bytes;
    ///   * a Float32 <-> BFloat16 change — BFloat16 is Float32 truncated to its top 16 bits, so the two share their top
    ///     16 bit planes, and Float32's other 16 planes are exactly the low mantissa bits that truncation drops (and
    ///     that widening back to Float32 fills with zeros).
    /// Bit plane `b` holds the (b+1)-th most significant bit of every element, so the shared planes are `0 .. min` and
    /// BFloat16's 16 planes coincide with Float32's first 16. Extra target planes (Float32 <- BFloat16) stay zero; extra
    /// source planes (Float32 -> BFloat16) are dropped.
    const size_t shared_planes = std::min(from_element_size, to_element_size);

    const size_t rows = src.size();
    const ColumnTuple & src_tuple = src.getNestedData();

    const size_t from_num_strides = dimension / from_stride;
    const size_t to_num_strides = dimension / to_stride;
    const size_t from_bytes = DataTypeQBit::bitsToBytes(from_stride);
    const size_t to_bytes = DataTypeQBit::bitsToBytes(to_stride);
    const size_t to_num_columns = to_element_size * to_num_strides;

    /// Allocate the target bit-plane FixedStrings, zero-filled and grouped as [stride group][bit plane] to match
    /// createColumn / convertArrayToQBit. The zero fill is what leaves the extra Float32 planes (Float32 <- BFloat16)
    /// zero; every occupied byte is overwritten below, and the same-stride path re-clears the padding bits it copies.
    MutableColumns dst_columns(to_num_columns);
    VectorWithMemoryTracking<UInt8 *> dst_data(to_num_columns);
    for (size_t c = 0; c < to_num_columns; ++c)
    {
        auto col = ColumnFixedString::create(to_bytes);
        col->getChars().resize_fill(rows * to_bytes);
        dst_data[c] = col->getChars().data();
        dst_columns[c] = std::move(col);
    }

    /// Stable base pointers into each source bit-plane FixedString.
    const size_t from_num_columns = from_element_size * from_num_strides;
    VectorWithMemoryTracking<const UInt8 *> src_data(from_num_columns);
    for (size_t c = 0; c < from_num_columns; ++c)
        src_data[c] = assert_cast<const ColumnFixedString &>(src_tuple.getColumn(c)).getChars().data();

    if (from_stride == to_stride)
    {
        /// The stride is unchanged, so the shared bit planes have byte-identical layouts. Copy each one wholesale. This
        /// is the Float32 <-> BFloat16 case; a same-stride same-element-type cast is the identity and never reaches here.
        ///
        /// When the stride is not a multiple of 8 each bit plane ends in a partial byte whose top bits are unused
        /// padding. A tuple-backed source (a QBit value from a VALUES / IN section) is not required to zero that padding
        /// -- convertFieldToType checks only the string count and length -- so copying the plane wholesale would carry
        /// stray padding bits into the target. The reconstruct-and-convert path always leaves them zero and QBit equality
        /// compares the raw bytes, so we must clear them here to keep the fast path's output canonical. The padded byte is
        /// the one at offset 0 of each stride group (it holds the group's highest dimensions, matching the else branch's
        /// `dst_off`); its low `to_stride % 8` bits are the valid ones. Every other byte is fully occupied.
        const size_t padding_bits = to_bytes * 8 - to_stride;
        const UInt8 valid_mask = static_cast<UInt8>(0xFF >> padding_bits);
        for (size_t group = 0; group < to_num_strides; ++group)
            for (size_t b = 0; b < shared_planes; ++b)
            {
                UInt8 * d = dst_data[group * to_element_size + b];
                std::memcpy(d, src_data[group * from_element_size + b], rows * to_bytes);
                if (padding_bits)
                    for (size_t row = 0; row < rows; ++row)
                        d[row * to_bytes] &= valid_mask;
            }
    }
    else
    {
        /// The stride changes. Every valid such cast is octet-aligned: a stride below the dimension must be a multiple of
        /// 8 (and divide it), forcing the dimension — and a stride equal to it — to be a multiple of 8 too. So each bit
        /// plane is a whole number of bytes and every byte holds exactly one dimension-octet.
        chassert(dimension % 8 == 0 && from_stride % 8 == 0 && to_stride % 8 == 0);
        const size_t num_octets = dimension / 8;
        for (size_t j = 0; j < num_octets; ++j)
        {
            /// A byte holds bit `b` of the 8 dimensions in octet `j`; its content is stride-independent, so restriding
            /// only moves it. Byte offsets run high-row-first, hence `bytes - 1 - ...`.
            const size_t src_group = j / from_bytes;
            const size_t src_off = from_bytes - 1 - (j % from_bytes);
            const size_t dst_group = j / to_bytes;
            const size_t dst_off = to_bytes - 1 - (j % to_bytes);
            for (size_t b = 0; b < shared_planes; ++b)
            {
                const UInt8 * s = src_data[src_group * from_element_size + b];
                UInt8 * d = dst_data[dst_group * to_element_size + b];
                for (size_t row = 0; row < rows; ++row)
                    d[row * to_bytes + dst_off] = s[row * from_bytes + src_off];
            }
        }
    }

    ColumnPtr tuple = ColumnTuple::create(std::move(dst_columns));
    return ColumnQBit::create(tuple, dimension, to_stride);
}

FunctionCast::WrapperType FunctionCast::createQBitToQBitWrapper(
    const DataTypeQBit & from_qbit_type, const DataTypeQBit & to_qbit_type, bool reports_failures) const
{
    /// A QBit -> QBit cast keeps the dimension but may change the element type and/or the stride (the number of stride
    /// groups). We reconstruct the source vector at its native precision into an Array, then reuse the Array -> QBit path
    /// to convert the element type and transpose it into the target layout. This reuses the existing, tested conversions
    /// and inherits their element-conversion (widening/narrowing) and NULL semantics for free. Because the dimension is
    /// preserved, the reconstructed Array always has exactly the size the target layout expects.

    /// Fast path: a pure byte operation on the bit planes (see repackQBit), avoiding float reconstruction. It applies
    /// when the target's planes are a subset (or a zero-padded superset) of the source's: either the element type is
    /// unchanged and only the stride differs (identical types never reach here — they take createIdentityWrapper in
    /// prepareImpl), or the element type changes between Float32 and BFloat16 (BFloat16 being Float32 truncated to its
    /// top 16 bits). NULL rows carry zero bytes that repack to zeros, so the outer machinery can mask them without any
    /// special handling here. Everything else (Float64, Int8, or a genuine numeric conversion) falls through.
    const TypeIndex from_tid = from_qbit_type.getElementType()->getTypeId();
    const TypeIndex to_tid = to_qbit_type.getElementType()->getTypeId();
    const bool same_element_type = from_qbit_type.getElementType()->equals(*to_qbit_type.getElementType());
    const bool float32_bfloat16_pair = (from_tid == TypeIndex::Float32 && to_tid == TypeIndex::BFloat16)
        || (from_tid == TypeIndex::BFloat16 && to_tid == TypeIndex::Float32);

    /// Under accurate / accurateOrNull, a narrowing Float32 -> BFloat16 element cast must reject (throw / NULL) any value
    /// that does not survive the round trip — for example 0.1f — matching accurate::convertNumeric. The byte-repack
    /// drops the low mantissa bits unconditionally and can neither throw nor null a row, so this one direction must fall
    /// through to the reconstruct-and-convert path in those modes. The fast path's other cases stay exact regardless of
    /// mode: a stride-only regrouping never changes a value, and widening BFloat16 -> Float32 is always representable.
    const bool accurate = cast_type == CastType::accurate || cast_type == CastType::accurateOrNull;
    const bool narrowing_float32_to_bfloat16 = from_tid == TypeIndex::Float32 && to_tid == TypeIndex::BFloat16;
    if (same_element_type || (float32_bfloat16_pair && !(accurate && narrowing_float32_to_bfloat16)))
    {
        return [from_element_size = from_qbit_type.getElementSize(),
                to_element_size = to_qbit_type.getElementSize(),
                dimension = from_qbit_type.getDimension(),
                from_stride = from_qbit_type.getStride(),
                to_stride = to_qbit_type.getStride()](
                   ColumnsWithTypeAndName & arguments,
                   const DataTypePtr & /*result_type*/,
                   const ColumnNullable * /*nullable_source*/,
                   size_t /*input_rows_count*/) -> ColumnPtr
        {
            const auto & src = assert_cast<const ColumnQBit &>(*arguments.front().column);
            return repackQBit(src, from_element_size, to_element_size, dimension, from_stride, to_stride);
        };
    }

    /// Kernel that reconstructs the source QBit into an Array of its own (native) element type, chosen by the source
    /// element size. `convertQBitToArray` is a static function, so a plain function pointer suffices.
    using ReconstructFn = ColumnPtr (*)(ColumnsWithTypeAndName &, const ColumnNullable *, size_t, size_t);
    ReconstructFn reconstruct = nullptr;
    switch (from_qbit_type.getElementSize())
    {
        case 8: reconstruct = &FunctionCast::convertQBitToArray<Int8>; break;
        case 16: reconstruct = &FunctionCast::convertQBitToArray<BFloat16>; break;
        case 32: reconstruct = &FunctionCast::convertQBitToArray<Float32>; break;
        case 64: reconstruct = &FunctionCast::convertQBitToArray<Float64>; break;
        default: UNREACHABLE();
    }

    /// The reconstructed Array carries the source element type; the Array -> QBit wrapper (chosen by the target element
    /// size) converts it to the target element type and transposes it into the target (possibly restrided) layout.
    auto native_array_type = make_intrusive<DataTypeArray>(from_qbit_type.getElementType());
    WrapperType array_to_qbit;
    switch (to_qbit_type.getElementSize())
    {
        case 8: array_to_qbit = createArrayToQBitWrapper<Int8>(*native_array_type, to_qbit_type, reports_failures); break;
        case 16: array_to_qbit = createArrayToQBitWrapper<BFloat16>(*native_array_type, to_qbit_type, reports_failures); break;
        case 32: array_to_qbit = createArrayToQBitWrapper<Float32>(*native_array_type, to_qbit_type, reports_failures); break;
        case 64: array_to_qbit = createArrayToQBitWrapper<Float64>(*native_array_type, to_qbit_type, reports_failures); break;
        default: UNREACHABLE();
    }

    return [reconstruct,
            array_to_qbit,
            native_array_type,
            dimension = from_qbit_type.getDimension(),
            stride = from_qbit_type.getStride()](
               ColumnsWithTypeAndName & arguments,
               const DataTypePtr & result_type,
               const ColumnNullable * nullable_source,
               size_t input_rows_count) -> ColumnPtr
    {
        /// Reconstruct at native precision using the source dimension and stride, then convert the element type and
        /// transpose into the target layout. `nullable_source` is threaded through so both halves skip NULL rows
        /// (avoiding a wasted untranspose/transpose) and the outer machinery re-wraps the result as Nullable.
        ColumnPtr native_array = reconstruct(arguments, nullable_source, dimension, stride);
        ColumnsWithTypeAndName array_arguments{{native_array, native_array_type, arguments.front().name}};
        return array_to_qbit(array_arguments, result_type, nullable_source, input_rows_count);
    };
}

FunctionCast::WrapperType FunctionCast::createTupleToMapWrapper(const DataTypes & from_kv_types, const DataTypes & to_kv_types) const
{
    return [element_wrappers = getElementWrappers(from_kv_types, to_kv_types), from_kv_types, to_kv_types]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable * /*nullable_source*/, size_t /*input_rows_count*/) -> ColumnPtr
    {
        const auto * col = arguments.front().column.get();
        const auto & column_tuple = assert_cast<const ColumnTuple &>(*col);

        Columns offsets(2);
        Columns converted_columns(2);
        for (size_t i = 0; i < 2; ++i)
        {
            const auto & column_array = assert_cast<const ColumnArray &>(column_tuple.getColumn(i));
            ColumnsWithTypeAndName element = {{column_array.getDataPtr(), from_kv_types[i], ""}};
            converted_columns[i] = element_wrappers[i](element, to_kv_types[i], nullptr, (element[0].column)->size());
            offsets[i] = column_array.getOffsetsPtr();
        }

        const auto & keys_offsets = assert_cast<const ColumnArray::ColumnOffsets &>(*offsets[0]).getData();
        const auto & values_offsets = assert_cast<const ColumnArray::ColumnOffsets &>(*offsets[1]).getData();
        if (keys_offsets != values_offsets)
            throw Exception(ErrorCodes::TYPE_MISMATCH,
                "CAST AS Map can only be performed from tuple of arrays with equal sizes.");

        return ColumnMap::create(converted_columns[0], converted_columns[1], offsets[0]);
    };
}

FunctionCast::WrapperType FunctionCast::createMapToMapWrapper(const DataTypes & from_kv_types, const DataTypes & to_kv_types) const
{
    return [element_wrappers = getElementWrappers(from_kv_types, to_kv_types), from_kv_types, to_kv_types]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable * /*nullable_source*/, size_t /*input_rows_count*/) -> ColumnPtr
    {
        const auto * col = arguments.front().column.get();
        const auto & column_map = typeid_cast<const ColumnMap &>(*col);
        const auto & nested_data = column_map.getNestedData();

        Columns converted_columns(2);
        for (size_t i = 0; i < 2; ++i)
        {
            ColumnsWithTypeAndName element = {{nested_data.getColumnPtr(i), from_kv_types[i], ""}};
            /// Don't propagate nullable_source into map key/value elements — the inner data
            /// columns have a different size (total key-value pairs vs. number of rows).
            converted_columns[i] = element_wrappers[i](element, to_kv_types[i], nullptr, (element[0].column)->size());
        }

        return ColumnMap::create(converted_columns[0], converted_columns[1], column_map.getNestedColumn().getOffsetsPtr());
    };
}

FunctionCast::WrapperType FunctionCast::createArrayToMapWrapper(const DataTypes & from_kv_types, const DataTypes & to_kv_types) const
{
    return [element_wrappers = getElementWrappers(from_kv_types, to_kv_types), from_kv_types, to_kv_types]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable * /*nullable_source*/, size_t /*input_rows_count*/) -> ColumnPtr
    {
        const auto * col = arguments.front().column.get();
        const auto & column_array = typeid_cast<const ColumnArray &>(*col);
        const auto & nested_data = typeid_cast<const ColumnTuple &>(column_array.getData());

        Columns converted_columns(2);
        for (size_t i = 0; i < 2; ++i)
        {
            ColumnsWithTypeAndName element = {{nested_data.getColumnPtr(i), from_kv_types[i], ""}};
            converted_columns[i] = element_wrappers[i](element, to_kv_types[i], nullptr, (element[0].column)->size());
        }

        return ColumnMap::create(converted_columns[0], converted_columns[1], column_array.getOffsetsPtr());
    };
}

FunctionCast::WrapperType FunctionCast::createMapWrapper(const DataTypePtr & from_type_untyped, const DataTypeMap * to_type) const
{
    if (const auto * from_tuple = checkAndGetDataType<DataTypeTuple>(from_type_untyped.get()))
    {
        if (from_tuple->getElements().size() != 2)
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "CAST AS Map from tuple requires 2 elements. "
                "Left type: {}, right type: {}",
                from_tuple->getName(),
                to_type->getName());

        DataTypes from_kv_types;
        const auto & to_kv_types = to_type->getKeyValueTypes();

        for (const auto & elem : from_tuple->getElements())
        {
            const auto * type_array = checkAndGetDataType<DataTypeArray>(elem.get());
            if (!type_array)
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "CAST AS Map can only be performed from tuples of array. Got: {}", from_tuple->getName());

            from_kv_types.push_back(type_array->getNestedType());
        }

        return createTupleToMapWrapper(from_kv_types, to_kv_types);
    }
    else if (const auto * from_array = typeid_cast<const DataTypeArray *>(from_type_untyped.get()))
    {
        if (typeid_cast<const DataTypeNothing *>(from_array->getNestedType().get()))
            return [nested = to_type->getNestedType()](ColumnsWithTypeAndName &, const DataTypePtr &, const ColumnNullable *, size_t size)
            {
                return ColumnMap::create(nested->createColumnConstWithDefaultValue(size)->convertToFullColumnIfConst());
            };

        const auto * nested_tuple = typeid_cast<const DataTypeTuple *>(from_array->getNestedType().get());
        if (!nested_tuple || nested_tuple->getElements().size() != 2)
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "CAST AS Map from array requires nested tuple of 2 elements. "
                "Left type: {}, right type: {}",
                from_array->getName(),
                to_type->getName());

        return createArrayToMapWrapper(nested_tuple->getElements(), to_type->getKeyValueTypes());
    }
    else if (const auto * from_type = checkAndGetDataType<DataTypeMap>(from_type_untyped.get()))
    {
        return createMapToMapWrapper(from_type->getKeyValueTypes(), to_type->getKeyValueTypes());
    }
    else
    {
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Unsupported types to CAST AS Map. "
            "Left type: {}, right type: {}", from_type_untyped->getName(), to_type->getName());
    }
}

namespace
{

#if USE_SIMDJSON
using JSONParserForConversion = SimdJSONParser;
#elif USE_RAPIDJSON
using JSONParserForConversion = RapidJSONParser;
#else
using JSONParserForConversion = DummyJSONParser;
#endif

/// Returns true if the type is "structural" — it influences JSON path routing
/// and therefore requires full format+parse when added/removed/changed as a typed path.
/// A Variant is included too: a CAST into it needs the exact source type to be a member, while the
/// parser picks a member per value, and a Variant keeps its NULLs in the discriminator.
bool isStructuralTypeForJSON(const DataTypePtr & type)
{
    return anyInTypeTree(*type, [](const IDataType & t) { return isObject(t) || isDynamic(t) || isTuple(t) || isMap(t) || isVariant(t); });
}

/// Strips Nullable from src column/type where dst type is non-Nullable, so that CAST
/// doesn't throw CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN. Handles Nullable(T), Array(Nullable(T)),
/// and LowCardinality(Nullable(T)) recursively. Returns nullopt for patterns it can't handle.
/// The value under a NULL can be anything (a Native block carries it as is), so NULL rows get the
/// nested type default, which is what the parser inserts for a NULL.
std::optional<std::pair<ColumnPtr, DataTypePtr>> removeNullableForCast(
    const ColumnPtr & src_column,
    const DataTypePtr & src_type,
    const DataTypePtr & dst_type)
{
    bool src_nullable = src_type->isNullable();
    bool dst_nullable = dst_type->isNullable();

    /// Top-level Nullable(T) -> non-Nullable: unwrap ColumnNullable.
    if (src_nullable && !dst_nullable)
    {
        const auto & col_nullable = assert_cast<const ColumnNullable &>(*src_column);
        auto nested_type = assert_cast<const DataTypeNullable &>(*src_type).getNestedType();
        auto null_map = col_nullable.tryGetNullMapData();
        if (!null_map || memoryIsZero(null_map->data(), 0, null_map->size()))
            return std::make_pair(col_nullable.getNestedColumnPtr(), nested_type);
        return std::make_pair(col_nullable.getNestedColumnWithDefaultOnNull(), nested_type);
    }

    /// Top-level LowCardinality(Nullable(T)) -> non-LowCardinality-Nullable destination.
    if (src_type->isLowCardinalityNullable() && !dst_type->isLowCardinalityNullable() && !dst_nullable)
    {
        const auto & col_lc = assert_cast<const ColumnLowCardinality &>(*src_column);
        auto new_col = col_lc.cloneWithDefaultOnNull();
        auto new_type = removeNullableOrLowCardinalityNullable(src_type);
        return std::make_pair(std::move(new_col), new_type);
    }

    /// Array(X) -> Array(Y): recurse into nested type.
    if (isArray(*src_type) && isArray(*dst_type))
    {
        const auto & src_array_type = assert_cast<const DataTypeArray &>(*src_type);
        const auto & dst_array_type = assert_cast<const DataTypeArray &>(*dst_type);
        const auto & col_array = assert_cast<const ColumnArray &>(*src_column);

        auto nested_result = removeNullableForCast(
            col_array.getDataPtr(), src_array_type.getNestedType(), dst_array_type.getNestedType());
        if (!nested_result)
            return std::nullopt;

        auto new_array_col = ColumnArray::create(nested_result->first, col_array.getOffsetsPtr());
        auto new_array_type = make_intrusive<DataTypeArray>(nested_result->second);
        return std::make_pair(std::move(new_array_col), std::move(new_array_type));
    }

    /// No Nullable mismatch or unhandled pattern.
    return std::nullopt;
}

/// Cheap type-only check for the Nullable->non-Nullable mismatch patterns that
/// removeNullableForCast handles: top-level Nullable(T)/LowCardinality(Nullable(T)) with a
/// non-Nullable destination, or the same nested inside matching Array(...) types.
bool hasNullableMismatchForCast(const DataTypePtr & src_type, const DataTypePtr & dst_type)
{
    if (src_type->isNullable() && !dst_type->isNullable())
        return true;

    if (src_type->isLowCardinalityNullable() && !dst_type->isLowCardinalityNullable() && !dst_type->isNullable())
        return true;

    if (isArray(*src_type) && isArray(*dst_type))
        return hasNullableMismatchForCast(
            assert_cast<const DataTypeArray &>(*src_type).getNestedType(),
            assert_cast<const DataTypeArray &>(*dst_type).getNestedType());

    return false;
}

/// True if, at every level where removeNullableForCast strips a Nullable, the destination type's default
/// is the plain zero a stripped NULL becomes. An Enum element under an Array is not: its default is its
/// first value, so the Array's own empty default says nothing about it.
bool strippedNullsGetTrivialDefaults(const DataTypePtr & src_type, const DataTypePtr & dst_type)
{
    if (src_type->isNullable() && !dst_type->isNullable())
        return dst_type->isDefaultInsertTrivial();

    if (src_type->isLowCardinalityNullable() && !dst_type->isLowCardinalityNullable() && !dst_type->isNullable())
        return dst_type->isDefaultInsertTrivial();

    if (isArray(*src_type) && isArray(*dst_type))
        return strippedNullsGetTrivialDefaults(
            assert_cast<const DataTypeArray &>(*src_type).getNestedType(),
            assert_cast<const DataTypeArray &>(*dst_type).getNestedType());

    return true;
}

/// True when `src_type` and `dst_type` differ only by a removable Nullable/LowCardinality(Nullable)
/// wrapper. Then stripping it leaves every non-null value unchanged and a null exposes the nested
/// default, which equals the destination default; any other difference would make the exposed source
/// default diverge from the destination default the parser inserts for a null.
bool nullableMismatchIsOnlyDifference(const DataTypePtr & src_type, const DataTypePtr & dst_type)
{
    if (src_type->equals(*dst_type))
        return true;

    if (src_type->isNullable() && !dst_type->isNullable())
        return assert_cast<const DataTypeNullable &>(*src_type).getNestedType()->equals(*dst_type);

    if (src_type->isLowCardinalityNullable() && !dst_type->isLowCardinalityNullable() && !dst_type->isNullable())
        return removeNullableOrLowCardinalityNullable(src_type)->equals(*dst_type);

    if (isArray(*src_type) && isArray(*dst_type))
        return nullableMismatchIsOnlyDifference(
            assert_cast<const DataTypeArray &>(*src_type).getNestedType(),
            assert_cast<const DataTypeArray &>(*dst_type).getNestedType());

    return false;
}

/// Returns true if CAST and format+parse produce different results for the given type, meaning we
/// must fall back to format+parse: a String with try_infer_numbers_from_strings, which CAST keeps as
/// String while format+parse infers "123" as Int64. Checks the type itself and all nested subtypes.
/// A DateTime is converted with CAST, which keeps its instant whatever the time zones and the
/// date_time_output_format.
bool needsFormatParseFallback(const DataTypePtr & type, const FormatSettings & format_settings)
{
    if (!format_settings.json.try_infer_numbers_from_strings)
        return false;
    return anyInTypeTree(*type, [](const IDataType & t) { return isStringOrFixedString(t); });
}

/// True if both types are DateTime or DateTime64 under the same Array nesting, with any Nullable and
/// LowCardinality wrappers. A CAST between them keeps every instant.
bool isDateTimeToDateTimeConversion(const DataTypePtr & from, const DataTypePtr & to)
{
    auto from_inner = removeLowCardinalityAndNullable(from);
    auto to_inner = removeLowCardinalityAndNullable(to);
    const auto * from_array = typeid_cast<const DataTypeArray *>(from_inner.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to_inner.get());
    if (from_array && to_array)
        return isDateTimeToDateTimeConversion(from_array->getNestedType(), to_array->getNestedType());
    return isDateTimeOrDateTime64(*from_inner) && isDateTimeOrDateTime64(*to_inner);
}

/// True if a value of `value_type` is a date and time value and goes into a date and time value of
/// `dest_type`, so the text round trip between them must keep the instant.
bool convertsDateTimeValue(const DataTypePtr & value_type, const DataTypePtr & dest_type)
{
    auto is_date_time = [](const IDataType & t) { return isDateTimeOrDateTime64(t); };
    return value_type && anyInTypeTree(*value_type, is_date_time) && anyInTypeTree(*dest_type, is_date_time);
}

/// Returns the type the JSON parser infers in Dynamic for the serialized values of a typed path type,
/// or nullptr if a CAST to one type cannot reproduce that inference.
DataTypePtr getPromotedTypeForDynamicImpl(const DataTypePtr & type, const FormatSettings & format_settings)
{
    TypeIndex id = type->getTypeId();
    switch (id)
    {
        case TypeIndex::Int64:
        case TypeIndex::Float64:
        case TypeIndex::String:
            return type; /// Already canonical.
        case TypeIndex::UInt8:
        {
            /// Bool, and SimpleAggregateFunction(any, Bool), serialize true/false, which the parser infers as Bool.
            if (isBool(type))
                return type;
            if (isSimpleAggregateFunctionOfBool(*type))
                return DataTypeFactory::instance().get("Bool");
            return make_intrusive<DataTypeInt64>();
        }
        /// The parser infers Int64 for every integer that fits it, and UInt64 only above Int64 range, so a
        /// UInt64 is promoted to Int64 when its values fit (see uint64ValuesFitInt64).
        case TypeIndex::Int8: [[fallthrough]];
        case TypeIndex::Int16: [[fallthrough]];
        case TypeIndex::Int32: [[fallthrough]];
        case TypeIndex::UInt16: [[fallthrough]];
        case TypeIndex::UInt32: [[fallthrough]];
        case TypeIndex::UInt64:
            return make_intrusive<DataTypeInt64>();
        /// Not Float32: the parser reads its shortest text, which differs from the Float64 a CAST widens it to.
        /// Not Decimal either: the parser reads its text as the nearest Float64 (or an Int64 for a whole number),
        /// while a CAST divides the coefficient by the scale in floating point and can land on another Float64.
        case TypeIndex::Decimal32: [[fallthrough]];
        case TypeIndex::Decimal64: [[fallthrough]];
        case TypeIndex::Decimal128: [[fallthrough]];
        case TypeIndex::Decimal256:
            return nullptr;
        case TypeIndex::Date:
        {
            if (format_settings.try_infer_dates)
                return make_intrusive<DataTypeDate>();
            return make_intrusive<DataTypeString>();
        }
        /// A Date32 value outside the Date range is inferred as another type, which a CAST to Date cannot follow.
        case TypeIndex::Date32:
        {
            if (format_settings.try_infer_dates)
                return nullptr;
            return make_intrusive<DataTypeString>();
        }
        case TypeIndex::DateTime:
        {
            if (format_settings.try_infer_datetimes)
            {
                if (format_settings.try_infer_datetimes_only_datetime64)
                    return make_intrusive<DataTypeDateTime64>(9);
                return make_intrusive<DataTypeDateTime>();
            }
            return make_intrusive<DataTypeString>();
        }
        /// Valid only for the values that DateTime64(9) can hold, see fitsIntoMaxScaleDateTime64.
        case TypeIndex::DateTime64:
        {
            if (format_settings.try_infer_datetimes)
                return make_intrusive<DataTypeDateTime64>(9);
            return make_intrusive<DataTypeString>();
        }
        case TypeIndex::Array:
        {
            const auto & array_type = assert_cast<const DataTypeArray &>(*type);
            auto promoted_nested = getPromotedTypeForDynamicImpl(array_type.getNestedType(), format_settings);
            if (!promoted_nested)
                return nullptr;
            /// Not equals: it ignores the time zone, which a promoted DateTime drops.
            if (promoted_nested == array_type.getNestedType())
                return type;
            return make_intrusive<DataTypeArray>(promoted_nested);
        }
        case TypeIndex::Nullable:
        {
            const auto & nullable_type = assert_cast<const DataTypeNullable &>(*type);
            auto promoted_nested = getPromotedTypeForDynamicImpl(nullable_type.getNestedType(), format_settings);
            if (!promoted_nested)
                return nullptr;
            if (promoted_nested == nullable_type.getNestedType())
                return type;
            return make_intrusive<DataTypeNullable>(promoted_nested);
        }
        /// The parser never infers LowCardinality.
        case TypeIndex::LowCardinality:
            return getPromotedTypeForDynamicImpl(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType(), format_settings);
        default:
            return nullptr; /// Not promotable.
    }
}

DataTypePtr getPromotedTypeForDynamic(const DataTypePtr & type, const FormatSettings & format_settings)
{
    auto promoted = getPromotedTypeForDynamicImpl(type, format_settings);
    /// The same adjustment as the parser makes to an inferred type, see `DynamicNode::elementToDataType`.
    if (promoted && format_settings.schema_inference_make_columns_nullable && promoted->haveSubtypes())
        promoted = makeNullableRecursively(promoted, format_settings);
    return promoted;
}

/// A value under a NULL can be anything (a Native column carries it as is), so the scans below skip NULL
/// rows: a hidden value must not decide a conversion for the real values. `null_map` marks the NULL rows of
/// `column`; it comes from an enclosing Nullable (for an array element) or is null when there are none.

/// True if the DateTime64 values in rows [begin, end) fit DateTime64(9), the type their promotion casts to.
/// A later value would saturate there, while the parser keeps its text as a String. Expects no LowCardinality,
/// see recursiveRemoveLowCardinality.
bool fitsIntoMaxScaleDateTime64(const IColumn & column, const IDataType & type, size_t begin, size_t end, std::optional<NullMapView> null_map = std::nullopt)
{
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        const auto & column_nullable = assert_cast<const ColumnNullable &>(column);
        return fitsIntoMaxScaleDateTime64(column_nullable.getNestedColumn(), *nullable_type->getNestedType(), begin, end, column_nullable.tryGetNullMapData());
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
    {
        const auto & column_array = assert_cast<const ColumnArray &>(column);
        const auto & offsets = column_array.getOffsets();
        for (size_t row = begin; row < end; ++row)
        {
            if (null_map && (*null_map)[row])
                continue;
            if (!fitsIntoMaxScaleDateTime64(column_array.getData(), *array_type->getNestedType(), offsets[static_cast<ssize_t>(row) - 1], offsets[row]))
                return false;
        }
        return true;
    }

    constexpr UInt32 promoted_scale = 9;
    const auto * datetime64_type = typeid_cast<const DataTypeDateTime64 *>(&type);
    if (!datetime64_type || datetime64_type->getScale() >= promoted_scale)
        return true;

    const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(promoted_scale - datetime64_type->getScale());
    const Int64 max_value = std::numeric_limits<Int64>::max() / multiplier;
    const Int64 min_value = std::numeric_limits<Int64>::min() / multiplier;
    const auto & data = assert_cast<const DataTypeDateTime64::ColumnType &>(column).getData();
    for (size_t i = begin; i < end; ++i)
    {
        if (null_map && (*null_map)[i])
            continue;
        if (data[i].value > max_value || data[i].value < min_value)
            return false;
    }
    return true;
}

bool fitsIntoMaxScaleDateTime64(const IColumn & column, const IDataType & type)
{
    return fitsIntoMaxScaleDateTime64(column, type, 0, column.size());
}

template <typename T>
bool hasNonFiniteValues(const IColumn & column, size_t begin, size_t end, std::optional<NullMapView> null_map)
{
    const auto & data = assert_cast<const ColumnVector<T> &>(column).getData();
    for (size_t i = begin; i < end; ++i)
    {
        if (null_map && (*null_map)[i])
            continue;
        if (!isFinite(data[i]))
            return true;
    }
    return false;
}

/// True if a floating-point column holds inf or nan in rows [begin, end). JSON text writes them as strings,
/// so the parser infers String for them, while a CAST keeps the float type.
bool hasNonFiniteFloats(const IColumn & column, const IDataType & type, size_t begin, size_t end, std::optional<NullMapView> null_map = std::nullopt)
{
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        const auto & column_nullable = assert_cast<const ColumnNullable &>(column);
        return hasNonFiniteFloats(column_nullable.getNestedColumn(), *nullable_type->getNestedType(), begin, end, column_nullable.tryGetNullMapData());
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
    {
        const auto & column_array = assert_cast<const ColumnArray &>(column);
        const auto & offsets = column_array.getOffsets();
        for (size_t row = begin; row < end; ++row)
        {
            if (null_map && (*null_map)[row])
                continue;
            if (hasNonFiniteFloats(column_array.getData(), *array_type->getNestedType(), offsets[static_cast<ssize_t>(row) - 1], offsets[row]))
                return true;
        }
        return false;
    }

    switch (type.getTypeId())
    {
        case TypeIndex::BFloat16: return hasNonFiniteValues<BFloat16>(column, begin, end, null_map);
        case TypeIndex::Float32: return hasNonFiniteValues<Float32>(column, begin, end, null_map);
        case TypeIndex::Float64: return hasNonFiniteValues<Float64>(column, begin, end, null_map);
        default: return false;
    }
}

bool hasNonFiniteFloats(const IColumn & column, const IDataType & type)
{
    return hasNonFiniteFloats(column, type, 0, column.size());
}

/// True if the UInt64 values in rows [begin, end) fit Int64, the type their promotion casts to. The parser
/// infers UInt64 for a larger value. Expects no LowCardinality, see recursiveRemoveLowCardinality.
bool uint64ValuesFitInt64(const IColumn & column, const IDataType & type, size_t begin, size_t end, std::optional<NullMapView> null_map = std::nullopt)
{
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        const auto & column_nullable = assert_cast<const ColumnNullable &>(column);
        return uint64ValuesFitInt64(column_nullable.getNestedColumn(), *nullable_type->getNestedType(), begin, end, column_nullable.tryGetNullMapData());
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
    {
        const auto & column_array = assert_cast<const ColumnArray &>(column);
        const auto & offsets = column_array.getOffsets();
        for (size_t row = begin; row < end; ++row)
        {
            if (null_map && (*null_map)[row])
                continue;
            if (!uint64ValuesFitInt64(column_array.getData(), *array_type->getNestedType(), offsets[static_cast<ssize_t>(row) - 1], offsets[row]))
                return false;
        }
        return true;
    }

    if (!isUInt64(type))
        return true;

    const auto & data = assert_cast<const ColumnUInt64 &>(column).getData();
    for (size_t i = begin; i < end; ++i)
    {
        if (null_map && (*null_map)[i])
            continue;
        if (data[i] > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            return false;
    }
    return true;
}

bool uint64ValuesFitInt64(const IColumn & column, const IDataType & type)
{
    return uint64ValuesFitInt64(column, type, 0, column.size());
}

/// With read_datetime_number_as_raw_value the parser reads an integer as raw DateTime64 ticks and
/// rejects some numbers for DateTime, while CAST reads every number as seconds.
bool parsesDateTimeNumbersUnlikeCast(const DataTypePtr & to_type, const FormatSettings & format_settings)
{
    return format_settings.read_datetime_number_as_raw_value
        && anyInTypeTree(*to_type, [](const IDataType & t) { return isDateTime(t) || isDateTime64(t); });
}

/// Returns true if CAST(from_type, to_type) produces the same result as
/// JSON format+parse for the same value.
bool isDynamicElementToTypedCastSafe(const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    auto from_inner = removeNullable(from_type);
    auto to_inner = removeNullable(to_type);

    /// Int*, UInt*, Float*, Bool — the numeric types that JSON inference produces
    /// (Int64, UInt64, Float64, Bool) and the typed-path types they can safely
    /// convert to via accurateCast. Bool is UInt8, so isNativeInteger covers it.
    auto isIntOrFloat = [](const IDataType & t) -> bool
    {
        return isNativeInteger(t) || isFloat(t);
    };

    auto isDateOrDateTime = [](const IDataType & t) -> bool
    {
        return isDateOrDate32(t) || isDateTime(t) || isDateTime64(t);
    };

    /// From numeric (Int64, UInt64, Float64, Bool in Dynamic) →
    /// to Int*/UInt*/Float*/Bool/String.
    /// Exception: Float64 → Float32 narrowing is excluded because accurateCast
    /// rejects precision loss (the round-trip Float64→Float32→Float64 is not exact),
    /// while format+parse handles it correctly via text serialization.
    /// A conversion that can lose a value stays here but is only safe for values that convert exactly,
    /// which castMatchesParse checks against the data.
    if (isIntOrFloat(*from_inner) && (isIntOrFloat(*to_inner) || isStringOrFixedString(*to_inner)))
    {
        if (isFloat(*from_inner) && isFloat(*to_inner)
            && from_inner->getSizeOfValueInMemory() > to_inner->getSizeOfValueInMemory())
            return false;
        return true;
    }

    /// From Date/DateTime/DateTime64 → to String, and DateTime/DateTime64 → DateTime/DateTime64, whose
    /// CAST keeps the instant; castMatchesParse checks that each value fits the destination range.
    /// The CAST writes the simple text form whatever date_time_output_format says, which is the result
    /// the conversion is meant to give.
    /// Cross-cast to numeric is disallowed because CAST interprets the
    /// internal numeric representation, while format+parse would go through
    /// a text date representation that cannot be parsed as a number.
    /// Cross-cast between Date and DateTime/DateTime64 is also disallowed because
    /// castColumnAccurate may fail on text representations (e.g. DateTime64
    /// text "2024-01-15 12:30:00" cannot be parsed as Date by the CAST path).
    if (isDateOrDateTime(*from_inner) && isStringOrFixedString(*to_inner))
        return true;
    if (isDateTimeOrDateTime64(*from_inner) && isDateTimeOrDateTime64(*to_inner))
        return true;

    /// "Simple non-nested" = any type without subtypes: numbers, strings, dates,
    /// decimals, UUID, IPv4, IPv6, Enum, etc. Types with subtypes (Array, Tuple,
    /// Map, Nullable, Object, Variant, LowCardinality) are excluded. Dynamic has
    /// haveSubtypes()=false but is excluded explicitly as it is structural.
    auto isSimpleNonNested = [](const IDataType & t) -> bool
    {
        return !t.haveSubtypes() && !isDynamic(t);
    };

    /// From String → any simple non-nested type. Both paths go through text parsing, and the CAST
    /// is built with date_time_input_format (see castColumnWithSettings), so semantics match.
    if (isStringOrFixedString(*from_inner) && isSimpleNonNested(*to_inner))
        return true;

    /// Any simple non-nested → String.
    if (isSimpleNonNested(*from_inner) && isStringOrFixedString(*to_inner))
        return true;

    /// Array(safe) → Array(safe): recursive.
    if (isArray(*from_inner) && isArray(*to_inner))
    {
        const auto & from_arr = assert_cast<const DataTypeArray &>(*from_inner);
        const auto & to_arr = assert_cast<const DataTypeArray &>(*to_inner);
        /// A null element carries no value to convert: the CAST rejects it, while the parser inserts
        /// the element default. Only the top-level wrapper is handled that way (see removeNullable above).
        if (hasNullableMismatchForCast(from_arr.getNestedType(), to_arr.getNestedType()))
            return false;
        return isDynamicElementToTypedCastSafe(from_arr.getNestedType(), to_arr.getNestedType());
    }

    return false;
}

/// True if every value of `from` is exactly representable in `to`.
bool isLosslessNumericWidening(const IDataType & from, const IDataType & to)
{
    const size_t from_size = from.getSizeOfValueInMemory();
    const size_t to_size = to.getSizeOfValueInMemory();

    if (isNativeUInt(from) && isNativeUInt(to))
        return to_size >= from_size;
    if (isNativeInteger(from) && isNativeInt(to))
        return isNativeInt(from) ? to_size >= from_size : to_size > from_size;
    /// The integer has to fit into the mantissa: 8 bits for BFloat16, 24 for Float32, 53 for Float64.
    if (isNativeInteger(from) && isFloat(to))
        return from_size <= to_size / 2;
    if (isFloat(from) && isFloat(to))
        return to_size >= from_size;
    return false;
}

/// True if a CAST of these values gives the result the conversion must give, which is what parsing their JSON
/// text gives, except for a DateTime: its text has no time zone, so the CAST, which keeps the instant, is the
/// reference. For a number the parser checks the range but not exactness, while a CAST wraps or rejects, so
/// the two agree only on values that convert exactly; checking that per value keeps ordinary numbers on the
/// CAST, and a DateTime outside the destination range goes to the parser, which saturates it. A number or a
/// date parsed from the text of a date and time or an address, or an array from a non-array, never matches.
bool castMatchesParse(const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to)
{
    if (const auto * from_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(from.get()))
        return castMatchesParse(column->convertToFullColumnIfLowCardinality(), from_low_cardinality->getDictionaryType(), to);

    /// A null has no value to convert, and the rows under it hold the nested default, which converts.
    if (const auto * from_nullable = typeid_cast<const DataTypeNullable *>(from.get()))
    {
        const auto & col_nullable = assert_cast<const ColumnNullable &>(*column);
        return castMatchesParse(col_nullable.getNestedColumnPtr(), from_nullable->getNestedType(), to);
    }

    auto to_inner = removeNullable(removeLowCardinality(to));

    if (const auto * to_array = typeid_cast<const DataTypeArray *>(to_inner.get()))
    {
        const auto * from_array = typeid_cast<const DataTypeArray *>(from.get());
        if (!from_array)
            return false;
        const auto & col_array = assert_cast<const ColumnArray &>(*column);
        return castMatchesParse(col_array.getDataPtr(), from_array->getNestedType(), to_array->getNestedType());
    }

    /// A CAST to FixedString is implemented only from a string; the parser writes any other value as text.
    if (isFixedString(*to_inner))
        return isStringOrFixedString(*from);

    /// An enum-to-enum CAST copies the numeric values of members not named in both definitions, and a
    /// numeric-to-enum CAST can skip membership validation (check_conversion_from_numbers_to_enum), so a
    /// stored value may be absent from the destination enum. Only an identical enum matches; otherwise the
    /// parser validates membership.
    if (isEnum(*to_inner))
        return from->equals(*to_inner);

    auto all_values_convert_exactly = [&]
    {
        auto probe = castColumnAccurateOrNull({column, from, ""}, makeNullable(removeSimpleAggregateFunction(to_inner, from)));
        auto null_map = assert_cast<const ColumnNullable &>(*probe).tryGetNullMapData();
        return !null_map || memoryIsZero(null_map->data(), 0, null_map->size());
    };

    if (isDateTimeOrDateTime64(*from))
    {
        if (isString(*to_inner) || from->equals(*to_inner))
            return true;
        return isDateTimeOrDateTime64(*to_inner) && all_values_convert_exactly();
    }

    /// A reduced-precision float widened by a CAST keeps its exact bits, while the parser reads its shortest
    /// text (e.g. Float32 0.1 widens to 0.10000000149..., the parser gives 0.1), so only an identical float
    /// type matches.
    if (isFloat(*from) && isFloat(*to_inner))
        return from->equals(*to_inner);

    /// A CAST between a Decimal and a float or another Decimal does decimal arithmetic (e.g. Float64 0.58 to
    /// Decimal64(2) truncates to 0.57), while the parser reads the text, so only an identical type matches.
    if (isDecimal(*from) || isDecimal(*to_inner))
        return from->equals(*to_inner);

    /// A CAST reads a number into Time/Time64 as whole seconds and a Time into a DateTime as 1970-01-01 plus
    /// the time, while the parser reads the text (ticks, the current date), so only an identical type matches.
    if (isTimeOrTime64(*from) || isTimeOrTime64(*to_inner))
        return from->equals(*to_inner);

    /// A CAST writes an Array/Tuple/Map/Variant/Object source in ClickHouse text, not the JSON text the
    /// parser round trips through, so a structural source to String goes through the parser.
    if (isStringOrFixedString(*to_inner) && (from->haveSubtypes() || isDynamic(*from)))
        return false;

    if (!isNumber(*to_inner) || from->equals(*to_inner))
        return true;

    if (isNumber(*from) && isLosslessNumericWidening(*from, *to_inner))
        return true;

    if (!isNumber(*from) && !isStringOrFixedString(*from))
        return false;

    return all_values_convert_exactly();
}

/// Returns true if all variant types in the Dynamic column can be safely CAST to dest_type.
bool canCastDynamicToTyped(const ColumnDynamic & col_dynamic, const DataTypePtr & dest_type)
{
    const auto & variant_info = col_dynamic.getVariantInfo();
    const auto & variant_types = assert_cast<const DataTypeVariant &>(
        *variant_info.variant_type).getVariants();

    /// If shared variant has data, be conservative — fall back.
    if (!col_dynamic.getSharedVariant().empty())
        return false;

    const auto & variant_column = col_dynamic.getVariantColumn();
    for (size_t i = 0; i < variant_types.size(); ++i)
    {
        if (i == col_dynamic.getSharedVariantDiscriminator())
            continue;
        if (!isDynamicElementToTypedCastSafe(variant_types[i], dest_type))
            return false;
        if (!castMatchesParse(variant_column.getVariantPtrByGlobalDiscriminator(i), variant_types[i], dest_type))
            return false;
    }
    return true;
}

/// True if `path` lies below `ancestor` in the JSON path tree: "a.b" does, "ab" does not.
bool isDescendantPath(std::string_view path, std::string_view ancestor)
{
    return path.size() > ancestor.size() && path.starts_with(ancestor) && path[ancestor.size()] == '.';
}

struct ObjectConversionPlan
{
    /// Typed paths in destination but not in source (need dynamic->typed).
    UnorderedMapWithMemoryTracking<String, DataTypePtr> new_typed_paths;

    /// Typed paths in source but not in destination (need typed->dynamic).
    UnorderedMapWithMemoryTracking<String, DataTypePtr> removed_typed_paths;

    /// Typed paths in both but with different types (need CAST).
    /// Maps path -> (from_type, to_type).
    UnorderedMapWithMemoryTracking<String, std::pair<DataTypePtr, DataTypePtr>> changed_typed_paths;

    /// Typed paths in both with the same type (reuse column pointer).
    UnorderedSetWithMemoryTracking<String> unchanged_typed_paths;

    /// New SKIP exact paths (in destination but not in source).
    UnorderedSetWithMemoryTracking<String> new_skip_paths;

    /// All destination SKIP REGEXP patterns, compiled once for all blocks. Every one is applied, even a
    /// pattern already in the source type, because its match mode is a setting rather than part of the type,
    /// so the source may have been filtered under another mode. Shared so the plan stays copyable.
    VectorWithMemoryTracking<std::shared_ptr<const re2::RE2>> skip_regexps;

    /// Whether max_dynamic_paths or max_dynamic_types changed.
    bool dynamic_limits_changed = false;

    /// Whether any changed typed path involves a structural type.
    bool has_structural_type_change = false;

    /// New typed paths with no other destination typed path below them. The parser treats those as
    /// scalar slots and never descends into an object there, so rows holding data below them are
    /// invalid; a new typed path that does have one below it makes the parser descend instead.
    UnorderedSetWithMemoryTracking<String> new_leaf_typed_paths;

    [[nodiscard]] bool canOptimize() const
    {
        return !dynamic_limits_changed && !has_structural_type_change;
    }

    [[nodiscard]] bool isIdentity() const
    {
        return new_typed_paths.empty()
            && removed_typed_paths.empty()
            && changed_typed_paths.empty()
            && new_skip_paths.empty()
            && skip_regexps.empty()
            && !dynamic_limits_changed;
    }

    [[nodiscard]] bool hasNewSkipRules() const
    {
        return !new_skip_paths.empty() || !skip_regexps.empty();
    }
};

ObjectConversionPlan buildObjectConversionPlan(
    const DataTypeObject & src_type,
    const DataTypeObject & dst_type)
{
    ObjectConversionPlan plan;

    plan.dynamic_limits_changed =
        (src_type.getMaxDynamicPaths() != dst_type.getMaxDynamicPaths())
        || (src_type.getMaxDynamicTypes() != dst_type.getMaxDynamicTypes());

    const auto & src_typed = src_type.getTypedPaths();
    const auto & dst_typed = dst_type.getTypedPaths();

    /// Find new, removed, changed, and unchanged typed paths.
    for (const auto & [path, dst_path_type] : dst_typed)
    {
        auto it = src_typed.find(path);
        if (it == src_typed.end())
        {
            plan.new_typed_paths[path] = dst_path_type;
            if (isStructuralTypeForJSON(dst_path_type))
                plan.has_structural_type_change = true;
        }
        else
        {
            /// Only an identical type is reused as is, CAST decides for any other. A renamed type that equals
            /// the source one keeps its structure, so it needs no format+parse fallback, unless it has a
            /// Variant, whose CAST matches alternatives by name and rejects renamed ones.
            if (it->second->getName() == dst_path_type->getName())
            {
                plan.unchanged_typed_paths.insert(path);
            }
            else
            {
                plan.changed_typed_paths[path] = {it->second, dst_path_type};
                const bool structural = it->second->equals(*dst_path_type)
                    ? anyInTypeTree(*it->second, [](const IDataType & t) { return isVariant(t); })
                    : isStructuralTypeForJSON(it->second) || isStructuralTypeForJSON(dst_path_type);
                if (structural)
                    plan.has_structural_type_change = true;
            }
        }
    }

    for (const auto & [path, src_path_type] : src_typed)
    {
        if (!dst_typed.contains(path))
        {
            plan.removed_typed_paths[path] = src_path_type;
            if (isStructuralTypeForJSON(src_path_type))
                plan.has_structural_type_change = true;
        }
    }

    /// Find new skip rules.
    const auto & src_skip = src_type.getPathsToSkip();
    const auto & dst_skip = dst_type.getPathsToSkip();
    for (const auto & path : dst_skip)
    {
        if (!src_skip.contains(path))
            plan.new_skip_paths.insert(path);
    }

    for (const auto & [path, _] : plan.new_typed_paths)
    {
        auto is_below_path = [&](const auto & entry) { return isDescendantPath(entry.first, path); };
        if (std::none_of(dst_typed.begin(), dst_typed.end(), is_below_path))
            plan.new_leaf_typed_paths.insert(path);
    }

    /// Apply every destination regexp, including one already in the source type: its match mode is a
    /// setting, so the source may have been filtered under another mode (see shouldSkip). A true
    /// self-conversion is handled earlier by the identity wrapper, so this does not re-filter a no-op cast.
    for (const auto & regexp : dst_type.getPathRegexpsToSkip())
        plan.skip_regexps.push_back(std::make_shared<const re2::RE2>(regexp));

    return plan;
}

/// Check if any shared data entry matches a new typed path (binary search per row).
bool sharedDataIsAffectedByNewTypedPaths(
    const ColumnObject & src,
    const ObjectConversionPlan & plan)
{
    auto [paths_col, values_col] = src.getSharedDataPathsAndValues();
    if (paths_col->empty())
        return false;

    const auto & shared_data_offsets = src.getSharedDataOffsets();
    for (size_t row = 0; row < shared_data_offsets.size(); ++row)
    {
        size_t start = shared_data_offsets[static_cast<ssize_t>(row) - 1];
        size_t end = shared_data_offsets[row];
        if (start == end)
            continue;

        for (const auto & [path, _] : plan.new_typed_paths)
        {
            size_t lower_bound = ColumnObject::findPathLowerBoundInSharedData(path, *paths_col, start, end);
            if (lower_bound < end && paths_col->getDataAt(lower_bound) == path)
                return true;
        }
    }
    return false;
}

/// Check if any shared data entry is affected by new typed paths or skip rules (linear scan).
template <typename SkipPredicate>
bool sharedDataIsAffected(
    const ColumnObject & src,
    const ObjectConversionPlan & plan,
    const SkipPredicate & shouldSkip)
{
    auto [paths_col, values_col] = src.getSharedDataPathsAndValues();
    if (paths_col->empty())
        return false;

    for (size_t i = 0; i < paths_col->size(); ++i)
    {
        auto path = paths_col->getDataAt(i);
        if (plan.new_typed_paths.contains(String(path)))
            return true;
        if (shouldSkip(path))
            return true;
    }
    return false;
}

/// True if a row holds source data below a new leaf typed path that has no scalar value at the leaf
/// itself. The optimized path cannot build the leaf from such a row: depending on the leaf type the
/// parser rejects the object, stringifies it, or infers a variant, and it never reuses the paths
/// below. Such a block is handed to format+parse, which reproduces whatever the parser would do.
bool newLeafTypedPathsNeedFormatParse(
    const ColumnObject & src,
    const ObjectConversionPlan & plan,
    size_t rows,
    bool skip_null_typed_paths)
{
    /// An empty block reads no value, so nothing is below any leaf.
    if (plan.new_leaf_typed_paths.empty() || rows == 0)
        return false;

    const auto & src_typed_paths = src.getTypedPaths();
    const auto & src_dynamic_paths = src.getDynamicPaths();
    const auto & sorted_dynamic_paths = src.getSortedDynamicPaths();
    auto [shared_data_paths, shared_data_values] = src.getSharedDataPathsAndValues();
    const auto & shared_data_offsets = src.getSharedDataOffsets();
    const bool has_shared_data = !shared_data_paths->empty();

    /// A dynamic path column is NULL exactly in the rows where the path is absent, and ColumnVariant
    /// counts its NULLs from the variant sizes without touching the data.
    auto absent_rows = [](const IColumn & column) { return column.getNumberOfDefaultRows(); };

    struct Leaf
    {
        std::string_view path;
        String descendant_prefix;                   /// "<path>.", the start of the range of paths below the leaf
        const IColumn * scalar = nullptr;           /// dynamic path at the leaf, absent in some rows
        VectorWithMemoryTracking<const IColumn *> below;
        bool always_below = false;                  /// data below the leaf in every row
    };

    VectorWithMemoryTracking<Leaf> leaves;

    for (const auto & path : plan.new_leaf_typed_paths)
    {
        Leaf leaf;
        leaf.path = path;
        leaf.descendant_prefix = path + '.';

        if (auto it = src_dynamic_paths.find(path); it != src_dynamic_paths.end())
        {
            size_t absent = absent_rows(*it->second);
            /// A scalar in every row, so the parser always fills the typed path.
            if (absent == 0)
                continue;
            if (absent != rows)
                leaf.scalar = it->second.get();
        }

        /// A source typed path below the leaf is necessarily removed, since a destination path below the
        /// leaf would have kept it out of new_leaf_typed_paths. A typed path holds a value in every row,
        /// except a Nullable one under type_json_skip_null_typed_paths: the serializer omits it where it is
        /// null, so it is checked per row like a dynamic path.
        for (const auto & [removed_path, removed_type] : plan.removed_typed_paths)
        {
            if (!isDescendantPath(removed_path, path))
                continue;
            if (skip_null_typed_paths && (removed_type->isNullable() || removed_type->isLowCardinalityNullable()))
                leaf.below.push_back(src_typed_paths.at(removed_path).get());
            else
                leaf.always_below = true;
        }

        /// Everything below the leaf is one contiguous range starting at "<leaf>.".
        for (auto it = sorted_dynamic_paths.lower_bound(leaf.descendant_prefix); it != sorted_dynamic_paths.end() && it->starts_with(leaf.descendant_prefix); ++it)
        {
            const auto & column = src_dynamic_paths.at(String(*it));
            size_t absent = absent_rows(*column);
            if (absent == rows)
                continue;
            if (absent == 0)
                leaf.always_below = true;
            else
                leaf.below.push_back(column.get());
        }

        /// Nothing below this leaf in this source, so no row can be invalid.
        if (!leaf.always_below && leaf.below.empty() && !has_shared_data)
            continue;

        /// Every row holds data below the leaf and nothing can supply a scalar.
        if (leaf.always_below && !leaf.scalar && !has_shared_data)
            return true;

        leaves.push_back(std::move(leaf));
    }

    if (leaves.empty())
        return false;

    /// Sorted so the lower bound found for one leaf bounds the search for the next one in the row.
    std::sort(leaves.begin(), leaves.end(), [](const Leaf & lhs, const Leaf & rhs) { return lhs.path < rhs.path; });

    for (size_t row = 0; row != rows; ++row)
    {
        size_t search_start = has_shared_data ? shared_data_offsets[static_cast<ssize_t>(row) - 1] : 0;
        const size_t search_end = has_shared_data ? shared_data_offsets[row] : 0;

        for (const auto & leaf : leaves)
        {
            if (leaf.scalar && !leaf.scalar->isNullAt(row))
                continue;

            bool has_value_below = leaf.always_below;

            if (search_start != search_end)
            {
                /// The leaf itself and the range below it ("<leaf>.") need separate lookups: a sibling key
                /// such as "a!" sorts between "a" and "a.", so a single lower bound of "a" could stop there
                /// and miss "a.b". Paths are sorted within a row and leaves across rows, so the bounds advance.
                size_t exact_lower_bound
                    = ColumnObject::findPathLowerBoundInSharedData(leaf.path, *shared_data_paths, search_start, search_end);
                search_start = exact_lower_bound;
                if (exact_lower_bound != search_end && shared_data_paths->getDataAt(exact_lower_bound) == leaf.path)
                    continue;
                size_t below_lower_bound
                    = ColumnObject::findPathLowerBoundInSharedData(leaf.descendant_prefix, *shared_data_paths, exact_lower_bound, search_end);
                if (below_lower_bound != search_end && isDescendantPath(shared_data_paths->getDataAt(below_lower_bound), leaf.path))
                    has_value_below = true;
            }

            if (!has_value_below)
            {
                for (const auto * column : leaf.below)
                {
                    if (!column->isNullAt(row))
                    {
                        has_value_below = true;
                        break;
                    }
                }
            }

            if (has_value_below)
                return true;
        }
    }

    return false;
}

/// Settings for writing values as JSON text that is parsed back right away: numbers are written unquoted
/// so they are read back as numbers, and inf and nan, which JSON has no number for, are quoted instead of
/// being written as null. Decimals keep the user's quoting: an unquoted decimal is read back through Float64.
FormatSettings getJSONRoundTripFormatSettings(const FormatSettings & format_settings)
{
    FormatSettings result = format_settings;
    result.json.quote_64bit_integers = false;
    result.json.quote_64bit_floats = false;
    result.json.quote_denormals = true;
    /// An internal round trip must be lossless and independent of the user's presentation settings, which
    /// would otherwise change the stored value.
    result.float_precision = 0;
    result.decimal_trailing_zeros = false;
    result.trim_fixed_string = false;
    result.always_write_decimal_point_in_float_and_decimal = false;
    result.interval_output_format = FormatSettings::IntervalOutputFormat::Numeric;
    result.bool_true_representation = "true";
    result.bool_false_representation = "false";
    result.json.write_named_tuples_as_objects = true;
    result.json.skip_null_value_in_named_tuples = false;
    result.json.write_map_as_array_of_tuples = false;
    /// The text holds stored values, not user input, so a date/time is read back in its type's zone.
    result.session_time_zone = nullptr;
    return result;
}

/// The round trip of the optimized conversion: a DateTime is written as a CAST to String writes it, so a
/// value converted through text does not depend on date_time_output_format or on how it is stored.
FormatSettings getJSONRoundTripFormatSettingsForValues(const FormatSettings & format_settings)
{
    FormatSettings result = getJSONRoundTripFormatSettings(format_settings);
    result.date_time_output_format = FormatSettings::DateTimeOutputFormat::Simple;
    return result;
}

/// The round trip of date and time values into date and time values: text holds the wall clock of a
/// DateTime without its time zone, so it would come back at another instant in another zone or in the
/// repeated hour of a daylight saving time fall-back. ISO text in UTC carries the instant; it is ours,
/// so it is read with best effort whatever date_time_input_format says for user text.
FormatSettings getJSONRoundTripFormatSettingsForInstants(const FormatSettings & format_settings)
{
    FormatSettings result = getJSONRoundTripFormatSettings(format_settings);
    result.date_time_output_format = FormatSettings::DateTimeOutputFormat::ISO;
    result.date_time_input_format = FormatSettings::DateTimeInputFormat::BestEffort;
    return result;
}

/// Convert a single typed path column to ColumnDynamic.
/// Uses the JSON parser + DynamicNode path (via buildJSONExtractTree) to ensure
/// type inference matches the standard Object deserialization pipeline.
ColumnPtr convertTypedColumnToDynamic(
    const ColumnPtr & src_column,
    const DataTypePtr & src_type,
    size_t max_dynamic_types,
    size_t rows,
    const FormatSettings & format_settings)
{
    auto dynamic_type = make_intrusive<DataTypeDynamic>(max_dynamic_types);
    auto dynamic_column = dynamic_type->createColumn();
    auto & col_dynamic = assert_cast<ColumnDynamic &>(*dynamic_column);
    col_dynamic.reserve(rows);

    auto src_serialization = src_type->getDefaultSerialization();
    auto dynamic_node = buildJSONExtractTree<JSONParserForConversion>(dynamic_type, "JSON type conversion");
    JSONParserForConversion parser;
    /// A nested JSON value reads these object-parser flags, so take them from the format settings as
    /// SerializationJSON::deserializeObject does; a default construction would change stored keys and paths.
    JSONExtractInsertSettings insert_settings;
    insert_settings.escape_dots_in_json_keys = format_settings.json.json_type_escape_dots_in_keys;
    insert_settings.skip_invalid_typed_paths = format_settings.json.type_json_skip_invalid_typed_paths;
    insert_settings.use_partial_match_to_skip_paths_by_regexp = format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp;

    const FormatSettings values_format_settings = getJSONRoundTripFormatSettingsForValues(format_settings);
    const FormatSettings instants_format_settings = getJSONRoundTripFormatSettingsForInstants(format_settings);

    /// A row whose date and time values the parser infers as date and time values again keeps their instants
    /// through ISO text in UTC. Any other row, such as one with a DateTime64 outside DateTime64(9), which is
    /// inferred as a String, is written as a CAST to String writes it.
    const bool infers_date_times = format_settings.try_infer_datetimes
        && anyInTypeTree(*src_type, [](const IDataType & t) { return isDateTimeOrDateTime64(t); });
    const ColumnPtr full_column = infers_date_times ? recursiveRemoveLowCardinality(src_column) : nullptr;
    const DataTypePtr full_type = infers_date_times ? recursiveRemoveLowCardinality(src_type) : nullptr;

    WriteBufferFromOwnString write_buf;
    for (size_t i = 0; i < rows; ++i)
    {
        const FormatSettings & json_format_settings = infers_date_times && fitsIntoMaxScaleDateTime64(*full_column, *full_type, i, i + 1)
            ? instants_format_settings
            : values_format_settings;

        write_buf.restart();
        src_serialization->serializeTextJSON(*src_column, i, write_buf, json_format_settings);

        JSONParserForConversion::Element element;
        if (!parser.parse(write_buf.str(), element))
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot parse JSON value during type conversion: {}",
                write_buf.str().substr(0, 100));

        String error;
        if (!dynamic_node->insertResultToColumn(col_dynamic, element, insert_settings, json_format_settings, error))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot insert value into Dynamic column during type conversion: {}", error);
    }

    return dynamic_column;
}

/// Convert a ColumnDynamic to a typed column.
/// Uses the JSON parser + typed node path (via buildJSONExtractTree) to ensure
/// value extraction matches the standard Object deserialization pipeline.
/// When skip_on_failure is true, rows that fail parsing or type coercion get a default
/// value instead of raising an exception (matches `type_json_skip_invalid_typed_paths` behavior).
ColumnPtr convertDynamicColumnToTyped(
    const ColumnPtr & src_column,
    const DataTypePtr & dest_type,
    size_t rows,
    const FormatSettings & format_settings,
    bool skip_on_failure = false)
{
    auto dynamic_type = make_intrusive<DataTypeDynamic>();
    auto dest_column = dest_type->createColumn();
    auto dynamic_serialization = dynamic_type->getDefaultSerialization();
    auto typed_node = buildJSONExtractTree<JSONParserForConversion>(dest_type, "JSON type conversion");
    JSONParserForConversion parser;
    /// A nested JSON destination reads these object-parser flags, so take them from the format settings as
    /// SerializationJSON::deserializeObject does; a default construction would change stored keys and paths.
    JSONExtractInsertSettings insert_settings;
    insert_settings.escape_dots_in_json_keys = format_settings.json.json_type_escape_dots_in_keys;
    insert_settings.skip_invalid_typed_paths = format_settings.json.type_json_skip_invalid_typed_paths;
    insert_settings.use_partial_match_to_skip_paths_by_regexp = format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp;

    const FormatSettings round_trip_format_settings = getJSONRoundTripFormatSettingsForValues(format_settings);
    const FormatSettings instants_format_settings = getJSONRoundTripFormatSettingsForInstants(format_settings);
    const auto & col_dynamic = assert_cast<const ColumnDynamic &>(*src_column);
    const bool dest_has_date_time = anyInTypeTree(*dest_type, [](const IDataType & t) { return isDateTimeOrDateTime64(t); });

    WriteBufferFromOwnString write_buf;
    for (size_t i = 0; i < rows; ++i)
    {
        if (src_column->isNullAt(i))
        {
            dest_type->insertDefaultInto(*dest_column);
            continue;
        }

        const FormatSettings & json_format_settings = dest_has_date_time && convertsDateTimeValue(col_dynamic.getTypeAt(i), dest_type)
            ? instants_format_settings
            : round_trip_format_settings;

        write_buf.restart();
        dynamic_serialization->serializeTextJSON(*src_column, i, write_buf, json_format_settings);

        JSONParserForConversion::Element element;
        if (!parser.parse(write_buf.str(), element))
        {
            if (skip_on_failure)
            {
                dest_type->insertDefaultInto(*dest_column);
                continue;
            }
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot parse JSON value during type conversion: {}",
                write_buf.str().substr(0, 100));
        }

        String error;
        if (!typed_node->insertResultToColumn(*dest_column, element, insert_settings, json_format_settings, error))
        {
            if (skip_on_failure)
            {
                dest_type->insertDefaultInto(*dest_column);
                continue;
            }
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot insert value into typed column during type conversion: {}", error);
        }
    }

    return dest_column;
}

/// Convert a typed column from one type to another using format+parse.
/// On each row, serializes the source value to JSON text, parses it, and inserts via
/// the JSONExtractTree node for the destination type.
/// When skip_on_failure is true, rows that fail parsing or type coercion get a default
/// value (matches `type_json_skip_invalid_typed_paths` behavior); otherwise the failure
/// is propagated as an exception, matching the strict legacy format+parse contract.
ColumnPtr convertTypedColumnToTyped(
    const ColumnPtr & src_column,
    const DataTypePtr & src_type,
    const DataTypePtr & dest_type,
    size_t rows,
    const FormatSettings & format_settings,
    bool skip_on_failure)
{
    auto dest_column = dest_type->createColumn();
    auto src_serialization = src_type->getDefaultSerialization();
    auto typed_node = buildJSONExtractTree<JSONParserForConversion>(dest_type, "JSON type conversion");
    JSONParserForConversion parser;
    /// A nested JSON destination reads these object-parser flags, so take them from the format settings as
    /// SerializationJSON::deserializeObject does; a default construction would change stored keys and paths.
    JSONExtractInsertSettings insert_settings;
    insert_settings.escape_dots_in_json_keys = format_settings.json.json_type_escape_dots_in_keys;
    insert_settings.skip_invalid_typed_paths = format_settings.json.type_json_skip_invalid_typed_paths;
    insert_settings.use_partial_match_to_skip_paths_by_regexp = format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp;

    FormatSettings json_format_settings = isDateTimeToDateTimeConversion(src_type, dest_type)
        ? getJSONRoundTripFormatSettingsForInstants(format_settings)
        : getJSONRoundTripFormatSettingsForValues(format_settings);

    /// A null under type_json_skip_null_typed_paths is not written at all, so the value never reaches
    /// the parser and the destination keeps its default. Serializing it as `null` instead would make
    /// the destination node reject it. The type decides, as a LowCardinality column is not Nullable itself.
    const bool null_omits_path = format_settings.json.type_json_skip_null_typed_paths && removeLowCardinality(src_type)->isNullable();

    WriteBufferFromOwnString write_buf;
    for (size_t i = 0; i < rows; ++i)
    {
        if (null_omits_path && src_column->isNullAt(i))
        {
            dest_type->insertDefaultInto(*dest_column);
            continue;
        }

        write_buf.restart();
        src_serialization->serializeTextJSON(*src_column, i, write_buf, json_format_settings);

        JSONParserForConversion::Element element;
        if (!parser.parse(write_buf.str(), element))
        {
            if (skip_on_failure)
            {
                dest_type->insertDefaultInto(*dest_column);
                continue;
            }
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot parse JSON value during type conversion: {}",
                write_buf.str().substr(0, 100));
        }

        String error;
        if (!typed_node->insertResultToColumn(*dest_column, element, insert_settings, json_format_settings, error))
        {
            if (skip_on_failure)
            {
                dest_type->insertDefaultInto(*dest_column);
                continue;
            }
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot insert value into typed column during type conversion: {}", error);
        }
    }

    return dest_column;
}

/// Same as castColumn(), except that the CAST is built from the given conversion settings.
/// castColumn() builds it without a context, which silently discards every user setting.
ColumnPtr castColumnWithSettings(
    const ColumnWithTypeAndName & arg,
    const DataTypePtr & type,
    const FunctionConvertSettingsPtr & convert_settings,
    CastType cast_type)
{
    ColumnsWithTypeAndName arguments
    {
        arg,
        {
            DataTypeString().createColumnConst(arg.column->size(), type->getName()),
            make_intrusive<DataTypeString>(),
            ""
        }
    };

    auto func_cast = createFunctionBaseCast(
        convert_settings, cast_type == CastType::accurate ? "accurateCast" : "_CAST", arguments, type, {}, cast_type,
        /*nulls_from_source_only=*/ false);
    return func_cast->execute(arguments, type, arg.column->size(), /* dry_run = */ false);
}

/// A CAST from a string to Nullable(T) returns NULL for a value it cannot parse, while the parser rejects it.
/// Casting a non-Nullable source to T and wrapping the result in Nullable keeps the rejection. Returns nullptr
/// for a Nullable string source to a Nullable destination: the rows under its NULLs hold an empty string,
/// which a strict CAST would reject, so that case has to go through the parser.
ColumnPtr castColumnRejectingInvalid(
    const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to, const FunctionConvertSettingsPtr & convert_settings)
{
    const bool from_nullable = from->isNullable() || from->isLowCardinalityNullable();
    if (const auto * to_nullable = typeid_cast<const DataTypeNullable *>(to.get()); to_nullable && !from_nullable)
    {
        auto nested = castColumnRejectingInvalid(column, from, to_nullable->getNestedType(), convert_settings);
        return nested ? makeNullable(nested) : nullptr;
    }

    const auto * from_array = typeid_cast<const DataTypeArray *>(from.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to.get());
    if (from_array && to_array)
    {
        const auto & col_array = assert_cast<const ColumnArray &>(*column);
        auto nested = castColumnRejectingInvalid(col_array.getDataPtr(), from_array->getNestedType(), to_array->getNestedType(), convert_settings);
        return nested ? ColumnArray::create(nested, col_array.getOffsetsPtr()) : nullptr;
    }

    if (from_nullable && isStringOrFixedString(*removeNullable(removeLowCardinality(from))) && removeLowCardinality(to)->isNullable())
        return nullptr;

    return castColumnWithSettings({column, from, ""}, to, convert_settings, CastType::nonAccurate);
}

/// Main optimized Object-to-Object conversion.
ColumnPtr convertObjectColumns(
    const ColumnPtr & src_col_ptr,
    const DataTypeObject & dst_type,
    const ObjectConversionPlan & plan,
    size_t rows,
    const FormatSettings & format_settings,
    const FunctionConvertSettingsPtr & convert_settings,
    std::optional<NullMapView> source_null_map)
{
    const auto & src = assert_cast<const ColumnObject &>(*src_col_ptr);
    const auto & src_typed_paths = src.getTypedPaths();
    const auto & src_dynamic_paths = src.getDynamicPaths();

    size_t dst_global_max_dynamic_paths = dst_type.getMaxDynamicPaths();
    size_t dst_max_dynamic_types = dst_type.getMaxDynamicTypes();

    /// ======================== Phase 1: Build skip predicate ========================

    const bool has_new_skip_rules = plan.hasNewSkipRules();

    auto shouldSkip = [&](std::string_view path) -> bool
    {
        if (!has_new_skip_rules)
            return false;

        for (const auto & skip_path : plan.new_skip_paths)
        {
            if (path == skip_path || isDescendantPath(path, skip_path))
                return true;
        }

        /// The parser applies SKIP REGEXP while descending each object level, so a match on any ancestor
        /// removes its whole subtree. Test every ancestor prefix as well as the full path, starting with
        /// the root object's own empty path: a match there skips the whole document.
        const bool partial = format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp;
        auto matchesRegexp = [partial](std::string_view prefix, const auto & regexp)
        {
            const re2::StringPiece piece(prefix.data(), prefix.size());
            return partial ? RE2::PartialMatch(piece, *regexp) : RE2::FullMatch(piece, *regexp);
        };

        for (const auto & regexp : plan.skip_regexps)
        {
            if (matchesRegexp({}, regexp))
                return true;

            for (size_t pos = 0;;)
            {
                size_t dot = path.find('.', pos);
                std::string_view prefix = dot == std::string_view::npos ? path : path.substr(0, dot);
                if (matchesRegexp(prefix, regexp))
                    return true;
                if (dot == std::string_view::npos)
                    break;
                pos = dot + 1;
            }
        }

        return false;
    };

    const bool skip_invalid = format_settings.json.type_json_skip_invalid_typed_paths;

    /// The paths of a NULL row of a Nullable source hold placeholders, which a conversion could reject.
    IColumn::Filter not_null;
    size_t not_null_rows = rows;
    if (source_null_map && !memoryIsZero(source_null_map->data(), 0, rows))
    {
        not_null.resize(rows);
        for (size_t row = 0; row < rows; ++row)
            not_null[row] = !(*source_null_map)[row];
        not_null_rows = countBytesInFilter(not_null);
    }
    const bool has_source_nulls = not_null_rows != rows;
    auto filterNotNull = [&](const ColumnPtr & column) { return has_source_nulls ? column->filter(not_null, not_null_rows) : column; };
    auto expandNotNull = [&](ColumnPtr column) -> ColumnPtr
    {
        if (!has_source_nulls)
            return column;
        auto expanded = IColumn::mutate(std::move(column));
        expanded->expand(not_null, /*inverted=*/ false);
        return expanded;
    };

    /// A new leaf typed path with source data below it (an object in that row) is left to format+parse:
    /// the optimized path cannot build the leaf from the reused sub-columns, and what the parser does
    /// there depends on the leaf type (reject, stringify, infer).
    if (newLeafTypedPathsNeedFormatParse(src, plan, rows, format_settings.json.type_json_skip_null_typed_paths))
        return {};

    /// ======================== Phase 2: Classify source dynamic paths ========================

    /// Paths that stay as dynamic (not skipped, not promoted to typed).
    VectorWithMemoryTracking<String> src_dynamic_paths_to_reuse;
    /// Paths that become typed paths in destination.
    UnorderedSetWithMemoryTracking<String> src_dynamic_paths_to_typed;

    for (const auto & [path, _col] : src_dynamic_paths)
    {
        if (shouldSkip(path))
            continue;
        if (plan.new_typed_paths.contains(path))
            src_dynamic_paths_to_typed.insert(path);
        else
            src_dynamic_paths_to_reuse.push_back(path);
    }

    /// ======================== Phase 3: Build destination typed paths ========================

    using PathToColumnMap = UnorderedMapWithMemoryTracking<String, ColumnPtr>;
    PathToColumnMap dst_typed_columns;

    const auto & dst_typed_path_types = dst_type.getTypedPaths();

    /// Unchanged typed paths: reuse by pointer (unless a new skip rule matches).
    for (const auto & path : plan.unchanged_typed_paths)
    {
        if (shouldSkip(path))
        {
            /// New skip rule covers this typed path — fill with defaults, matching format+parse behavior.
            const auto & type = dst_typed_path_types.at(path);
            auto col = type->createColumn();
            type->insertManyDefaultsInto(*col, rows);
            dst_typed_columns[path] = std::move(col);
        }
        else
        {
            auto it = src_typed_paths.find(path);
            dst_typed_columns[path] = it->second;
        }
    }

    /// Changed typed paths: CAST (unless a new skip rule matches).
    for (const auto & [path, type_pair] : plan.changed_typed_paths)
    {
        const auto & [from_tp, to_tp] = type_pair;
        if (shouldSkip(path))
        {
            auto col = to_tp->createColumn();
            to_tp->insertManyDefaultsInto(*col, rows);
            dst_typed_columns[path] = std::move(col);
        }
        else
        {
            const ColumnPtr path_col = filterNotNull(src_typed_paths.find(path)->second);

            /// Stripping Nullable and casting reproduces the parser only when a source NULL maps to the
            /// destination default: nothing but the Nullable wrapper may differ (else the converted source
            /// default diverges from the destination default), the destination default must be the plain
            /// zero CAST produces (not e.g. an Enum's first value), and a NULL must become a default at all.
            /// A NULL becomes a default with null_as_default, or with type_json_skip_null_typed_paths when the
            /// path itself is the dropped Nullable, since then it is left out of the serialized object.
            /// Between DateTime types the defaults are the same instant, so the nested types may differ.
            const bool converts_instants = isDateTimeToDateTimeConversion(from_tp, to_tp);
            const bool nullable_mismatch = hasNullableMismatchForCast(from_tp, to_tp);
            const bool can_strip_nullable = nullable_mismatch
                && (converts_instants || nullableMismatchIsOnlyDifference(from_tp, to_tp))
                && strippedNullsGetTrivialDefaults(from_tp, to_tp)
                && (format_settings.null_as_default
                    || (format_settings.json.type_json_skip_null_typed_paths
                        && !hasNullableMismatchForCast(removeNullableOrLowCardinalityNullable(from_tp), to_tp)));

            /// A CAST between DateTime types cannot fail and does not depend on how the values are written as text.
            if ((!converts_instants
                    && (skip_invalid
                        || needsFormatParseFallback(from_tp, format_settings)
                        || parsesDateTimeNumbersUnlikeCast(to_tp, format_settings)))
                || (nullable_mismatch && !can_strip_nullable))
            {
                dst_typed_columns[path] = expandNotNull(
                    convertTypedColumnToTyped(path_col, from_tp, to_tp, not_null_rows, format_settings, /*skip_on_failure=*/skip_invalid));
            }
            else
            {
                auto src_col = path_col;
                auto src_type = from_tp;

                /// Strip Nullable where destination is non-Nullable to avoid
                /// CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN from CAST. NULL rows become the nested
                /// type default, which is what the parser inserts here (see can_strip_nullable).
                if (nullable_mismatch)
                {
                    if (auto stripped = removeNullableForCast(src_col, src_type, to_tp))
                    {
                        src_col = std::move(stripped->first);
                        src_type = std::move(stripped->second);
                    }
                }

                ColumnPtr cast_result;
                if (castMatchesParse(src_col, src_type, to_tp))
                    cast_result = castColumnRejectingInvalid(src_col, src_type, to_tp, convert_settings);

                dst_typed_columns[path] = expandNotNull(cast_result
                    ? cast_result
                    : convertTypedColumnToTyped(path_col, from_tp, to_tp, not_null_rows, format_settings, /*skip_on_failure=*/skip_invalid));
            }
        }
    }

    /// New typed paths from dynamic.
    for (const auto & path : src_dynamic_paths_to_typed)
    {
        auto it_type = plan.new_typed_paths.find(path);
        const ColumnPtr & src_path_col = src_dynamic_paths.find(path)->second;
        const auto & dynamic_col = assert_cast<const ColumnDynamic &>(*src_path_col);

        /// Any value converts to String, so a NULL row needs no filtering there.
        if (!skip_invalid && isString(it_type->second) && canCastDynamicToTyped(dynamic_col, it_type->second))
        {
            dst_typed_columns[path] = castColumnWithSettings(
                {src_path_col, make_intrusive<DataTypeDynamic>(dst_max_dynamic_types), ""}, it_type->second, convert_settings, CastType::accurate);
            continue;
        }

        const ColumnPtr path_col = filterNotNull(src_path_col);
        if (skip_invalid)
        {
            /// When type_json_skip_invalid_typed_paths is enabled, always use format+parse
            /// with per-row failure handling to match the JSON parser contract.
            dst_typed_columns[path] = expandNotNull(convertDynamicColumnToTyped(
                path_col, it_type->second, not_null_rows, format_settings, /*skip_on_failure=*/true));
        }
        else if (it_type->second->isDefaultInsertTrivial()
            && canCastDynamicToTyped(dynamic_col, it_type->second))
        {
            /// CAST fills an absent (NULL) row with the plain zero, so it is only correct for a destination
            /// whose default is that zero; an Enum and the like need the parser's insertDefaultInto.
            auto dynamic_type = make_intrusive<DataTypeDynamic>(dst_max_dynamic_types);
            dst_typed_columns[path] = expandNotNull(castColumnWithSettings(
                {path_col, dynamic_type, ""}, it_type->second, convert_settings, CastType::accurate));
        }
        else
        {
            dst_typed_columns[path] = expandNotNull(convertDynamicColumnToTyped(
                path_col, it_type->second, not_null_rows, format_settings));
        }
    }

    /// New typed paths not from dynamic — will be filled from shared data in Phase 7 or defaults in Phase 8.
    /// Create empty mutable columns for them now.
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> new_typed_path_mutable_columns;
    for (const auto & [path, tp] : plan.new_typed_paths)
    {
        if (!src_dynamic_paths_to_typed.contains(path))
        {
            new_typed_path_mutable_columns[path] = tp->createColumn();
            new_typed_path_mutable_columns[path]->reserve(rows);
        }
    }

    /// ======================== Phase 4: Build destination dynamic paths ========================

    PathToColumnMap dst_dynamic_columns;

    for (const auto & path : src_dynamic_paths_to_reuse)
    {
        auto it = src_dynamic_paths.find(path);
        dst_dynamic_columns[path] = it->second;
    }

    /// ======================== Phase 5: Convert removed typed paths ========================

    /// A limit that parsing settings put on the source instance rather than on the type travels with
    /// the data (see ColumnObject::insertRangeFrom), so a path promoted here must fit within it and
    /// overflow into shared data otherwise. Paths already materialised cannot be taken back, so the
    /// bound cannot go below their number.
    size_t dst_max_dynamic_paths_upper_bound
        = std::max(std::min(dst_global_max_dynamic_paths, src.getMaxDynamicPathsUpperBound()), dst_dynamic_columns.size());

    size_t available_dynamic_slots = dst_max_dynamic_paths_upper_bound > dst_dynamic_columns.size()
        ? dst_max_dynamic_paths_upper_bound - dst_dynamic_columns.size()
        : 0;

    /// Sort removed typed paths for deterministic ordering.
    VectorWithMemoryTracking<String> sorted_removed_typed_paths;
    sorted_removed_typed_paths.reserve(plan.removed_typed_paths.size());
    for (const auto & [path, _] : plan.removed_typed_paths)
        sorted_removed_typed_paths.push_back(path);
    std::sort(sorted_removed_typed_paths.begin(), sorted_removed_typed_paths.end());

    /// Removed typed paths that overflow into shared data: (path, ColumnDynamic).
    VectorWithMemoryTracking<std::pair<String, ColumnPtr>> removed_typed_paths_to_shared_data;

    for (const auto & path : sorted_removed_typed_paths)
    {
        /// Skip removed typed paths that match destination skip rules.
        if (shouldSkip(path))
            continue;

        auto it_type = plan.removed_typed_paths.find(path);
        auto it_col = src_typed_paths.find(path);

        /// Produce a ColumnDynamic from the typed column.
        /// Check if settings require format+parse fallback before trying the fast CAST path.
        ColumnPtr dynamic_col;
        auto promoted = needsFormatParseFallback(it_type->second, format_settings)
            ? nullptr
            : getPromotedTypeForDynamic(it_type->second, format_settings);
        if (promoted)
        {
            auto full_column = recursiveRemoveLowCardinality(it_col->second);
            auto full_type = recursiveRemoveLowCardinality(it_type->second);
            if (!fitsIntoMaxScaleDateTime64(*full_column, *full_type) || hasNonFiniteFloats(*full_column, *full_type)
                || !uint64ValuesFitInt64(*full_column, *full_type))
                promoted = nullptr;
        }
        if (promoted)
        {
            auto dynamic_type = make_intrusive<DataTypeDynamic>(dst_max_dynamic_types);
            ColumnPtr promoted_col = promoted->equals(*it_type->second)
                ? it_col->second->getPtr()
                : castColumnWithSettings({it_col->second, it_type->second, ""}, promoted, convert_settings, CastType::nonAccurate);
            dynamic_col = castColumnWithSettings({promoted_col, promoted, ""}, dynamic_type, convert_settings, CastType::nonAccurate);
        }
        else
        {
            dynamic_col = convertTypedColumnToDynamic(
                it_col->second, it_type->second, dst_max_dynamic_types, rows, format_settings);
        }

        if (available_dynamic_slots > 0)
        {
            dst_dynamic_columns[path] = std::move(dynamic_col);
            --available_dynamic_slots;
        }
        else
        {
            removed_typed_paths_to_shared_data.emplace_back(path, std::move(dynamic_col));
        }
    }

    /// ======================== Phase 6: Determine whether shared data can be reused ========================

    bool shared_data_reusable = true;

    if (!removed_typed_paths_to_shared_data.empty())
    {
        shared_data_reusable = false;
    }
    else if (plan.new_typed_paths.size() > src_dynamic_paths_to_typed.size() || plan.hasNewSkipRules())
    {
        /// Some new typed paths were not in dynamic — they might be in shared data.
        /// Or skip rules might affect shared data entries.
        if (plan.hasNewSkipRules())
        {
            shared_data_reusable = !sharedDataIsAffected(src, plan, shouldSkip);
        }
        else
        {
            shared_data_reusable = !sharedDataIsAffectedByNewTypedPaths(src, plan);
        }
    }

    /// ======================== Phase 7: Rebuild shared data (if needed) ========================

    ColumnPtr dst_shared_data;

    if (shared_data_reusable)
    {
        /// Reuse the source shared data by pointer (COW handles copy-on-write).
        dst_shared_data = src.getSharedDataNestedColumn().getPtr();
    }
    else
    {
        /// Rebuild shared data row-by-row.
        MutableColumns paths_and_values;
        paths_and_values.emplace_back(ColumnString::create());
        paths_and_values.emplace_back(ColumnString::create());
        auto dst_shared_data_col = ColumnArray::create(ColumnTuple::create(std::move(paths_and_values)));
        auto & dst_shared_offsets = dst_shared_data_col->getOffsets();
        auto & dst_shared_tuple = assert_cast<ColumnTuple &>(dst_shared_data_col->getData());
        auto & dst_shared_paths_col = assert_cast<ColumnString &>(dst_shared_tuple.getColumn(0));
        auto & dst_shared_values_col = assert_cast<ColumnString &>(dst_shared_tuple.getColumn(1));

        dst_shared_offsets.reserve(rows);

        /// Pre-allocate reusable ColumnDynamic for deserializing shared data entries.
        auto reusable_dynamic_type = make_intrusive<DataTypeDynamic>(dst_max_dynamic_types);
        auto reusable_dynamic_col = reusable_dynamic_type->createColumn();
        auto reusable_dynamic_serialization = reusable_dynamic_type->getDefaultSerialization();

        /// Prepare typed nodes for new typed paths that come from shared data.
        /// Uses the JSON parser + typed node path to match Object deserialization behavior.
        using TypedNodePtr = std::unique_ptr<JSONExtractTreeNode<JSONParserForConversion>>;
        UnorderedMapWithMemoryTracking<String, TypedNodePtr> new_typed_path_nodes;
        JSONParserForConversion shared_data_parser;
        JSONExtractInsertSettings shared_data_insert_settings;
        const FormatSettings round_trip_format_settings = getJSONRoundTripFormatSettingsForValues(format_settings);
        const FormatSettings instants_format_settings = getJSONRoundTripFormatSettingsForInstants(format_settings);

        for (const auto & [path, _] : new_typed_path_mutable_columns)
            new_typed_path_nodes[path] = buildJSONExtractTree<JSONParserForConversion>(plan.new_typed_paths.at(path), "JSON type conversion");

        /// Track which new typed paths got a value in each row.
        UnorderedSetWithMemoryTracking<String> populated_in_row;

        const auto & src_shared_offsets = src.getSharedDataOffsets();
        auto [src_paths_col, src_values_col] = src.getSharedDataPathsAndValues();

        for (size_t row = 0; row < rows; ++row)
        {
            size_t src_start = src_shared_offsets[static_cast<ssize_t>(row) - 1];
            size_t src_end = src_shared_offsets[row];

            populated_in_row.clear();

            /// Merge source shared data entries with removed typed paths going to shared data.
            /// Both are sorted by path name, so we do a merge.
            size_t src_idx = src_start;
            size_t removed_idx = 0;

            auto writeSourceEntry = [&](size_t idx)
            {
                auto path = src_paths_col->getDataAt(idx);

                /// Check skip rules first — skip wins over typed-path promotion.
                if (shouldSkip(path))
                    return;

                /// Check if this path should become a new typed path.
                auto it = new_typed_path_mutable_columns.find(String(path));
                if (it != new_typed_path_mutable_columns.end())
                {
                    if (has_source_nulls && !not_null[row])
                        return;

                    /// Deserialize from shared data into reusable Dynamic, serialize to JSON text,
                    /// then parse with JSON parser + typed node to match Object deserialization behavior.
                    ColumnObject::deserializeValueFromSharedData(src_values_col, idx, *reusable_dynamic_col);
                    const size_t value_row = reusable_dynamic_col->size() - 1;
                    const auto value_type = assert_cast<const ColumnDynamic &>(*reusable_dynamic_col).getTypeAt(value_row);
                    const FormatSettings & json_format_settings = convertsDateTimeValue(value_type, plan.new_typed_paths.at(String(path)))
                        ? instants_format_settings
                        : round_trip_format_settings;
                    WriteBufferFromOwnString write_buf;
                    reusable_dynamic_serialization->serializeTextJSON(*reusable_dynamic_col, value_row, write_buf, json_format_settings);
                    reusable_dynamic_col->popBack(1);

                    JSONParserForConversion::Element element;
                    if (!shared_data_parser.parse(write_buf.str(), element))
                    {
                        if (skip_invalid)
                            return; /// Leave unpopulated — default will be inserted at the end of the row.
                        throw Exception(
                            ErrorCodes::INCORRECT_DATA,
                            "Cannot parse JSON value during type conversion: {}",
                            write_buf.str().substr(0, 100));
                    }

                    String error;
                    if (!new_typed_path_nodes.at(String(path))->insertResultToColumn(*it->second, element, shared_data_insert_settings, json_format_settings, error))
                    {
                        if (skip_invalid)
                            return; /// Leave unpopulated — default will be inserted at the end of the row.
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot insert value into typed column during type conversion: {}", error);
                    }

                    populated_in_row.insert(String(path));
                    return;
                }

                /// Copy entry to destination.
                dst_shared_paths_col.insertData(path.data(), path.size());
                auto value = src_values_col->getDataAt(idx);
                dst_shared_values_col.insertData(value.data(), value.size());
            };

            while (src_idx < src_end && removed_idx < removed_typed_paths_to_shared_data.size())
            {
                auto src_path = src_paths_col->getDataAt(src_idx);
                const auto & removed_path = removed_typed_paths_to_shared_data[removed_idx].first;

                if (src_path < removed_path)
                {
                    writeSourceEntry(src_idx);
                    ++src_idx;
                }
                else
                {
                    /// Serialize the removed typed path entry into shared data.
                    const auto & removed_dynamic_col = assert_cast<const ColumnDynamic &>(*removed_typed_paths_to_shared_data[removed_idx].second);
                    ColumnObject::serializePathAndValueIntoSharedData(&dst_shared_paths_col, &dst_shared_values_col, removed_path, removed_dynamic_col, row);
                    ++removed_idx;
                }
            }

            /// Remaining source entries.
            while (src_idx < src_end)
            {
                writeSourceEntry(src_idx);
                ++src_idx;
            }

            /// Remaining removed typed path entries.
            while (removed_idx < removed_typed_paths_to_shared_data.size())
            {
                const auto & removed_path = removed_typed_paths_to_shared_data[removed_idx].first;
                const auto & removed_dynamic_col = assert_cast<const ColumnDynamic &>(*removed_typed_paths_to_shared_data[removed_idx].second);
                ColumnObject::serializePathAndValueIntoSharedData(&dst_shared_paths_col, &dst_shared_values_col, removed_path, removed_dynamic_col, row);
                ++removed_idx;
            }

            dst_shared_offsets.push_back(dst_shared_paths_col.size());

            /// Insert defaults for new typed paths that didn't get a value in this row.
            for (auto & [path, col] : new_typed_path_mutable_columns)
            {
                if (!populated_in_row.contains(path))
                    plan.new_typed_paths.at(path)->insertDefaultInto(*col);
            }
        }

        dst_shared_data = std::move(dst_shared_data_col);
    }

    /// ======================== Phase 8: Lock dynamic structure and fill defaults ========================

    /// Fill defaults for new typed paths that were not populated at all (absent in both dynamic and shared data).
    for (auto & [path, col] : new_typed_path_mutable_columns)
    {
        if (col->empty())
        {
            /// Path was absent — fill entirely with defaults.
            plan.new_typed_paths.at(path)->insertManyDefaultsInto(*col, rows);
        }
        dst_typed_columns[path] = std::move(col);
    }

    /// Lock max_dynamic_paths if shared data is non-empty.
    size_t effective_max_dynamic_paths = dst_global_max_dynamic_paths;
    if (!assert_cast<const ColumnArray &>(*dst_shared_data).getData().empty())
        effective_max_dynamic_paths = dst_dynamic_columns.size();

    /// Phase 5 computed the bound before promoting paths; paths already materialised cannot be taken
    /// back, so the bound cannot go below their final number.
    dst_max_dynamic_paths_upper_bound = std::max(dst_max_dynamic_paths_upper_bound, dst_dynamic_columns.size());
    effective_max_dynamic_paths = std::min(effective_max_dynamic_paths, dst_max_dynamic_paths_upper_bound);

    return ColumnObject::create(
        dst_typed_columns,
        dst_dynamic_columns,
        dst_shared_data,
        effective_max_dynamic_paths,
        dst_max_dynamic_paths_upper_bound,
        dst_global_max_dynamic_paths,
        dst_max_dynamic_types);
}

/// Destination-aware JSON text serializer for `CAST(... AS JSON(...))` when `DEFAULT PATH TYPE` is
/// involved. Tracks the destination target down through nested `JSON`, `Tuple`, `Map`, `Array`,
/// `Nullable`, `LowCardinality`, `Variant`, and `Dynamic` containers so per-leaf Decimal quoting and
/// ISO vs Simple `DateTime` formatting depend solely on each leaf's own target type without perturbing
/// sibling paths (e.g. a sibling `Decimal` typed path never turns an untyped `Dynamic` sibling into
/// `String`, and a sibling `DateTime` typed path never turns a `String`-targeted sibling into ISO).
struct TargetAwareJSONSerializer
{
    struct Target
    {
        /// When non-null, object-like keys are flattened into `object` under `prefix`.
        const DataTypeObject * object = nullptr;
        String prefix;
        /// When `object == nullptr`, direct target type (or nullptr for untyped `Dynamic`).
        DataTypePtr type;
        /// True when a container or flattened subpath is captured verbatim as raw JSON text (e.g. `a String`).
        bool raw_capture = false;

        [[nodiscard]] DataTypePtr effectiveType() const { return object ? object->getDefaultPathType() : type; }
    };

    /// 2x2 prebuilt settings matrix: `[quote_decimals][iso_datetime]`.
    FormatSettings settings[2][2];
    bool try_infer_datetimes = false;
    bool any_iso_emitted = false;
    /// Keeps every cached `DataTypePtr` alive alongside its default serialization for O(1) lookup.
    UnorderedMapWithMemoryTracking<const IDataType *, std::pair<DataTypePtr, SerializationPtr>> serializations_cache;

    TargetAwareJSONSerializer(const FormatSettings & base_settings, bool try_infer_datetimes_)
        : try_infer_datetimes(try_infer_datetimes_)
    {
        for (size_t q = 0; q < 2; ++q)
        {
            for (size_t iso = 0; iso < 2; ++iso)
            {
                settings[q][iso] = base_settings;
                settings[q][iso].json.quote_decimals = (q == 1);
                settings[q][iso].date_time_output_format = (iso == 1)
                    ? FormatSettings::DateTimeOutputFormat::ISO
                    : FormatSettings::DateTimeOutputFormat::Simple;
            }
        }
    }

    static bool mayContainDecimalOrDateTime(const DataTypePtr & type)
    {
        return anyInTypeTree(*type, [](const IDataType & t)
        {
            if (isDecimal(t) || isDateTimeOrDateTime64(t) || isDynamic(t))
                return true;
            const auto * obj = typeid_cast<const DataTypeObject *>(&t);
            return obj && !obj->hasDefaultPathType();
        });
    }

    static bool isDynamicOrPlainObject(const IDataType & t)
    {
        if (isDynamic(t))
            return true;
        const auto * obj = typeid_cast<const DataTypeObject *>(&t);
        return obj && !obj->hasDefaultPathType();
    }

    const SerializationPtr & getSerialization(const DataTypePtr & type)
    {
        auto it = serializations_cache.find(type.get());
        if (it == serializations_cache.end())
            it = serializations_cache.emplace(type.get(), std::make_pair(type, type->getDefaultSerialization())).first;
        return it->second.second;
    }

    static Target bindToType(const DataTypePtr & dst_type)
    {
        if (!dst_type)
            return {};
        const DataTypePtr unwrapped = removeNullable(removeLowCardinality(dst_type));
        if (const auto * dst_obj = typeid_cast<const DataTypeObject *>(unwrapped.get()))
            return {dst_obj, {}, nullptr};
        if (isDynamic(unwrapped))
            return {};
        return {nullptr, {}, dst_type};
    }

    static Target descendKey(const Target & target, std::string_view key)
    {
        checkStackSize();
        if (target.raw_capture)
            return target;
        if (target.object)
        {
            String full_path = target.prefix.empty() ? String(key) : target.prefix + "." + String(key);
            const auto & typed = target.object->getTypedPaths();
            if (auto it = typed.find(full_path); it != typed.end())
                return bindToType(it->second);

            /// If `key` itself contains dots (e.g. flattened source path `"a.b"` cast into a nested
            /// typed path `a JSON(...)` / `a Tuple(...)` / `a Map(...)`), descend into that typed parent.
            for (size_t pos = full_path.find('.'); pos != String::npos; pos = full_path.find('.', pos + 1))
            {
                if (auto it = typed.find(full_path.substr(0, pos)); it != typed.end())
                    return descendKey(bindToType(it->second), std::string_view(full_path).substr(pos + 1));
            }

            return {target.object, std::move(full_path), nullptr};
        }

        if (!target.type)
            return {};

        const DataTypePtr unwrapped = removeNullable(removeLowCardinality(target.type));
        if (const auto * dst_obj = typeid_cast<const DataTypeObject *>(unwrapped.get()))
            return descendKey({dst_obj, {}, nullptr}, key);
        if (const auto * dst_tuple = typeid_cast<const DataTypeTuple *>(unwrapped.get()))
        {
            if (auto pos = dst_tuple->tryGetPositionByName(key))
                return bindToType(dst_tuple->getElement(*pos));
            return {};
        }
        if (const auto * dst_map = typeid_cast<const DataTypeMap *>(unwrapped.get()))
            return bindToType(dst_map->getValueType());
        if (isDynamic(unwrapped))
            return {};
        if (const auto * dst_variant = typeid_cast<const DataTypeVariant *>(unwrapped.get()))
        {
            DataTypePtr unique_object_alt;
            for (const auto & alt : dst_variant->getVariants())
            {
                const auto alt_u = removeNullable(removeLowCardinality(alt));
                if (typeid_cast<const DataTypeObject *>(alt_u.get())
                    || (typeid_cast<const DataTypeTuple *>(alt_u.get()) && assert_cast<const DataTypeTuple &>(*alt_u).hasExplicitNames())
                    || typeid_cast<const DataTypeMap *>(alt_u.get()))
                {
                    if (unique_object_alt)
                        return {};
                    unique_object_alt = alt;
                }
            }
            if (unique_object_alt)
                return descendKey(bindToType(unique_object_alt), key);
            return {};
        }
        /// Non-container scalar destination (e.g. `a String` capturing `{"b":...}` verbatim): keep default formatting.
        return {nullptr, {}, nullptr, /*raw_capture=*/true};
    }

    static std::optional<Target> descendSequenceElement(const Target & target, size_t index)
    {
        if (target.raw_capture)
            return std::nullopt;
        const DataTypePtr eff = target.effectiveType();
        if (!eff)
            return Target{};

        const DataTypePtr unwrapped = removeNullable(removeLowCardinality(eff));
        if (const auto * dst_arr = typeid_cast<const DataTypeArray *>(unwrapped.get()))
            return bindToType(dst_arr->getNestedType());
        if (const auto * dst_tuple = typeid_cast<const DataTypeTuple *>(unwrapped.get()))
        {
            if (index < dst_tuple->getElements().size())
                return bindToType(dst_tuple->getElement(index));
            return Target{};
        }
        if (isDynamic(unwrapped))
            return Target{};
        if (const auto * dst_variant = typeid_cast<const DataTypeVariant *>(unwrapped.get()))
        {
            DataTypePtr unique_seq_alt;
            for (const auto & alt : dst_variant->getVariants())
            {
                const auto alt_u = removeNullable(removeLowCardinality(alt));
                if (isArray(alt_u) || isTuple(alt_u))
                {
                    if (unique_seq_alt)
                        return Target{};
                    unique_seq_alt = alt;
                }
            }
            if (unique_seq_alt)
                return descendSequenceElement(bindToType(unique_seq_alt), index);
            return Target{};
        }
        /// Scalar destination (e.g. `String` capturing the raw JSON array text verbatim): do not recurse.
        return std::nullopt;
    }

    static bool isObjectTargetScalarCapture(const Target & target)
    {
        if (target.raw_capture)
            return true;
        if (target.object || !target.type)
            return false;
        const DataTypePtr unwrapped = removeNullable(removeLowCardinality(target.type));
        return !typeid_cast<const DataTypeObject *>(unwrapped.get())
            && !typeid_cast<const DataTypeTuple *>(unwrapped.get())
            && !typeid_cast<const DataTypeMap *>(unwrapped.get())
            && !isDynamic(unwrapped)
            && !isVariant(unwrapped);
    }

    const FormatSettings & selectLeafSettings(const IDataType & src_leaf_type, const Target & target)
    {
        if (target.raw_capture)
            return settings[0][0];

        bool quote_dec = false;
        bool use_iso = false;

        if (isDecimal(src_leaf_type))
        {
            if (const DataTypePtr eff = target.effectiveType())
            {
                const DataTypePtr unwrapped = removeNullable(removeLowCardinality(eff));
                if (isDecimal(unwrapped) || isStringOrFixedString(unwrapped))
                {
                    quote_dec = true;
                }
                else if (const auto * var = typeid_cast<const DataTypeVariant *>(unwrapped.get()))
                {
                    quote_dec = anyInTypeTree(*var, [](const IDataType & t) { return isDecimal(t); })
                        || std::all_of(var->getVariants().begin(), var->getVariants().end(), [](const DataTypePtr & alt)
                        {
                            const auto u = removeNullable(removeLowCardinality(alt));
                            return isStringOrFixedString(u);
                        });
                }
            }
        }
        else if (isDateTimeOrDateTime64(src_leaf_type))
        {
            const DataTypePtr eff = target.effectiveType();
            if (!eff)
                use_iso = try_infer_datetimes;
            else if (anyInTypeTree(*eff, [](const IDataType & t) { return isDateTimeOrDateTime64(t); }))
                use_iso = true;
            else if (try_infer_datetimes && anyInTypeTree(*eff, isDynamicOrPlainObject))
                use_iso = true;
        }

        any_iso_emitted |= use_iso;
        return settings[quote_dec ? 1 : 0][use_iso ? 1 : 0];
    }

    void serializeBinaryEncodedDynamic(std::string_view encoded, const Target & target, WriteBuffer & ostr)
    {
        checkStackSize();
        ReadBufferFromMemory buf(encoded);
        auto val_type = decodeDataType(buf);
        if (isNothing(val_type))
        {
            SerializationNullable::serializeNullJSON(ostr);
            return;
        }
        if (!mayContainDecimalOrDateTime(val_type))
        {
            SerializationDynamic::serializeBinaryEncodedValueTextJSON(encoded, ostr, settings[0][0], false, 0);
            return;
        }
        auto tmp_col = val_type->createColumn();
        val_type->getDefaultSerialization()->deserializeBinary(*tmp_col, buf, getDefaultFormatSettings());
        serializeValue(*tmp_col, 0, val_type, target, ostr);
    }

    void serializeValue(const IColumn & column, size_t row_num, const DataTypePtr & src_type, const Target & target, WriteBuffer & ostr)
    {
        checkStackSize();

        if (const auto * col_const = typeid_cast<const ColumnConst *>(&column))
        {
            serializeValue(col_const->getDataColumn(), 0, src_type, target, ostr);
            return;
        }

        if (const auto * col_lc = typeid_cast<const ColumnLowCardinality *>(&column))
        {
            serializeValue(
                *col_lc->getDictionary().getNestedColumn(),
                col_lc->getIndexAt(row_num),
                removeLowCardinality(src_type),
                target,
                ostr);
            return;
        }

        if (const auto * col_null = typeid_cast<const ColumnNullable *>(&column))
        {
            if (col_null->isNullAt(row_num))
            {
                SerializationNullable::serializeNullJSON(ostr);
                return;
            }
            serializeValue(col_null->getNestedColumn(), row_num, removeNullable(src_type), target, ostr);
            return;
        }

        if (const auto * col_dyn = typeid_cast<const ColumnDynamic *>(&column))
        {
            const auto & var_col = col_dyn->getVariantColumn();
            const auto discr = var_col.globalDiscriminatorAt(row_num);
            if (discr == ColumnVariant::NULL_DISCRIMINATOR)
            {
                SerializationNullable::serializeNullJSON(ostr);
                return;
            }
            const size_t offset = var_col.offsetAt(row_num);
            if (discr == col_dyn->getSharedVariantDiscriminator())
            {
                serializeBinaryEncodedDynamic(col_dyn->getSharedVariant().getDataAt(offset), target, ostr);
                return;
            }
            const auto & variants = assert_cast<const DataTypeVariant &>(*col_dyn->getVariantInfo().variant_type).getVariants();
            serializeValue(var_col.getVariantByGlobalDiscriminator(discr), offset, variants[discr], target, ostr);
            return;
        }

        if (const auto * col_var = typeid_cast<const ColumnVariant *>(&column))
        {
            const auto discr = col_var->globalDiscriminatorAt(row_num);
            if (discr == ColumnVariant::NULL_DISCRIMINATOR)
            {
                SerializationNullable::serializeNullJSON(ostr);
                return;
            }
            const auto & variants = assert_cast<const DataTypeVariant &>(*src_type).getVariants();
            serializeValue(col_var->getVariantByGlobalDiscriminator(discr), col_var->offsetAt(row_num), variants[discr], target, ostr);
            return;
        }

        if (!mayContainDecimalOrDateTime(src_type))
        {
            getSerialization(src_type)->serializeTextJSON(column, row_num, ostr, settings[0][0]);
            return;
        }

        if (typeid_cast<const DataTypeObject *>(src_type.get()))
        {
            const auto & ser = getSerialization(src_type);
            if (isObjectTargetScalarCapture(target))
            {
                ser->serializeTextJSON(column, row_num, ostr, settings[0][0]);
                return;
            }
            const auto * obj_ser = dynamic_cast<const SerializationObject *>(ser.get());
            if (!obj_ser)
            {
                ser->serializeTextJSON(column, row_num, ostr, settings[0][0]);
                return;
            }
            obj_ser->serializeTextJSONWithValueCallback(
                column, row_num, ostr, settings[0][0],
                [&](std::string_view path, const DataTypePtr & val_type, const IColumn * val_col, size_t val_row, std::string_view shared_bin, WriteBuffer & out)
                {
                    Target sub_target = descendKey(target, path);
                    if (val_col)
                        serializeValue(*val_col, val_row, val_type, sub_target, out);
                    else
                        serializeBinaryEncodedDynamic(shared_bin, sub_target, out);
                });
            return;
        }

        if (const auto * arr_type = typeid_cast<const DataTypeArray *>(src_type.get()))
        {
            const auto & col_arr = assert_cast<const ColumnArray &>(column);
            const auto offsets = col_arr.getOffsets();
            const size_t start = offsets[static_cast<ssize_t>(row_num) - 1];
            const size_t end = offsets[row_num];
            const auto elem_target = descendSequenceElement(target, 0);
            if (!elem_target)
            {
                getSerialization(src_type)->serializeTextJSON(column, row_num, ostr, settings[0][0]);
                return;
            }
            const auto & nested_col = col_arr.getData();
            const auto & elem_src_type = arr_type->getNestedType();
            const DataTypePtr eff = target.effectiveType();
            const DataTypePtr eff_unwrapped = eff ? removeNullable(removeLowCardinality(eff)) : nullptr;
            const bool varies_by_index = eff_unwrapped && (isTuple(eff_unwrapped) || isVariant(eff_unwrapped));
            writeChar('[', ostr);
            for (size_t i = start; i < end; ++i)
            {
                if (i != start)
                    writeChar(',', ostr);
                const Target t = varies_by_index ? *descendSequenceElement(target, i - start) : *elem_target;
                serializeValue(nested_col, i, elem_src_type, t, ostr);
            }
            writeChar(']', ostr);
            return;
        }

        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(src_type.get()))
        {
            const auto & col_tuple = assert_cast<const ColumnTuple &>(column);
            const auto & elem_types = tuple_type->getElements();
            const auto & elem_names = tuple_type->getElementNames();
            if (settings[0][0].json.write_named_tuples_as_objects && tuple_type->hasExplicitNames())
            {
                if (isObjectTargetScalarCapture(target))
                {
                    getSerialization(src_type)->serializeTextJSON(column, row_num, ostr, settings[0][0]);
                    return;
                }
                writeChar('{', ostr);
                bool first = true;
                for (size_t i = 0; i < elem_types.size(); ++i)
                {
                    const auto & elem_col = col_tuple.getColumn(i);
                    if (settings[0][0].json.skip_null_value_in_named_tuples && elem_col.isNullAt(row_num))
                        continue;
                    if (!first)
                        writeChar(',', ostr);
                    writeJSONString(elem_names[i], ostr, settings[0][0]);
                    writeChar(':', ostr);
                    serializeValue(elem_col, row_num, elem_types[i], descendKey(target, elem_names[i]), ostr);
                    first = false;
                }
                writeChar('}', ostr);
            }
            else
            {
                if (!descendSequenceElement(target, 0))
                {
                    getSerialization(src_type)->serializeTextJSON(column, row_num, ostr, settings[0][0]);
                    return;
                }
                writeChar('[', ostr);
                for (size_t i = 0; i < elem_types.size(); ++i)
                {
                    if (i != 0)
                        writeChar(',', ostr);
                    serializeValue(col_tuple.getColumn(i), row_num, elem_types[i], *descendSequenceElement(target, i), ostr);
                }
                writeChar(']', ostr);
            }
            return;
        }

        if (const auto * map_type = typeid_cast<const DataTypeMap *>(src_type.get()))
        {
            if (settings[0][0].json.write_map_as_array_of_tuples || isObjectTargetScalarCapture(target))
            {
                getSerialization(src_type)->serializeTextJSON(column, row_num, ostr, settings[0][0]);
                return;
            }
            const auto & col_map = assert_cast<const ColumnMap &>(column);
            const auto & nested_array = col_map.getNestedColumn();
            const auto & nested_tuple = col_map.getNestedData();
            const auto & keys_col = nested_tuple.getColumn(0);
            const auto & values_col = nested_tuple.getColumn(1);
            const auto offsets = nested_array.getOffsets();
            const size_t start = offsets[static_cast<ssize_t>(row_num) - 1];
            const size_t end = offsets[row_num];
            const auto & key_ser = getSerialization(map_type->getKeyType());
            const auto & value_type = map_type->getValueType();

            writeChar('{', ostr);
            for (size_t i = start; i < end; ++i)
            {
                if (i != start)
                    writeChar(',', ostr);
                WriteBufferFromOwnString key_buf;
                key_ser->serializeText(keys_col, i, key_buf, settings[0][0]);
                writeJSONString(key_buf.str(), ostr, settings[0][0]);
                writeChar(':', ostr);
                serializeValue(values_col, i, value_type, descendKey(target, key_buf.str()), ostr);
            }
            writeChar('}', ostr);
            return;
        }

        getSerialization(src_type)->serializeTextJSON(column, row_num, ostr, selectLeafSettings(*src_type, target));
    }
};

/// Format+parse fallback for Object->Object conversion (existing approach).
ColumnPtr convertObjectViaFormatParse(
    ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    const ColumnNullable * nullable_source,
    size_t input_rows_count,
    const FunctionConvertSettings & cast_settings,
    bool requested_result_is_nullable,
    CastType cast_type)
{
    auto json_string = ColumnString::create();
    ColumnStringHelpers::WriteHelper<ColumnString> write_helper(assert_cast<ColumnString &>(*json_string), input_rows_count);
    auto & write_buffer = write_helper.getWriteBuffer();
    FormatSettings format_settings = getJSONRoundTripFormatSettings(cast_settings.format_settings);
    /// The text holds stored values, not user input, so a date/time is read back in its type's zone, and the text
    /// is parsed with the settings it was written with, not with those an input format reader parses strings with.
    FunctionConvertSettings parse_settings = cast_settings;
    parse_settings.format_settings.session_time_zone = nullptr;
    parse_settings.reader_format_settings.reset();

    const auto & dst_object = assert_cast<const DataTypeObject &>(*result_type);
    auto has_default_path_type = [](const IDataType & t)
    {
        const auto * obj = typeid_cast<const DataTypeObject *>(&t);
        return obj && obj->hasDefaultPathType();
    };
    const bool involves_default_path_type = anyInTypeTree(*arguments[0].type, has_default_path_type)
        || anyInTypeTree(*result_type, has_default_path_type);

    if (involves_default_path_type && TargetAwareJSONSerializer::mayContainDecimalOrDateTime(arguments[0].type))
    {
        TargetAwareJSONSerializer target_serializer(format_settings, parse_settings.format_settings.try_infer_datetimes);
        const TargetAwareJSONSerializer::Target root_target{&dst_object, {}, nullptr};
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            target_serializer.serializeValue(*arguments[0].column, i, arguments[0].type, root_target, write_buffer);
            write_helper.finishRow();
        }
        if (target_serializer.any_iso_emitted)
            parse_settings.format_settings.date_time_input_format = FormatSettings::DateTimeInputFormat::BestEffort;
    }
    else
    {
        if (involves_default_path_type)
            format_settings.date_time_output_format = FormatSettings::DateTimeOutputFormat::Simple;
        auto serialization = arguments[0].type->getDefaultSerialization();
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            serialization->serializeTextJSON(*arguments[0].column, i, write_buffer, format_settings);
            write_helper.finishRow();
        }
    }
    write_helper.finalize();

    ColumnsWithTypeAndName args_with_json_string = {ColumnWithTypeAndName(json_string->getPtr(), make_intrusive<DataTypeString>(), "")};
    if (requested_result_is_nullable && cast_type == CastType::accurateOrNull)
        return ConvertImplGenericFromString<false>::execute(
            args_with_json_string, makeNullable(getSimpleAggregateFunctionStorageType(result_type)), nullable_source, input_rows_count, parse_settings);

    return ConvertImplGenericFromString<true>::execute(args_with_json_string, result_type, nullable_source, input_rows_count, parse_settings);
}

} /// anonymous namespace

FunctionCast::WrapperType FunctionCast::createObjectWrapper(const DataTypePtr & from_type, const DataTypeObject * to_object, bool requested_result_is_nullable) const
{
    /// Types that differ only in SHARED marks of typed paths have identical columns, no conversion is needed.
    /// equalsIgnoringSharedTypedPaths compares typed paths with equals, so also require identical path types.
    if (const auto * from_object = checkAndGetDataType<DataTypeObject>(from_type.get());
        from_object && from_object->equalsIgnoringSharedTypedPaths(*to_object))
    {
        const auto & to_typed = to_object->getTypedPaths();
        const auto & from_typed = from_object->getTypedPaths();
        if (std::all_of(from_typed.begin(), from_typed.end(),
                [&](const auto & entry) { return entry.second->getName() == to_typed.at(entry.first)->getName(); }))
            return createIdentityWrapper(from_type);
    }

    if (checkAndGetDataType<DataTypeString>(from_type.get()))
    {
        return [this, requested_result_is_nullable](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t input_rows_count)
        {
            if (requested_result_is_nullable && cast_type == CastType::accurateOrNull)
                return ConvertImplGenericFromString<false>::execute(
                    arguments, makeNullable(getSimpleAggregateFunctionStorageType(result_type)), nullable_source, input_rows_count, settings);

            return ConvertImplGenericFromString<true>::execute(arguments, result_type, nullable_source, input_rows_count, settings);
        };
    }

    /// Optimized Object(JSON) -> Object(JSON) conversion: avoid full serialize+parse when
    /// only a subset of paths are affected by parameter changes (typed paths, skip rules).
    if (const auto * from_object = checkAndGetDataType<DataTypeObject>(from_type.get());
        from_object && from_object->getSchemaFormat() == DataTypeObject::SchemaFormat::JSON
        && to_object->getSchemaFormat() == DataTypeObject::SchemaFormat::JSON
        && !from_object->hasDefaultPathType() && !to_object->hasDefaultPathType())
    {
        auto plan = buildObjectConversionPlan(*from_object, *to_object);

        /// Identity: only metadata changes (e.g. removing skip rules) — return source column directly.
        if (plan.isIdentity())
        {
            return [](ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t)
            {
                return arguments[0].column;
            };
        }

        /// Optimized path: reuse sub-columns by pointer, CAST only changed paths.
        /// Skip for accurateCastOrNull — the format+parse fallback already handles
        /// OrNull semantics (catches exceptions and returns NULL on failure).
        if (plan.canOptimize() && settings.json_use_optimized_type_conversion
            && cast_type != CastType::accurateOrNull)
        {
            auto captured_format_settings = settings.format_settings;
            /// The nested CASTs must reproduce what the JSON parser would do, so they parse date/time with
            /// date_time_input_format rather than cast_string_to_date_time_mode, and follow the parser's
            /// overflow policy: it throws only when date_time_overflow_behavior is 'throw' and otherwise
            /// saturates (see JSONExtractTree). NULLs in a Dynamic become defaults instead of throwing.
            /// The constructor drops the CAST-only flags that the parser does not honour.
            auto overflow_behavior = captured_format_settings.throwOnDateTimeOverflow()
                ? FormatSettings::DateTimeOverflowBehavior::Throw
                : FormatSettings::DateTimeOverflowBehavior::Saturate;
            auto captured_convert_settings = std::make_shared<const FunctionConvertSettings>(
                settings,
                overflow_behavior,
                captured_format_settings.date_time_input_format,
                /*cast_keep_nullable_=*/false);
            return [this, requested_result_is_nullable, captured_plan = std::move(plan), captured_format_settings, captured_convert_settings]
                (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t input_rows_count) -> ColumnPtr
            {
                const auto & dst_type_obj = assert_cast<const DataTypeObject &>(*result_type);
                if (auto result = convertObjectColumns(
                        arguments[0].column, dst_type_obj, captured_plan, input_rows_count, captured_format_settings, captured_convert_settings,
                        nullable_source ? nullable_source->tryGetNullMapData() : std::nullopt))
                    return result;

                /// The block needs semantics the optimized path cannot reproduce.
                return convertObjectViaFormatParse(
                    arguments, result_type, nullable_source, input_rows_count,
                    settings, requested_result_is_nullable, cast_type);
            };
        }

        /// Fall through to format+parse below.
    }

    /// Cast Tuple/Object/Map/JSON to JSON type through serializing into JSON string and parsing back into JSON column.
    if (checkAndGetDataType<DataTypeTuple>(from_type.get())
        || checkAndGetDataType<DataTypeMap>(from_type.get()) || checkAndGetDataType<DataTypeObject>(from_type.get()))
    {
        return [this, requested_result_is_nullable](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t input_rows_count)
        {
            return convertObjectViaFormatParse(
                arguments, result_type, nullable_source, input_rows_count,
                settings, requested_result_is_nullable, cast_type);
        };
    }

    throw Exception(
        ErrorCodes::TYPE_MISMATCH,
        "Cast to {} can be performed only from String/Map/Object/Tuple/JSON. Got: {}",
        to_object->getSchemaFormatString(),
        from_type->getName());
}

FunctionCast::WrapperType FunctionCast::createVariantToVariantWrapper(const DataTypeVariant & from_variant, const DataTypeVariant & to_variant) const
{
    /// We support only extension of variant type, so, only new types can be added.
    /// For example: Variant(T1, T2) -> Variant(T1, T2, T3) is supported, but Variant(T1, T2) -> Variant(T1, T3) is not supported.
    /// We want to extend Variant type for free without rewriting the data, but we sort data types inside Variant during type creation
    /// (we do it because we want Variant(T1, T2) to be the same as Variant(T2, T1)), but after extension the order of variant types
    /// (and so their discriminators) can be different. For example: Variant(T1, T3) -> Variant(T1, T2, T3).
    /// To avoid full rewrite of discriminators column, ColumnVariant supports it's local order of variant columns (and so local
    /// discriminators) and stores mapping global order -> local order.
    /// So, to extend Variant with new types for free, we should keep old local order for old variants, append new variants and change
    /// mapping global order -> local order according to the new global order.

    /// Create map (new variant type) -> (it's global discriminator in new order).
    const auto & new_variants = to_variant.getVariants();
    UnorderedMapWithMemoryTracking<String, ColumnVariant::Discriminator> new_variant_types_to_new_global_discriminator;
    new_variant_types_to_new_global_discriminator.reserve(new_variants.size());
    for (ColumnVariant::Discriminator i = 0; i != new_variants.size(); ++i)
        new_variant_types_to_new_global_discriminator[new_variants[i]->getName()] = i;

    /// Create set of old variant types.
    const auto & old_variants = from_variant.getVariants();
    UnorderedMapWithMemoryTracking<String, ColumnVariant::Discriminator> old_variant_types_to_old_global_discriminator;
    old_variant_types_to_old_global_discriminator.reserve(old_variants.size());
    for (ColumnVariant::Discriminator i = 0; i != old_variants.size(); ++i)
        old_variant_types_to_old_global_discriminator[old_variants[i]->getName()] = i;

    /// Check that the set of old variants types is a subset of new variant types and collect new global discriminator for each old global discriminator.
    UnorderedMapWithMemoryTracking<ColumnVariant::Discriminator, ColumnVariant::Discriminator> old_global_discriminator_to_new;
    old_global_discriminator_to_new.reserve(old_variants.size());
    for (const auto & [old_variant_type, old_discriminator] : old_variant_types_to_old_global_discriminator)
    {
        auto it = new_variant_types_to_new_global_discriminator.find(old_variant_type);
        if (it == new_variant_types_to_new_global_discriminator.end())
            throw Exception(
                ErrorCodes::CANNOT_CONVERT_TYPE,
                "Cannot convert type {} to {}. Conversion between Variant types is allowed only when new Variant type is an extension "
                "of an initial one", from_variant.getName(), to_variant.getName());
        old_global_discriminator_to_new[old_discriminator] = it->second;
    }

    /// Collect variant types and their global discriminators that should be added to the old Variant to get the new Variant.
    VectorWithMemoryTracking<std::pair<DataTypePtr, ColumnVariant::Discriminator>> variant_types_and_discriminators_to_add;
    variant_types_and_discriminators_to_add.reserve(new_variants.size() - old_variants.size());
    for (size_t i = 0; i != new_variants.size(); ++i)
    {
        if (!old_variant_types_to_old_global_discriminator.contains(new_variants[i]->getName()))
            variant_types_and_discriminators_to_add.emplace_back(new_variants[i], i);
    }

    return [old_global_discriminator_to_new, variant_types_and_discriminators_to_add]
           (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t) -> ColumnPtr
    {
        const auto & column_variant = assert_cast<const ColumnVariant &>(*arguments.front().column.get());
        size_t num_old_variants = column_variant.getNumVariants();
        Columns new_variant_columns;
        new_variant_columns.reserve(num_old_variants + variant_types_and_discriminators_to_add.size());
        VectorWithMemoryTracking<ColumnVariant::Discriminator> new_local_to_global_discriminators;
        new_local_to_global_discriminators.reserve(num_old_variants + variant_types_and_discriminators_to_add.size());
        for (ColumnVariant::Discriminator i = 0; i != num_old_variants; ++i)
        {
            new_variant_columns.push_back(column_variant.getVariantPtrByLocalDiscriminator(i));
            new_local_to_global_discriminators.push_back(old_global_discriminator_to_new.at(column_variant.globalDiscriminatorByLocal(i)));
        }

        for (const auto & [new_variant_type, new_global_discriminator] : variant_types_and_discriminators_to_add)
        {
            new_variant_columns.push_back(new_variant_type->createColumn());
            new_local_to_global_discriminators.push_back(new_global_discriminator);
        }

        return ColumnVariant::create(column_variant.getLocalDiscriminatorsPtr(), column_variant.getOffsetsPtr(), new_variant_columns, new_local_to_global_discriminators);
    };
}

FunctionCast::WrapperType FunctionCast::createWrapperIfCanConvert(const DataTypePtr & from, const DataTypePtr & to, bool report_failures_as_null) const
{
    try
    {
        Exception::SuppressErrorCodesScope suppress_error_codes;
        /// We can avoid try/catch here if we will implement check that 2 types can be cast, but it
        /// requires quite a lot of work. By now let's simply use try/catch.
        /// First, check that we can create a wrapper.
        WrapperType wrapper = prepareUnpackDictionaries(from, to, report_failures_as_null);
        /// Second, check if we can perform a conversion on column with default value.
        /// (we cannot just check empty column as we do some checks only during iteration over rows).
        auto test_col = from->createColumn();
        /// An Enum is converted to a string by the name of each value, and 0 is not a value of an Enum
        /// without a 0 element, so such a conversion is checked on every value of the Enum.
        auto insert_enum_values = [&]<typename T>(const DataTypeEnum<T> * enum_type)
        {
            if (enum_type && !enum_type->hasValue(0))
                for (const auto & [_, value] : enum_type->getValues())
                    assert_cast<ColumnVector<T> &>(*test_col).getData().push_back(value);
        };
        if (isStringOrFixedString(removeLowCardinalityAndNullable(to)))
        {
            insert_enum_values(typeid_cast<const DataTypeEnum8 *>(from.get()));
            insert_enum_values(typeid_cast<const DataTypeEnum16 *>(from.get()));
        }
        if (test_col->empty())
            test_col->insertDefault();
        ColumnsWithTypeAndName column_from = {{test_col->getPtr(), from, "" }};
        wrapper(column_from, to, nullptr, test_col->size());
        return wrapper;
    }
    catch (const Exception &)
    {
        return {};
    }
}

FunctionCast::WrapperType FunctionCast::createVariantToColumnWrapper(
    const DataTypeVariant & from_variant, const DataTypePtr & to_type, bool report_failures_as_null) const
{
    const auto & variant_types = from_variant.getVariants();
    ElementWrappers variant_wrappers;
    variant_wrappers.reserve(variant_types.size());

    /// An unasked conversion converts every member strictly, as accurateCast does.
    const bool reports_failures = cast_type == CastType::accurateOrNull
        && (report_failures_as_null || canContainNull(*to_type));

    /// Create conversion wrapper for each variant.
    for (const auto & variant_type : variant_types)
    {
        WrapperType wrapper;
        if (reports_failures)
        {
            /// Create wrapper only if we support conversion from variant to the resulting type.
            wrapper = createWrapperIfCanConvert(variant_type, to_type, report_failures_as_null);
        }
        variant_wrappers.push_back(wrapper);
    }

    bool keep_nullable = settings.cast_keep_nullable;
    return [this, variant_wrappers, variant_types, to_type, keep_nullable, reports_failures]
           (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * col_nullable, size_t input_rows_count) -> ColumnPtr
    {
        const auto & column_variant = assert_cast<const ColumnVariant &>(*arguments.front().column.get());
        bool throw_on_null = !col_nullable
            && ConvertImplFromDynamicToColumn::shouldThrowOnNull(keep_nullable, result_type);

        /// First, cast each variant to the result type.
        VectorWithMemoryTracking<ColumnPtr> cast_variant_columns;
        cast_variant_columns.reserve(variant_types.size());
        for (size_t i = 0; i != variant_types.size(); ++i)
        {
            auto variant_col = column_variant.getVariantPtrByGlobalDiscriminator(i);
            ColumnsWithTypeAndName variant = {{variant_col, variant_types[i], "" }};
            const auto & variant_wrapper = variant_wrappers[i];
            ColumnPtr cast_variant;
            /// Check if we have wrapper for this variant.
            if (variant_wrapper)
            {
                cast_variant = variant_wrapper(variant, result_type, nullptr, variant_col->size());
            }
            else if (!reports_failures && !variant_col->empty())
            {
                /// The conversion is prepared only for a variant with values, so a variant that cannot be
                /// converted fails the conversion only if the column contains values of it.
                cast_variant = prepareUnpackDictionaries(variant_types[i], to_type)(variant, result_type, nullptr, variant_col->size());
            }
            cast_variant_columns.push_back(std::move(cast_variant));
        }

        /// Second, construct resulting column from cast variant columns according to discriminators.
        /// Different variants may have converted to the same target type but with different nullability
        /// under accurateCastOrNull; unify them so the result column type matches every column we insert from.
        unifyConvertedColumnsNullability({&cast_variant_columns});

        /// All rows are values of one variant, in order.
        if (auto only_discr = column_variant.getGlobalDiscriminatorOfOneNoneEmptyVariantNoNulls();
            only_discr && cast_variant_columns[*only_discr] && cast_variant_columns[*only_discr]->size() == input_rows_count)
            return cast_variant_columns[*only_discr];

        const auto & local_discriminators = column_variant.getLocalDiscriminators();
        auto res = cloneEmptyFromFirstConvertedColumn(cast_variant_columns);
        if (!res)
            res = result_type->createColumn();
        res->reserve(input_rows_count);
        auto insert_default = makeDefaultInserter(*res, *result_type);
        for (size_t i = 0; i != input_rows_count; ++i)
        {
            auto global_discr = column_variant.globalDiscriminatorByLocal(local_discriminators[i]);
            if (global_discr == ColumnVariant::NULL_DISCRIMINATOR || !cast_variant_columns[global_discr])
            {
                if (throw_on_null)
                    throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
                        "Cannot convert NULL value to non-Nullable type");
                insert_default();
            }
            else
                res->insertFrom(*cast_variant_columns[global_discr], column_variant.offsetAt(i));
        }

        return res;
    };
}

ColumnPtr FunctionCast::createVariantFromDescriptorsAndOneNonEmptyVariant(const DataTypes & variant_types, const ColumnPtr & discriminators, const ColumnPtr & variant, ColumnVariant::Discriminator variant_discr)
{
    Columns variants;
    variants.reserve(variant_types.size());
    for (size_t i = 0; i != variant_types.size(); ++i)
    {
        if (i == variant_discr)
            variants.emplace_back(variant);
        else
            variants.push_back(variant_types[i]->createColumn());
    }

    return ColumnVariant::create(discriminators, variants);
}

FunctionCast::WrapperType FunctionCast::createStringToVariantWrapper() const
{
    return [&](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
    {
        auto column = arguments[0].column->convertToFullColumnIfLowCardinality();
        auto args = arguments;
        args[0].column = column;

        const ColumnNullable * column_nullable = nullptr;
        if (isColumnNullable(*args[0].column))
        {
            column_nullable = assert_cast<const ColumnNullable *>(args[0].column.get());
            args[0].column = column_nullable->getNestedColumnPtr();
        }

        args[0].type = removeNullable(removeLowCardinality(args[0].type));

        if (cast_type == CastType::accurateOrNull)
            return ConvertImplGenericFromString<false>::execute(args, result_type, column_nullable, input_rows_count, settings);
        return ConvertImplGenericFromString<true>::execute(args, result_type, column_nullable, input_rows_count, settings);
    };
}

FunctionCast::WrapperType FunctionCast::createColumnToVariantWrapper(const DataTypePtr & from_type, const DataTypeVariant & to_variant) const
{
    /// We allow converting NULL to Variant(...) as Variant can store NULLs.
    if (from_type->onlyNull())
    {
        return [](ColumnsWithTypeAndName &, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
        {
            auto result_column = result_type->createColumn();
            result_column->insertManyDefaults(input_rows_count);
            return result_column;
        };
    }

    auto variant_discr_opt = to_variant.tryGetVariantDiscriminator(removeNullableOrLowCardinalityNullable(from_type)->getName());
    /// Cast String to Variant through parsing if it's not Variant(String).
    if (settings.cast_string_to_variant_use_inference && isStringOrFixedString(removeNullable(removeLowCardinality(from_type))) && (!variant_discr_opt || to_variant.getVariants().size() > 1))
        return createStringToVariantWrapper();

    if (!variant_discr_opt)
    {
        /// As for any other target type, a `LowCardinality` source converts as its dictionary type.
        const auto * from_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(from_type.get());
        if (from_low_cardinality && to_variant.tryGetVariantDiscriminator(removeNullable(from_low_cardinality->getDictionaryType())->getName()))
        {
            DataTypePtr dictionary_type = from_low_cardinality->getDictionaryType();
            auto dictionary_wrapper = createColumnToVariantWrapper(dictionary_type, to_variant);
            return [dictionary_wrapper, dictionary_type]
                   (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t input_rows_count) -> ColumnPtr
            {
                ColumnsWithTypeAndName args{{arguments.front().column->convertToFullColumnIfLowCardinality(), dictionary_type, arguments.front().name}};
                return dictionary_wrapper(args, result_type, nullable_source, input_rows_count);
            };
        }
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert type {} to {}. Conversion to Variant allowed only for types from this Variant", from_type->getName(), to_variant.getName());
    }

    return [variant_discr = *variant_discr_opt]
           (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *, size_t) -> ColumnPtr
    {
        const auto & result_variant_type = assert_cast<const DataTypeVariant &>(*result_type);
        const auto & variant_types = result_variant_type.getVariants();
        if (const ColumnNullable * col_nullable = typeid_cast<const ColumnNullable *>(arguments.front().column.get()))
        {
            const auto & column = col_nullable->getNestedColumnPtr();
            auto null_map = col_nullable->tryGetNullMapData();
            if (!null_map || memoryIsZero(null_map->data(), 0, null_map->size()))
            {
                auto discriminators = ColumnVariant::ColumnDiscriminators::create();
                discriminators->getData().resize_fill(column->size(), variant_discr);
                return createVariantFromDescriptorsAndOneNonEmptyVariant(variant_types, std::move(discriminators), column, variant_discr);
            }

            IColumn::Filter filter;
            filter.reserve(column->size());
            auto discriminators = ColumnVariant::ColumnDiscriminators::create();
            auto & discriminators_data = discriminators->getData();
            discriminators_data.reserve(column->size());
            size_t variant_size_hint = 0;
            for (size_t i = 0; i != column->size(); ++i)
            {
                if (null_map && (*null_map)[i])
                {
                    discriminators_data.push_back(ColumnVariant::NULL_DISCRIMINATOR);
                    filter.push_back(static_cast<UInt8>(0));
                }
                else
                {
                    discriminators_data.push_back(variant_discr);
                    filter.push_back(static_cast<UInt8>(1));
                    ++variant_size_hint;
                }
            }

            ColumnPtr variant_column;
            /// If there were no NULLs, just use the column.
            if (variant_size_hint == column->size())
                variant_column = column;
            /// Otherwise we should use filtered column.
            else
                variant_column = column->filter(filter, variant_size_hint);
            return createVariantFromDescriptorsAndOneNonEmptyVariant(variant_types, std::move(discriminators), variant_column, variant_discr);
        }
        else if (isColumnLowCardinalityNullable(*arguments.front().column))
        {
            const auto & column = arguments.front().column;

            /// Variant column cannot have LowCardinality(Nullable(...)) variant, as Variant column stores NULLs itself.
            /// We should create a null-map, insert NULL_DISCRIMINATOR on NULL values and filter initial column.
            const auto & col_lc = assert_cast<const ColumnLowCardinality &>(*column);
            const auto & indexes = col_lc.getIndexes();
            auto null_index = col_lc.getDictionary().getNullValueIndex();
            IColumn::Filter filter;
            filter.reserve(col_lc.size());
            auto discriminators = ColumnVariant::ColumnDiscriminators::create();
            auto & discriminators_data = discriminators->getData();
            discriminators_data.reserve(col_lc.size());
            size_t variant_size_hint = 0;
            for (size_t i = 0; i != col_lc.size(); ++i)
            {
                if (indexes.getUInt(i) == null_index)
                {
                    discriminators_data.push_back(ColumnVariant::NULL_DISCRIMINATOR);
                    filter.push_back(static_cast<UInt8>(0));
                }
                else
                {
                    discriminators_data.push_back(variant_discr);
                    filter.push_back(static_cast<UInt8>(1));
                    ++variant_size_hint;
                }
            }

            ColumnPtr variant_column;
            /// If there were no NULLs, we can just clone the column.
            /// We use cloneWithDefaultOnNull to make the dictionary not-nullable in the result column.
            if (variant_size_hint == col_lc.size())
                variant_column = col_lc.cloneWithDefaultOnNull();
            /// Otherwise we should filter column.
            else
                variant_column = assert_cast<const ColumnLowCardinality &>(*column->filter(filter, variant_size_hint)).cloneWithDefaultOnNull();

            return createVariantFromDescriptorsAndOneNonEmptyVariant(variant_types, std::move(discriminators), variant_column, variant_discr);
        }
        else
        {
            const auto & column = arguments.front().column;
            auto discriminators = ColumnVariant::ColumnDiscriminators::create();
            discriminators->getData().resize_fill(column->size(), variant_discr);
            return createVariantFromDescriptorsAndOneNonEmptyVariant(variant_types, std::move(discriminators), column, variant_discr);
        }
    };
}

FunctionCast::WrapperType FunctionCast::createVariantWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type, bool report_failures_as_null) const
{
    if (const auto * from_variant = checkAndGetDataType<DataTypeVariant>(from_type.get()))
    {
        if (const auto * to_variant = checkAndGetDataType<DataTypeVariant>(to_type.get()))
            return createVariantToVariantWrapper(*from_variant, *to_variant);

        return createVariantToColumnWrapper(*from_variant, to_type, report_failures_as_null);
    }

    return createColumnToVariantWrapper(from_type, assert_cast<const DataTypeVariant &>(*to_type));
}

FunctionCast::WrapperType FunctionCast::createDynamicToColumnWrapper(const DataTypePtr & to_type, bool report_failures_as_null) const
{
    const bool reports_failures = cast_type == CastType::accurateOrNull
        && (report_failures_as_null || canContainNull(*to_type));
    auto nested_convert = [this, report_failures_as_null, reports_failures](ColumnsWithTypeAndName & args, const DataTypePtr & result_type) -> ColumnPtr
    {
        WrapperType wrapper;
        if (reports_failures)
        {
            /// Create wrapper only if we support conversion from variant to the resulting type.
            wrapper = createWrapperIfCanConvert(args[0].type, result_type, report_failures_as_null);
            if (!wrapper)
                return nullptr;
        }
        else
        {
            /// Types without values are not converted, so they cannot fail the conversion.
            if (args[0].column->empty())
                return nullptr;
            wrapper = prepareUnpackDictionaries(args[0].type, result_type);
        }

        return wrapper(args, result_type, nullptr, args[0].column->size());
    };

    bool keep_nullable = settings.cast_keep_nullable;
    return [nested_convert, keep_nullable]
           (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * col_nullable, size_t input_rows_count) -> ColumnPtr
    {
        bool throw_on_null = !col_nullable
            && ConvertImplFromDynamicToColumn::shouldThrowOnNull(keep_nullable, result_type);
        return ConvertImplFromDynamicToColumn::execute(
            arguments, result_type, input_rows_count, nested_convert, throw_on_null);
    };
}

FunctionCast::WrapperType FunctionCast::createStringToDynamicThroughParsingWrapper() const
{
    return [&](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
    {
        auto column = arguments[0].column->convertToFullColumnIfLowCardinality();
        auto args = arguments;
        args[0].column = column;

        const ColumnNullable * column_nullable = nullptr;
        if (isColumnNullable(*args[0].column))
        {
            column_nullable = assert_cast<const ColumnNullable *>(args[0].column.get());
            args[0].column = column_nullable->getNestedColumnPtr();
        }

        args[0].type = removeNullable(removeLowCardinality(args[0].type));

        if (cast_type == CastType::accurateOrNull)
            return ConvertImplGenericFromString<false>::execute(args, result_type, column_nullable, input_rows_count, settings);
        return ConvertImplGenericFromString<true>::execute(args, result_type, column_nullable, input_rows_count, settings);
    };
}

FunctionCast::WrapperType FunctionCast::createVariantToDynamicWrapper(const DataTypeVariant & from_variant_type, const DataTypeDynamic & dynamic_type) const
{
    for (const auto & variant : from_variant_type.getVariants())
    {
        if (DataTypeFactory::isTypeNameTooDeep(variant->getName()))
            throw Exception(
                ErrorCodes::TOO_DEEP_AST,
                "Cannot convert a value to Dynamic: its type is nested too deep, the data type parser would not read its name back (maximum depth {})",
                DataTypeFactory::data_type_max_parse_depth);
    }

    /// First create extended Variant with shared variant type and cast this Variant to it.
    auto variants_for_dynamic = from_variant_type.getVariants();
    size_t number_of_variants = variants_for_dynamic.size();
    variants_for_dynamic.push_back(ColumnDynamic::getSharedVariantDataType());
    const auto & variant_type_for_dynamic = make_intrusive<DataTypeVariant>(variants_for_dynamic);
    auto old_to_new_variant_wrapper = createVariantToVariantWrapper(from_variant_type, *variant_type_for_dynamic);
    auto max_dynamic_types = dynamic_type.getMaxDynamicTypes();
    return [old_to_new_variant_wrapper, variant_type_for_dynamic, number_of_variants, max_dynamic_types]
           (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * col_nullable, size_t input_rows_count) -> ColumnPtr
    {
        auto variant_column_for_dynamic = old_to_new_variant_wrapper(arguments, result_type, col_nullable, input_rows_count);
        /// If resulting Dynamic column can contain all variants from this Variant column, just create Dynamic column from it.
        if (max_dynamic_types >= number_of_variants)
            return ColumnDynamic::create(variant_column_for_dynamic, variant_type_for_dynamic, max_dynamic_types, max_dynamic_types);

        /// Otherwise some variants should go to the shared variant. Create temporary Dynamic column from this Variant and insert
        /// all data to the resulting Dynamic column, this insertion will do all the logic with shared variant.
        auto tmp_dynamic_column = ColumnDynamic::create(variant_column_for_dynamic, variant_type_for_dynamic, number_of_variants, number_of_variants);
        auto result_dynamic_column = ColumnDynamic::create(max_dynamic_types);
        result_dynamic_column->insertRangeFrom(*tmp_dynamic_column, 0, tmp_dynamic_column->size());
        return result_dynamic_column;
    };
}

FunctionCast::WrapperType FunctionCast::createColumnToDynamicWrapper(const DataTypePtr & from_type, const DataTypeDynamic & dynamic_type) const
{
    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(from_type.get()))
        return createVariantToDynamicWrapper(*variant_type, dynamic_type);

    if (from_type->onlyNull())
        return [](ColumnsWithTypeAndName &, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
        {
            auto result = result_type->createColumn();
            result->insertManyDefaults(input_rows_count);
            return result;
        };

    if (settings.cast_string_to_dynamic_use_inference && isStringOrFixedString(removeNullable(removeLowCardinality(from_type))))
        return createStringToDynamicThroughParsingWrapper();

    /// First, cast column to Variant with 2 variants - the type of the column we cast and shared variant type.
    auto variant_type = make_intrusive<DataTypeVariant>(DataTypes{removeNullableOrLowCardinalityNullable(from_type)});
    auto column_to_variant_wrapper = createColumnToVariantWrapper(from_type, *variant_type);
    /// Second, cast this Variant to Dynamic.
    auto variant_to_dynamic_wrapper = createVariantToDynamicWrapper(*variant_type, dynamic_type);
    return [column_to_variant_wrapper, variant_to_dynamic_wrapper, variant_type]
           (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * col_nullable, size_t input_rows_count) -> ColumnPtr
    {
        auto variant_res = column_to_variant_wrapper(arguments, variant_type, col_nullable, input_rows_count);
        ColumnsWithTypeAndName args = {{variant_res, variant_type, ""}};
        return variant_to_dynamic_wrapper(args, result_type, nullptr, input_rows_count);
    };
}

FunctionCast::WrapperType FunctionCast::createDynamicToDynamicWrapper(const DataTypeDynamic & from_dynamic, const DataTypeDynamic & to_dynamic) const
{
    size_t from_max_types = from_dynamic.getMaxDynamicTypes();
    size_t to_max_types = to_dynamic.getMaxDynamicTypes();
    if (from_max_types == to_max_types)
        return createIdentityWrapper(from_dynamic.getPtr());

    if (to_max_types > from_max_types)
    {
        return [to_max_types]
               (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t) -> ColumnPtr
        {
            const auto & dynamic_column = assert_cast<const ColumnDynamic &>(*arguments[0].column);
            /// We should use the same limit as already used in column and change only global limit.
            /// It's needed because shared variant should contain values only when limit is exceeded,
            /// so if there are already some data, we cannot increase the limit.
            return ColumnDynamic::create(dynamic_column.getVariantColumnPtr(), dynamic_column.getVariantInfo(), dynamic_column.getMaxDynamicTypes(), to_max_types);
        };
    }

    return [to_max_types]
           (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t) -> ColumnPtr
    {
        const auto & dynamic_column = assert_cast<const ColumnDynamic &>(*arguments[0].column);
        /// If real limit in the column is not greater than desired, just use the same variant column.
        if (dynamic_column.getMaxDynamicTypes() <= to_max_types)
            return ColumnDynamic::create(dynamic_column.getVariantColumnPtr(), dynamic_column.getVariantInfo(), dynamic_column.getMaxDynamicTypes(), to_max_types);

        /// Otherwise some variants should go to the shared variant. We try to keep the most frequent variants.
        const auto & variant_info = dynamic_column.getVariantInfo();
        const auto & variants = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
        const auto & statistics = dynamic_column.getStatistics();
        const auto & variant_column = dynamic_column.getVariantColumn();
        auto shared_variant_discr = dynamic_column.getSharedVariantDiscriminator();
        VectorWithMemoryTracking<std::tuple<size_t, String, DataTypePtr>> variants_with_sizes;
        variants_with_sizes.reserve(variant_info.variant_names.size());
        for (const auto & [name, discr] : variant_info.variant_name_to_discriminator)
        {
            /// Don't include shared variant.
            if (discr == shared_variant_discr)
                continue;

            size_t size = variant_column.getVariantByGlobalDiscriminator(discr).size();
            /// If column has statistics from the data part, use size from it for consistency.
            /// It's important to keep the same dynamic structure of the result column during ALTER.
            if (statistics)
            {
                auto statistics_it = statistics->variants_statistics.find(name);
                if (statistics_it != statistics->variants_statistics.end())
                    size = statistics_it->second;
            }
            variants_with_sizes.emplace_back(size, name, variants[discr]);
        }

        std::sort(variants_with_sizes.begin(), variants_with_sizes.end(), std::greater());
        DataTypes result_variants;
        result_variants.reserve(to_max_types + 1); /// +1 for shared variant.
        /// Add new variants from sorted list until we reach to_max_types.
        for (const auto & [size, name, type] : variants_with_sizes)
        {
            if (result_variants.size() < to_max_types)
                result_variants.push_back(type);
            else
                break;
        }

        /// Add shared variant.
        result_variants.push_back(ColumnDynamic::getSharedVariantDataType());
        /// Create resulting Variant type and Dynamic column.
        auto result_variant_type = make_intrusive<DataTypeVariant>(result_variants);
        auto result_dynamic_column = ColumnDynamic::create(result_variant_type->createColumn(), result_variant_type, to_max_types, to_max_types);
        const auto & result_variant_info = result_dynamic_column->getVariantInfo();
        auto & result_variant_column = result_dynamic_column->getVariantColumn();
        auto result_shared_variant_discr = result_dynamic_column->getSharedVariantDiscriminator();
        /// Create mapping from old discriminators to the new ones.
        VectorWithMemoryTracking<ColumnVariant::Discriminator> old_to_new_discriminators;
        old_to_new_discriminators.resize(variant_info.variant_name_to_discriminator.size(), result_shared_variant_discr);
        for (const auto & [name, discr] : result_variant_info.variant_name_to_discriminator)
        {
            auto old_discr = variant_info.variant_name_to_discriminator.at(name);
            old_to_new_discriminators[old_discr] = discr;
            /// Reuse old variant column if it's not shared variant.
            if (discr != result_shared_variant_discr)
                result_variant_column.getVariantPtrByGlobalDiscriminator(discr) = variant_column.getVariantPtrByGlobalDiscriminator(old_discr);
        }

        const auto & local_discriminators = variant_column.getLocalDiscriminators();
        const auto & offsets = variant_column.getOffsets();
        const auto & shared_variant = dynamic_column.getSharedVariant();
        auto & result_local_discriminators = result_variant_column.getLocalDiscriminators();
        result_local_discriminators.reserve(local_discriminators.size());
        auto & result_offsets = result_variant_column.getOffsets();
        result_offsets.reserve(offsets.size());
        auto & result_shared_variant = result_dynamic_column->getSharedVariant();
        for (size_t i = 0; i != local_discriminators.size(); ++i)
        {
            auto global_discr = variant_column.globalDiscriminatorByLocal(local_discriminators[i]);
            if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
            {
                result_local_discriminators.push_back(ColumnVariant::NULL_DISCRIMINATOR);
                result_offsets.emplace_back();
            }
            else if (global_discr == shared_variant_discr)
            {
                result_local_discriminators.push_back(result_variant_column.localDiscriminatorByGlobal(result_shared_variant_discr));
                result_offsets.push_back(result_shared_variant.size());
                result_shared_variant.insertFrom(shared_variant, offsets[i]);
            }
            else
            {
                auto result_global_discr = old_to_new_discriminators[global_discr];
                if (result_global_discr == result_shared_variant_discr)
                {
                    result_local_discriminators.push_back(result_variant_column.localDiscriminatorByGlobal(result_shared_variant_discr));
                    result_offsets.push_back(result_shared_variant.size());
                    ColumnDynamic::serializeValueIntoSharedVariant(
                        result_shared_variant,
                        variant_column.getVariantByGlobalDiscriminator(global_discr),
                        variants[global_discr],
                        variants[global_discr]->getDefaultSerialization(),
                        offsets[i]);
                }
                else
                {
                    result_local_discriminators.push_back(result_variant_column.localDiscriminatorByGlobal(result_global_discr));
                    result_offsets.push_back(offsets[i]);
                }
            }
        }

        return result_dynamic_column;
    };
}

FunctionCast::WrapperType FunctionCast::createDynamicWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type, bool report_failures_as_null) const
{
    if (const auto * from_dynamic = checkAndGetDataType<DataTypeDynamic>(from_type.get()))
    {
        if (const auto * to_dynamic = checkAndGetDataType<DataTypeDynamic>(to_type.get()))
            return createDynamicToDynamicWrapper(*from_dynamic, *to_dynamic);

        return createDynamicToColumnWrapper(to_type, report_failures_as_null);
    }

    return createColumnToDynamicWrapper(from_type, *checkAndGetDataType<DataTypeDynamic>(to_type.get()));
}

template <typename FieldType>
FunctionCast::WrapperType FunctionCast::createEnumWrapper(
    const DataTypePtr & from_type, const DataTypeEnum<FieldType> * to_type, bool requested_result_is_nullable) const
{
    using EnumType = DataTypeEnum<FieldType>;
    using Function = typename FunctionTo<EnumType>::Type;

    if (const auto * from_enum8 = checkAndGetDataType<DataTypeEnum8>(from_type.get()))
        checkEnumToEnumConversion(from_enum8, to_type);
    else if (const auto * from_enum16 = checkAndGetDataType<DataTypeEnum16>(from_type.get()))
        checkEnumToEnumConversion(from_enum16, to_type);

    if (checkAndGetDataType<DataTypeString>(from_type.get()))
        return createStringToEnumWrapper<ColumnString, EnumType>(requested_result_is_nullable);
    else if (checkAndGetDataType<DataTypeFixedString>(from_type.get()))
        return createStringToEnumWrapper<ColumnFixedString, EnumType>(requested_result_is_nullable);
    else if (isNativeNumber(from_type))
    {
        if (!settings.check_conversion_from_numbers_to_enum && cast_type == CastType::nonAccurate)
        {
            auto function = std::make_shared<Function>(settings);
            return createConvertFunctionAdaptor(
                function, createFunctionAdaptor(function, from_type),
                conversionCanRejectValue(*from_type, *to_type, settings.date_time_overflow_behavior));
        }

        if (checkAndGetDataType<DataTypeInt8>(from_type.get()))
            return createNumberToEnumWrapper<ColumnInt8, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeInt16>(from_type.get()))
            return createNumberToEnumWrapper<ColumnInt16, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeInt32>(from_type.get()))
            return createNumberToEnumWrapper<ColumnInt32, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeInt64>(from_type.get()))
            return createNumberToEnumWrapper<ColumnInt64, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeUInt8>(from_type.get()))
            return createNumberToEnumWrapper<ColumnUInt8, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeUInt16>(from_type.get()))
            return createNumberToEnumWrapper<ColumnUInt16, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeUInt32>(from_type.get()))
            return createNumberToEnumWrapper<ColumnUInt32, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeUInt64>(from_type.get()))
            return createNumberToEnumWrapper<ColumnUInt64, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeFloat32>(from_type.get()))
            return createNumberToEnumWrapper<ColumnFloat32, EnumType>(requested_result_is_nullable);
        else if (checkAndGetDataType<DataTypeFloat64>(from_type.get()))
            return createNumberToEnumWrapper<ColumnFloat64, EnumType>(requested_result_is_nullable);
    }
    else if (isEnum(from_type))
    {
        if (cast_type == CastType::nonAccurate)
        {
            auto function = Function::createFromSettings(settings);
            return createFunctionAdaptor(function, from_type);
        }

        /// An accurate cast checks an `Enum` value like the number it stores.
        if (checkAndGetDataType<DataTypeEnum8>(from_type.get()))
            return createNumberToEnumWrapper<DataTypeEnum8::ColumnType, EnumType>(requested_result_is_nullable);
        return createNumberToEnumWrapper<DataTypeEnum16::ColumnType, EnumType>(requested_result_is_nullable);
    }
    else if (cast_type == CastType::accurateOrNull && requested_result_is_nullable)
        return createToNullableColumnWrapper();

    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Conversion from {} to {} is not supported",
        from_type->getName(), to_type->getName());
}

template <typename EnumTypeFrom, typename EnumTypeTo>
void FunctionCast::checkEnumToEnumConversion(const EnumTypeFrom * from_type, const EnumTypeTo * to_type) const
{
    const auto & from_values = from_type->getValues();
    const auto & to_values = to_type->getValues();

    using ValueType = std::common_type_t<typename EnumTypeFrom::FieldType, typename EnumTypeTo::FieldType>;
    using NameValuePair = std::pair<std::string, ValueType>;
    using EnumValues = VectorWithMemoryTracking<NameValuePair>;

    EnumValues name_intersection;
    std::set_intersection(std::begin(from_values), std::end(from_values),
        std::begin(to_values), std::end(to_values), std::back_inserter(name_intersection),
        [] (auto && from, auto && to) { return from.first < to.first; });

    for (const auto & name_value : name_intersection)
    {
        const auto & old_value = name_value.second;
        const auto & new_value = to_type->getValue(name_value.first);
        if (old_value != new_value)
            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Enum conversion changes value for element '{}' from {} to {}",
                name_value.first, toString(old_value), toString(new_value));
    }
}

template <typename ColumnStringType, typename EnumType>
FunctionCast::WrapperType FunctionCast::createStringToEnumWrapper(bool requested_result_is_nullable) const
{
    const char * function_name = cast_name;
    /// `accurateCastOrNull` asked for a nullable result reports a name that is not in the `Enum` as NULL.
    const bool unknown_names_as_null = requested_result_is_nullable && cast_type == CastType::accurateOrNull;
    return [function_name, unknown_names_as_null] (
        ColumnsWithTypeAndName & arguments, const DataTypePtr & res_type, const ColumnNullable * nullable_col, size_t /*input_rows_count*/) -> ColumnPtr
    {
        const auto & first_col = arguments.front().column.get();
        const auto & result_type = typeid_cast<const EnumType &>(*res_type);

        const ColumnStringType * col = typeid_cast<const ColumnStringType *>(first_col);

        if (col && nullable_col && nullable_col->size() != col->size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnNullable is not compatible with original");

        if (col)
        {
            const auto size = col->size();

            auto res = result_type.createColumn();
            auto & out_data = static_cast<typename EnumType::ColumnType &>(*res).getData();
            out_data.resize(size);

            auto default_enum_value = result_type.getValues().front().second;

            if (unknown_names_as_null)
            {
                auto null_map = ColumnUInt8::create(size, UInt8(0));
                auto & nulls = null_map->getData();
                for (size_t i = 0; i < size; ++i)
                {
                    if ((nullable_col && nullable_col->isNullAt(i)) || !result_type.tryGetValue(out_data[i], col->getDataAt(i)))
                    {
                        out_data[i] = default_enum_value;
                        nulls[i] = 1;
                    }
                }
                return ColumnNullable::create(std::move(res), std::move(null_map));
            }

            if (nullable_col)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    if (!nullable_col->isNullAt(i))
                        out_data[i] = result_type.getValue(col->getDataAt(i));
                    else
                        out_data[i] = default_enum_value;
                }
            }
            else
            {
                for (size_t i = 0; i < size; ++i)
                    out_data[i] = result_type.getValue(col->getDataAt(i));
            }

            return res;
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} as first argument of function {}",
                first_col->getName(), function_name);
    };
}

template <typename ColumnNumberType, typename EnumType>
FunctionCast::WrapperType FunctionCast::createNumberToEnumWrapper(bool requested_result_is_nullable) const
{
    using FieldType = EnumType::FieldType;
    using ValueType = typename ColumnNumberType::ValueType;

    const bool accurate_or_null = requested_result_is_nullable && cast_type == CastType::accurateOrNull;
    const bool strict = cast_type != CastType::nonAccurate;
    const bool check_value = settings.check_conversion_from_numbers_to_enum;

    return [function_name = cast_name, accurate_or_null, strict, check_value] (
        ColumnsWithTypeAndName & arguments, const DataTypePtr & res_type, const ColumnNullable * nullable_col, size_t /*input_rows_count*/) -> ColumnPtr
    {
        const auto & first_col = arguments.front().column.get();
        const auto & result_type = typeid_cast<const EnumType &>(*res_type);

        const ColumnNumberType * col = typeid_cast<const ColumnNumberType *>(first_col);

        if (!col)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} as first argument of function {}",
                first_col->getName(), function_name);

        if (nullable_col && nullable_col->size() != col->size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnNullable is not compatible with original");

        const auto size = col->size();
        const auto & in_data = col->getData();

        auto res = result_type.createColumn();
        auto & out_data = static_cast<typename EnumType::ColumnType &>(*res).getData();
        out_data.resize(size);

        const auto default_enum_value = result_type.getValues().front().second;

        std::optional<NullMapView> null_map;
        if (nullable_col)
            null_map = nullable_col->tryGetNullMapData();

        ColumnUInt8::MutablePtr col_null_map_to;
        if (accurate_or_null)
            col_null_map_to = ColumnUInt8::create(size, false);

        for (size_t i = 0; i < size; ++i)
        {
            if (null_map && (*null_map)[i])
            {
                out_data[i] = default_enum_value;
            }
            else if (accurate_or_null)
            {
                FieldType converted_value;
                if (isFinite(in_data[i]) && accurate::convertNumeric(in_data[i], converted_value)
                    && (!check_value || result_type.hasValue(converted_value)))
                {
                    out_data[i] = converted_value;
                }
                else
                {
                    out_data[i] = default_enum_value;
                    col_null_map_to->getData()[i] = true;
                }
            }
            else
            {
                FieldType converted_value{};
                const bool converted = isFinite(in_data[i])
                    && (strict
                        ? accurate::convertNumeric(in_data[i], converted_value)
                        : accurate::convertNumeric<ValueType, FieldType, false>(in_data[i], converted_value));
                if (!converted)
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be converted to enum type", toString(in_data[i]));

                /// Validate that value exists in Enum (throws if not found)
                if (check_value)
                    (void)result_type.getNameForValue(converted_value);
                out_data[i] = converted_value;
            }
        }

        if (accurate_or_null)
            return ColumnNullable::create(std::move(res), std::move(col_null_map_to));

        return res;
    };
}

template <typename EnumType>
FunctionCast::WrapperType FunctionCast::createEnumToStringWrapper() const
{
    const char * function_name = cast_name;
    return [function_name] (
        ColumnsWithTypeAndName & arguments, const DataTypePtr & res_type, const ColumnNullable * nullable_col, size_t /*input_rows_count*/)
    {
        using ColumnEnumType = typename EnumType::ColumnType;

        const auto & first_col = arguments.front().column.get();
        const auto & first_type = arguments.front().type.get();

        const ColumnEnumType * enum_col = typeid_cast<const ColumnEnumType *>(first_col);
        const EnumType * enum_type = typeid_cast<const EnumType *>(first_type);

        if (enum_col && nullable_col && nullable_col->size() != enum_col->size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnNullable is not compatible with original");

        if (enum_col && enum_type)
        {
            const auto size = enum_col->size();
            const auto & enum_data = enum_col->getData();

            auto res = res_type->createColumn();

            if (auto * res_string = typeid_cast<ColumnString *>(res.get()))
            {
                std::optional<NullMapView> null_map;
                if (nullable_col)
                    null_map = nullable_col->tryGetNullMapData();
                auto & chars = res_string->getChars();
                auto & offsets = res_string->getOffsets();
                offsets.resize(size);
                for (size_t i = 0; i < size; ++i)
                {
                    if (!null_map || !(*null_map)[i])
                    {
                        auto name = enum_type->getNameForValue(enum_data[i]);
                        chars.insert(name.data(), name.data() + name.size());
                    }
                    offsets[i] = chars.size();
                }
                return res;
            }

            if (nullable_col)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    if (!nullable_col->isNullAt(i))
                    {
                        const auto & value = enum_type->getNameForValue(enum_data[i]);
                        res->insertData(value.data(), value.size());
                    }
                    else
                        res->insertDefault();
                }
            }
            else
            {
                for (size_t i = 0; i < size; ++i)
                {
                    const auto & value = enum_type->getNameForValue(enum_data[i]);
                    res->insertData(value.data(), value.size());
                }
            }

            return res;
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} as first argument of function {}",
                first_col->getName(), function_name);
    };
}

/// Maps enum values to indexes in a dictionary of all enum names built once,
/// so that each block inserts into the result dictionary only the names it uses.
template <typename EnumType>
static FunctionCast::WrapperType createEnumToLowCardinalityStringWrapper(const DataTypePtr & from_type)
{
    auto enum_type = boost::static_pointer_cast<const EnumType>(from_type);
    const auto & values = enum_type->getValues();
    const Int32 min_value = values.front().second;

    constexpr auto missing = std::numeric_limits<UInt32>::max();
    VectorWithMemoryTracking<UInt32> value_to_index(values.back().second - min_value + 1, missing);

    /// The dictionary starts with the default value at index 0. Enum names are unique, so it is built without hashing.
    auto names = ColumnString::create();
    names->insertDefault();
    for (const auto & [name, value] : values)
    {
        if (!name.empty())
            names->insertData(name.data(), name.size());
        value_to_index[value - min_value] = name.empty() ? 0 : static_cast<UInt32>(names->size() - 1);
    }
    ColumnPtr dictionary = DataTypeLowCardinality::createColumnUnique(DataTypeString(), std::move(names));

    return [enum_type, min_value, value_to_index, dictionary]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t) -> ColumnPtr
    {
        const auto & data = typeid_cast<const typename EnumType::ColumnType &>(*arguments.front().column).getData();
        /// Set by a surrounding `Nullable(Tuple(...))`, whose NULL rows hold placeholder values.
        std::optional<NullMapView> null_map;
        if (nullable_source)
            null_map = nullable_source->tryGetNullMapData();
        auto indexes = ColumnUInt32::create(data.size());
        auto & indexes_data = indexes->getData();
        for (size_t i = 0; i < data.size(); ++i)
        {
            size_t pos = data[i] - min_value;
            if (null_map && (*null_map)[i])
                indexes_data[i] = 0;
            else if (pos < value_to_index.size() && value_to_index[pos] != missing)
                indexes_data[i] = value_to_index[pos];
            else
                (void)enum_type->getNameForValue(data[i]); /// Throws for a value missing in the enum.
        }

        /// A private source dictionary makes `insertRangeFrom` copy only the used names instead of adopting all of them.
        auto res = result_type->createColumn();
        res->insertRangeFrom(*ColumnLowCardinality::create(dictionary, std::move(indexes), /*is_shared=*/ false), 0, data.size());
        return res;
    };
}

FunctionCast::WrapperType FunctionCast::prepareUnpackDictionaries(
    const DataTypePtr & from_type, const DataTypePtr & to_type, bool report_failures_as_null, bool result_nulls_from_source_only) const
{
    /// A `Nothing` column carries no values, so it converts trivially to any target, which is what
    /// `createNothingWrapper` does. `Variant` and `Dynamic` instead resolve the source against their
    /// member list, which cannot name `Nothing`, so they need that path rather than the one below.
    if (isNothing(from_type) && (isVariant(to_type) || isDynamic(to_type)))
        return createNothingWrapper(to_type.get());

    /// Conversion from/to Variant/Dynamic data type is processed in a special way.
    /// We don't need to remove LowCardinality/Nullable.
    if (isDynamic(to_type) || isDynamic(from_type))
        return createDynamicWrapper(from_type, to_type, report_failures_as_null);

    if (isVariant(to_type) || isVariant(from_type))
        return createVariantWrapper(from_type, to_type, report_failures_as_null);

    const auto * from_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(from_type.get());
    const auto * to_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(to_type.get());
    const auto & from_nested = from_low_cardinality ? from_low_cardinality->getDictionaryType() : from_type;
    const auto & to_nested = to_low_cardinality ? to_low_cardinality->getDictionaryType() : to_type;

    if (from_type->onlyNull())
    {
        if (!to_nested->isNullable() && !isVariant(to_type))
        {
            if (cast_type == CastType::accurateOrNull && report_failures_as_null)
            {
                return createToNullableColumnWrapper();
            }
            else
            {
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert NULL to a non-nullable type");
            }
        }

        return [](ColumnsWithTypeAndName &, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count)
        {
            return result_type->createColumnConstWithDefaultValue(input_rows_count)->convertToFullColumnIfConst();
        };
    }

    if (to_low_cardinality && isString(to_nested))
    {
        if (isEnum8(from_type))
            return createEnumToLowCardinalityStringWrapper<DataTypeEnum8>(from_type);
        if (isEnum16(from_type))
            return createEnumToLowCardinalityStringWrapper<DataTypeEnum16>(from_type);
    }

    /// A nullable dictionary always holds a NULL entry, so a conversion to a non-nullable type checks the
    /// rows for NULLs in the wrapper below instead of the dictionary. A conversion that reports failures as
    /// NULL does not reject NULLs at all: it reports them through its nullable result, so the check is
    /// skipped for it.
    const bool skip_not_null_check = from_low_cardinality && from_nested->isNullable() && !to_nested->isNullable()
        && !report_failures_as_null;

    auto wrapper = prepareRemoveNullable(from_nested, to_nested, skip_not_null_check, report_failures_as_null, result_nulls_from_source_only);
    if (!from_low_cardinality && !to_low_cardinality)
        return wrapper;

    return [wrapper, from_low_cardinality, to_low_cardinality, skip_not_null_check]
            (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t input_rows_count) -> ColumnPtr
    {
        ColumnsWithTypeAndName args = {arguments[0]};
        auto & arg = args.front();
        auto res_type = result_type;

        ColumnPtr converted_column;

        ColumnPtr res_indexes;
        /// For some types default can't be cast (for example, String to Int). In that case convert column to full.
        bool src_converted_to_full_column = false;

        {
            auto tmp_rows_count = input_rows_count;

            if (to_low_cardinality)
                res_type = to_low_cardinality->getDictionaryType();

            if (from_low_cardinality)
            {
                const auto & col_low_cardinality = typeid_cast<const ColumnLowCardinality &>(*arguments[0].column);

                if (skip_not_null_check && col_low_cardinality.containsNull())
                    throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN, "Cannot convert NULL value to non-Nullable type");

                arg.column = col_low_cardinality.getDictionary().getNestedColumn();
                arg.type = from_low_cardinality->getDictionaryType();

                /// TODO: Make map with defaults conversion.
                src_converted_to_full_column = !removeNullable(arg.type)->equals(*removeNullable(res_type));
                if (src_converted_to_full_column)
                    arg.column = arg.column->index(col_low_cardinality.getIndexes(), 0);
                else
                    res_indexes = col_low_cardinality.getIndexesPtr();

                tmp_rows_count = arg.column->size();
            }

            /// Perform the requested conversion.
            converted_column = wrapper(args, res_type, nullable_source, tmp_rows_count);
        }

        if (to_low_cardinality)
        {
            auto res_column = to_low_cardinality->createColumn();
            auto & col_low_cardinality = typeid_cast<ColumnLowCardinality &>(*res_column);

            if (from_low_cardinality && !src_converted_to_full_column)
                col_low_cardinality.insertRangeFromDictionaryEncodedColumn(*converted_column, *res_indexes);
            else
                col_low_cardinality.insertRangeFromFullColumn(*converted_column, 0, converted_column->size());

            return res_column;
        }
        else if (!src_converted_to_full_column)
            return converted_column->index(*res_indexes, 0);
        else
            return converted_column;
    };
}

/// Converts only the rows that are not NULL in `null_map`; the NULL rows get default values.
static ColumnPtr convertNotNullRows(
    const FunctionCast::WrapperType & wrapper,
    ColumnsWithTypeAndName & nested_args,
    NullMapView null_map,
    const DataTypePtr & nested_type,
    size_t input_rows_count)
{
    IColumn::Filter not_null(input_rows_count);
    for (size_t row = 0; row < input_rows_count; ++row)
        not_null[row] = !null_map[row];
    const size_t rows_without_nulls = countBytesInFilter(not_null);

    for (auto & column : nested_args)
        column.column = column.column->filter(not_null, rows_without_nulls);

    auto res = IColumn::mutate(wrapper(nested_args, nested_type, nullptr, rows_without_nulls));
    res->expand(not_null, /* inverted */ false);
    return res;
}

FunctionCast::WrapperType FunctionCast::prepareRemoveNullable(
    const DataTypePtr & from_type,
    const DataTypePtr & to_type,
    bool skip_not_null_check,
    bool report_failures_as_null,
    bool result_nulls_from_source_only) const
{
    /// Determine whether pre-processing and/or post-processing must take place during conversion.

    bool source_is_nullable = from_type->isNullable();
    bool result_is_nullable = to_type->isNullable();

    const DataTypePtr from_nested_type = removeNullable(from_type);
    const DataTypePtr to_nested_type = removeNullable(to_type);

    /// A text conversion asked for a Nullable result reports a value the target cannot represent as a NULL
    /// indistinguishable from one the source carried; `CastType::accurate` must throw instead.
    const bool strict_text_conversion = result_is_nullable && cast_type == CastType::accurate
        && isStringOrFixedString(from_nested_type);

    /// An identity conversion can neither reject a value nor produce a NULL, so a source NULL needs no filtering.
    const bool nested_types_equal = from_nested_type->equals(*to_nested_type);

    /// The element conversions of a Tuple do not all read its null map, so they would convert the placeholders of its NULL rows.
    /// With `result_nulls_from_source_only`, a NULL row's hidden value is not converted either; a numeric one
    /// is left in place, where converting it is cheaper than filtering.
    const bool exclude_source_nulls = source_is_nullable && !nested_types_equal
        && (cast_type == CastType::accurate || isTuple(from_nested_type) || !from_nested_type->isDefaultInsertTrivial()
            || (result_nulls_from_source_only && !from_nested_type->isValueRepresentedByNumber()));

    /// A conversion asked to report its failures as NULL needs a nullable result even when `to_type` cannot
    /// hold NULL (see `prepareUnpackDictionaries`). With `result_nulls_from_source_only`, the nested conversion
    /// uses the non-Nullable rules, so that it cannot create a NULL the source does not carry.
    const bool requested_result_is_nullable
        = (result_is_nullable && !strict_text_conversion && !result_nulls_from_source_only) || report_failures_as_null;

    auto wrapper = prepareImpl(from_nested_type, to_nested_type, requested_result_is_nullable);

    if (result_is_nullable)
    {
        return [wrapper, source_is_nullable, exclude_source_nulls]
            (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
        {
            /// Create a temporary columns on which to perform the operation.
            const auto & nullable_type = static_cast<const DataTypeNullable &>(*result_type);
            const auto & nested_type = nullable_type.getNestedType();

            ColumnsWithTypeAndName tmp_args;
            if (source_is_nullable)
                tmp_args = createBlockWithNestedColumns(arguments);
            else
                tmp_args = arguments;

            const ColumnNullable * nullable_source = nullptr;

            /// Add original ColumnNullable for createStringToEnumWrapper()
            if (source_is_nullable)
            {
                if (arguments.size() != 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid number of arguments");
                nullable_source = typeid_cast<const ColumnNullable *>(arguments.front().column.get());
            }

            const auto * exclude_nullable_column
                = exclude_source_nulls ? &assert_cast<const ColumnNullable &>(*arguments.front().column) : nullptr;
            if (exclude_nullable_column && exclude_nullable_column->hasNullMap())
            {
                /// The nested column of a NULL row holds a default, not a value to convert.
                const auto & nullable_column = *exclude_nullable_column;
                NullMapView null_map = *nullable_column.tryGetNullMapData();
                const size_t rows_with_nulls = countBytesInFilter(null_map.data(), 0, input_rows_count);

                if (rows_with_nulls == input_rows_count && input_rows_count != 0)
                    return result_type->createColumnConstWithDefaultValue(input_rows_count)->convertToFullColumnIfConst();

                if (rows_with_nulls != 0)
                    return wrapInNullable(
                        convertNotNullRows(wrapper, tmp_args, null_map, nested_type, input_rows_count),
                        nullable_column.tryGetNullMapColumnPtr());
            }

            /// Perform the requested conversion.
            auto tmp_res = wrapper(tmp_args, nested_type, nullable_source, input_rows_count);

            /// May happen in fuzzy tests. For debug purpose.
            if (!tmp_res)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Couldn't convert {} to {} in prepareRemoveNullable wrapper.",
                                arguments[0].type->getName(), nested_type->getName());

            return wrapInNullable(tmp_res, arguments, nested_type, input_rows_count);
        };
    }
    else if (source_is_nullable)
    {
        /// Conversion from Nullable to non-Nullable.

        return [wrapper, skip_not_null_check, report_failures_as_null, exclude_source_nulls]
            (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
        {
            auto tmp_args = createBlockWithNestedColumns(arguments);
            auto nested_type = removeNullable(result_type);

            /// Check that all values are not-NULL.
            /// Check can be skipped in case if LowCardinality dictionary is transformed.
            /// In that case, correctness will be checked beforehand.
            /// A conversion asked to report its failures as NULL does not throw on NULL source values. It
            /// returns ColumnNullable instead, so that the tuple that asked (createTupleWrapper) propagates
            /// the NULLs to its own null map.
            if (!report_failures_as_null && !skip_not_null_check)
            {
                const auto & col = arguments[0].column;
                const auto & nullable_col = assert_cast<const ColumnNullable &>(*col);
                auto null_map = nullable_col.tryGetNullMapData();

                if (null_map && !memoryIsZero(null_map->data(), 0, null_map->size()))
                    throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN, "Cannot convert NULL value to non-Nullable type");
            }

            const ColumnNullable * nullable_source = typeid_cast<const ColumnNullable *>(arguments.front().column.get());
            std::optional<NullMapView> source_null_map
                = report_failures_as_null && exclude_source_nulls && nullable_source ? nullable_source->tryGetNullMapData() : std::nullopt;
            ColumnPtr tmp_res;
            if (source_null_map && !memoryIsZero(source_null_map->data(), 0, input_rows_count))
                tmp_res = convertNotNullRows(wrapper, tmp_args, *source_null_map, nested_type, input_rows_count);
            else
                tmp_res = wrapper(tmp_args, nested_type, nullable_source, input_rows_count);

            /// A conversion asked to report its failures as NULL returns ColumnNullable where source NULLs
            /// and conversion-failure NULLs are merged. This happens for Tuple element conversions under
            /// accurateOrNull like Nullable(Int32) -> UInt8, where the element target is non-Nullable but the
            /// source may contain NULLs. The caller (createTupleWrapper) will detect the ColumnNullable and
            /// propagate the null map to the outer Tuple null. The elements of an array or a map are not
            /// asked, so a NULL among them throws.
            /// `wrapInNullable` handles both cases:
            /// - Inner conversion returned ColumnNullable (numeric conversions produce
            ///   this via AccurateOrNullConvertStrategyAdditions to mark failed rows):
            ///   merges the conversion failure null map with the source null map.
            /// - Inner conversion returned plain column (e.g., String→String passthrough
            ///   where conversion always succeeds): wraps with source null map so source
            ///   NULLs propagate.
            if (report_failures_as_null)
                return wrapInNullable(tmp_res, arguments, nested_type, input_rows_count);
            return tmp_res;
        };
    }
    else
        return wrapper;
}

FunctionCast::WrapperType FunctionCast::prepareImpl(const DataTypePtr & from_type, const DataTypePtr & to_type, bool requested_result_is_nullable) const
{
    /// Bool shares the UInt8 type id, so the dispatch below would reuse the column unchanged. It also comes
    /// before the identity shortcut: a Bool column may hold a raw byte (e.g. from `reinterpret`), which
    /// Bool -> Bool normalizes too.
    if (isUInt8(from_type) && (isBool(to_type) || isSimpleAggregateFunctionOfBool(*to_type)))
        return createUInt8ToBoolWrapper(from_type, to_type);

    /// Only an identical type is an identity cast. equals is not enough: it ignores custom names (Bool vs UInt8)
    /// and time zones, also inside a container, where a leaf may still need a conversion. Such a type goes
    /// through its regular wrapper, which reuses the columns that need no conversion.
    if (from_type->getName() == to_type->getName())
    {
        /// The state variant of an AggregateFunction is not part of its name.
        if (typeid_cast<const DataTypeAggregateFunction *>(from_type.get()))
        {
            if (DataTypeAggregateFunction::strictEquals(from_type, to_type))
                return createIdentityWrapper(from_type);
        }
        else
            return createIdentityWrapper(from_type);
    }
    else if (WhichDataType(from_type).isNothing())
        return createNothingWrapper(to_type.get());

    /// Decimals of the same width and scale are stored in the same way, so a conversion that does not lower
    /// the precision has nothing to do with the column. Such conversions are added where the common type of decimals
    /// is needed: `sum(if(cond, x, 0))` over a `Decimal(30, 4)` is calculated as `sumIf` over `x` converted
    /// to `Decimal(38, 4)`, the type of `if`.
    if (isDecimal(from_type) && from_type->getTypeId() == to_type->getTypeId()
        && getDecimalScale(*from_type) == getDecimalScale(*to_type)
        && getDecimalPrecision(*from_type) <= getDecimalPrecision(*to_type))
        return createIdentityWrapper(from_type);

    WrapperType ret;

    auto make_default_wrapper = [&](const auto & types) -> bool
    {
        using Types = std::decay_t<decltype(types)>;
        using ToDataType = typename Types::LeftType;

        if constexpr (is_any_of<ToDataType,
            DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64, DataTypeUInt128, DataTypeUInt256, DataTypeUInt512,
            DataTypeInt8, DataTypeInt16, DataTypeInt32, DataTypeInt64, DataTypeInt128, DataTypeInt256, DataTypeInt512,
            DataTypeBFloat16, DataTypeFloat32, DataTypeFloat64,
            DataTypeDate, DataTypeDate32, DataTypeDateTime, DataTypeTime,
            DataTypeUUID, DataTypeIPv4, DataTypeIPv6>)
        {
            ret = createWrapper(from_type, checkAndGetDataType<ToDataType>(to_type.get()), requested_result_is_nullable);
            return true;
        }
        if constexpr (
            std::is_same_v<ToDataType, DataTypeEnum8> ||
            std::is_same_v<ToDataType, DataTypeEnum16>)
        {
            ret = createEnumWrapper(from_type, checkAndGetDataType<ToDataType>(to_type.get()), requested_result_is_nullable);
            return true;
        }
        if constexpr (is_any_of<ToDataType,
            DataTypeDecimal<Decimal32>, DataTypeDecimal<Decimal64>,
            DataTypeDecimal<Decimal128>, DataTypeDecimal<Decimal256>, DataTypeDecimal<Decimal512>,
            DataTypeDateTime64, DataTypeTime64>)
        {
            ret = createDecimalWrapper(from_type, checkAndGetDataType<ToDataType>(to_type.get()), requested_result_is_nullable);
            return true;
        }

        return false;
    };

    auto make_custom_serialization_wrapper = [&, this](const auto & types) -> bool
    {
        using Types = std::decay_t<decltype(types)>;
        using ToDataType = typename Types::RightType;
        using FromDataType = typename Types::LeftType;

        if constexpr (WhichDataType(FromDataType::type_id).isStringOrFixedString())
        {
            if constexpr (std::is_same_v<ToDataType, DataTypeIPv4>)
            {
                ret = [this, requested_result_is_nullable](
                          ColumnsWithTypeAndName & arguments,
                          const DataTypePtr & result_type,
                          const ColumnNullable * column_nullable,
                          size_t) -> ColumnPtr
                {
                    if (!WhichDataType(result_type).isIPv4())
                        throw Exception(ErrorCodes::TYPE_MISMATCH, "Wrong result type {}. Expected IPv4", result_type->getName());

                    std::optional<NullMapView> null_map;
                    if (column_nullable)
                        null_map = column_nullable->tryGetNullMapData();
                    if (requested_result_is_nullable)
                        return convertToIPv4<IPStringToNumExceptionMode::Null>(arguments[0].column, null_map);
                    else if (settings.cast_ipv4_ipv6_default_on_conversion_error || settings.input_format_ipv4_default_on_conversion_error)
                        return convertToIPv4<IPStringToNumExceptionMode::Default>(arguments[0].column, null_map);
                    else
                        return convertToIPv4<IPStringToNumExceptionMode::Throw>(arguments[0].column, null_map);
                };

                return true;
            }

            if constexpr (std::is_same_v<ToDataType, DataTypeIPv6>)
            {
                ret = [this, requested_result_is_nullable](
                          ColumnsWithTypeAndName & arguments,
                          const DataTypePtr & result_type,
                          const ColumnNullable * column_nullable,
                          size_t) -> ColumnPtr
                {
                    if (!WhichDataType(result_type).isIPv6())
                        throw Exception(
                            ErrorCodes::TYPE_MISMATCH, "Wrong result type {}. Expected IPv6", result_type->getName());

                    std::optional<NullMapView> null_map;
                    if (column_nullable)
                        null_map = column_nullable->tryGetNullMapData();
                    if (requested_result_is_nullable)
                        return convertToIPv6<IPStringToNumExceptionMode::Null>(arguments[0].column, null_map);
                    else if (settings.cast_ipv4_ipv6_default_on_conversion_error || settings.input_format_ipv6_default_on_conversion_error)
                        return convertToIPv6<IPStringToNumExceptionMode::Default>(arguments[0].column, null_map);
                    else
                        return convertToIPv6<IPStringToNumExceptionMode::Throw>(arguments[0].column, null_map);
                };

                return true;
            }

            if (to_type->getCustomSerialization() && to_type->getCustomName())
            {
                ret = createStringParsingWrapper(requested_result_is_nullable);
                return true;
            }
        }
        else if constexpr (WhichDataType(FromDataType::type_id).isIPv6() && WhichDataType(ToDataType::type_id).isIPv4())
        {
            ret = [this, requested_result_is_nullable](
                            ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * column_nullable, size_t)
                    -> ColumnPtr
            {
                if (!WhichDataType(result_type).isIPv4())
                    throw Exception(
                        ErrorCodes::TYPE_MISMATCH, "Wrong result type {}. Expected IPv4", result_type->getName());

                std::optional<NullMapView> null_map;
                if (column_nullable)
                    null_map = column_nullable->tryGetNullMapData();
                if (requested_result_is_nullable)
                    return convertIPv6ToIPv4<IPStringToNumExceptionMode::Null>(arguments[0].column, null_map);
                else if (settings.cast_ipv4_ipv6_default_on_conversion_error)
                    return convertIPv6ToIPv4<IPStringToNumExceptionMode::Default>(arguments[0].column, null_map);
                else
                    return convertIPv6ToIPv4<IPStringToNumExceptionMode::Throw>(arguments[0].column, null_map);
            };

            return true;
        }

        if constexpr (WhichDataType(ToDataType::type_id).isStringOrFixedString())
        {
            if constexpr (WhichDataType(FromDataType::type_id).isEnum())
            {
                ret = createEnumToStringWrapper<FromDataType>();
                return true;
            }
            else if (from_type->getCustomSerialization())
            {
                ret = [this](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count) -> ColumnPtr
                {
                    return ConvertImplGenericToString<typename ToDataType::ColumnType>::execute(arguments, result_type, input_rows_count, settings.format_settings);
                };
                return true;
            }
        }

        return false;
    };

    if (callOnTwoTypeIndexes(from_type->getTypeId(), to_type->getTypeId(), make_custom_serialization_wrapper))
        return ret;

    if (callOnIndexAndDataType<void>(to_type->getTypeId(), make_default_wrapper))
        return ret;

    switch (to_type->getTypeId())
    {
        case TypeIndex::String:
            return createStringWrapper(from_type);
        case TypeIndex::FixedString:
            return createFixedStringWrapper(from_type, checkAndGetDataType<DataTypeFixedString>(to_type.get())->getN(), requested_result_is_nullable);
        case TypeIndex::Array:
            return createArrayWrapper(from_type, static_cast<const DataTypeArray &>(*to_type));
        case TypeIndex::Tuple:
            return createTupleWrapper(from_type, checkAndGetDataType<DataTypeTuple>(to_type.get()), requested_result_is_nullable);
        case TypeIndex::QBit:
            return createQBitWrapper(from_type, static_cast<const DataTypeQBit &>(*to_type), requested_result_is_nullable);
        case TypeIndex::Map:
            return createMapWrapper(from_type, checkAndGetDataType<DataTypeMap>(to_type.get()));
        case TypeIndex::Object:
            return createObjectWrapper(from_type, checkAndGetDataType<DataTypeObject>(to_type.get()), requested_result_is_nullable);
        case TypeIndex::AggregateFunction:
            return createAggregateFunctionWrapper(from_type, checkAndGetDataType<DataTypeAggregateFunction>(to_type.get()), requested_result_is_nullable);
        case TypeIndex::Interval:
            return createIntervalWrapper(from_type, checkAndGetDataType<DataTypeInterval>(to_type.get())->getKind());
        default:
            break;
    }

    if (cast_type == CastType::accurateOrNull && requested_result_is_nullable)
        return createToNullableColumnWrapper();
    else
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Conversion from {} to {} is not supported",
            from_type->getName(), to_type->getName());
}

}

FunctionConvertSettingsPtr createFunctionConvertSettings(
    const ContextPtr & context,
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior,
    const InternalCastSettings & internal_settings)
{
    return std::make_shared<const FunctionConvertSettings>(context, date_time_overflow_behavior, internal_settings);
}

FunctionBasePtr createFunctionBaseCast(
    const FunctionConvertSettingsPtr & settings,
    const char * name,
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & return_type,
    const std::optional<CastDiagnostic> & diagnostic,
    CastType cast_type,
    bool nulls_from_source_only)
{
    DataTypes data_types(arguments.size());

    for (size_t i = 0; i < arguments.size(); ++i)
        data_types[i] = arguments[i].type;

    detail::FunctionCast::MonotonicityForRange monotonicity;

    auto monotonicity_result_type = recursiveRemoveLowCardinality(return_type);

    /// Monotonicity for CAST is determined by conversion to the nested target type.
    /// Nullable only wraps the conversion result and does not change the order of successfully converted values.
    /// We remove Nullable here so CAST(..., Nullable(T)) can reuse T monotonicity metadata in optimizeReadInOrder
    /// and KeyCondition function-chain analysis. This is not a problem because both of them still validate monotonicity
    /// on actual argument types/ranges using getMonotonicityForRange.
    /// We do not do this for accurateCastOrNull because failed conversions can produce NULL from non-NULL input values.
    /// For example, ordered Float64 values (1.0, 1.1, 1.2, 1.25, 1.3, 1.5) become
    /// (1.0, NULL, NULL, 1.25, NULL, 1.5) with accurateCastOrNull(..., 'Float32').
    /// This can violate monotonicity assumptions used by optimizeReadInOrder/KeyCondition
    /// and can produce incorrect ORDER BY results.
    if (cast_type != CastType::accurateOrNull)
        monotonicity_result_type = removeNullable(monotonicity_result_type);

    if (isEnum(arguments.front().type)
        && castTypeToEither<DataTypeEnum8, DataTypeEnum16>(monotonicity_result_type.get(), [&](auto & type)
        {
            monotonicity = detail::FunctionTo<std::decay_t<decltype(type)>>::Type::Monotonic::get;
            return true;
        }))
    {
    }
    else if (isBool(monotonicity_result_type) || isSimpleAggregateFunctionOfBool(*monotonicity_result_type))
    {
        /// Every nonzero value becomes 1, so the cast is not injective, and unlike the cast into `UInt8`
        /// it does not throw for a `DateTime64` outside of the `UInt8` range.
        monotonicity = [](const IDataType & type, const Field & left, const Field & right)
        {
            auto result = detail::ToNumberMonotonicity<UInt8>::get(type, left, right);
            result.is_strict = false;
            result.is_always_monotonic_where_defined = false;
            return result;
        };
    }
    else if (castTypeToEither<
        DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64, DataTypeUInt128, DataTypeUInt256, DataTypeUInt512,
        DataTypeInt8, DataTypeInt16, DataTypeInt32, DataTypeInt64, DataTypeInt128, DataTypeInt256, DataTypeInt512,
        DataTypeFloat32, DataTypeFloat64,
        DataTypeDate, DataTypeDate32, DataTypeDateTime, DataTypeDateTime64, DataTypeTime, DataTypeTime64,
        DataTypeString>(monotonicity_result_type.get(), [&](auto & type)
        {
            monotonicity = detail::FunctionTo<std::decay_t<decltype(type)>>::Type::Monotonic::get;
            return true;
        }))
    {
    }

    return std::make_unique<detail::FunctionCast>(
        *settings, name, std::move(monotonicity), data_types, return_type, diagnostic, cast_type, nulls_from_source_only);
}


#if USE_EMBEDDED_COMPILER

namespace detail
{

bool castType(const IDataType * type, auto && f)
{
    using Types = TypeList<
        DataTypeUInt8,
        DataTypeUInt16,
        DataTypeUInt32,
        DataTypeUInt64,
        DataTypeUInt128,
        DataTypeUInt256,
        DataTypeInt8,
        DataTypeInt16,
        DataTypeInt32,
        DataTypeInt64,
        DataTypeInt128,
        DataTypeInt256,
        DataTypeFloat32,
        DataTypeFloat64,
        DataTypeDecimal32,
        DataTypeDecimal64,
        DataTypeDecimal128,
        DataTypeDecimal256,
        DataTypeDate,
        DataTypeDateTime,
        DataTypeFixedString,
        DataTypeString,
        DataTypeInterval>;
    return castTypeToEither(Types{}, type, std::forward<decltype(f)>(f));
}

/// What the code of the JIT depends on in a type of a conversion. The conversions are compiled between the numbers
/// and the decimals of the list of `castType`.
struct CompiledConversionType
{
    enum class Kind : UInt8
    {
        Other,
        Integer,
        Float,
        Decimal,
    };

    Kind kind = Kind::Other;
    bool is_unsigned = false;
    /// Of a number, or of the native type of a decimal.
    size_t size = 0;

    [[nodiscard]] bool isNumber() const { return kind == Kind::Integer || kind == Kind::Float; }
};

/// The code below is not inside a lambda that is instantiated for every pair of the types of `castType`, as it was:
/// such instances have the same machine code for most of the pairs, but the linker does not fold them, because a function
/// that has to destroy something when an exception is thrown through it is not a subject of the folding of identical code.
static CompiledConversionType getCompiledConversionType(const IDataType * type)
{
    CompiledConversionType res;
    castType(type, [&](const auto & data_type)
    {
        using DataType = std::decay_t<decltype(data_type)>;
        if constexpr (IsDataTypeNumber<DataType>)
        {
            using FieldType = typename DataType::FieldType;
            res.kind = is_floating_point<FieldType> ? CompiledConversionType::Kind::Float : CompiledConversionType::Kind::Integer;
            res.is_unsigned = is_unsigned_v<FieldType>;
            res.size = sizeof(FieldType);
        }
        else if constexpr (IsDataTypeDecimal<DataType>)
        {
            res.kind = CompiledConversionType::Kind::Decimal;
            res.size = sizeof(NativeType<typename DataType::FieldType>);
        }
        return true;
    });
    return res;
}

/// The decimals of the list of `castType`.
static bool castDecimalType(const IDataType * type, auto && f)
{
    return castTypeToEither<DataTypeDecimal32, DataTypeDecimal64, DataTypeDecimal128, DataTypeDecimal256>(
        type, std::forward<decltype(f)>(f));
}

/// Whether a numeric conversion `from` -> `to` can be JIT-compiled. Compiled code cannot raise, so only
/// conversions whose interpreted form has no range check are compilable: number to number, which wraps
/// interpreted too; `Decimal` to float, or to a signed integer at least as wide as its storage (the
/// `convertToImpl` arms that never throw); and any source to `Bool`, a raw comparison with zero. A
/// `Decimal` destination range-checks `value * 10^scale`; `fptosi` / `fptoui` are undefined out of range.
static bool isCompilableNumericConversion(const IDataType * from, const IDataType * to)
{
    auto from_type = getCompiledConversionType(from);
    auto to_type = getCompiledConversionType(to);

    if (from_type.isNumber() && to_type.isNumber())
    {
        if (from_type.kind == CompiledConversionType::Kind::Float && to_type.kind != CompiledConversionType::Kind::Float)
            return isBool(to->getPtr());
        return true;
    }

    if (from_type.kind == CompiledConversionType::Kind::Decimal && to_type.isNumber())
    {
        if (isBool(to->getPtr()))
            return true;
        if (to_type.kind == CompiledConversionType::Kind::Float)
            return true;
        return !to_type.is_unsigned && to_type.size >= from_type.size;
    }

    return false;
}

bool convertIsCompilableImpl(const DataTypes & types, const DataTypePtr & result_type)
{
    if (types.empty())
        return false;

    if (!canBeNativeType(types[0]) || !canBeNativeType(result_type))
        return false;

    return isCompilableNumericConversion(types[0].get(), result_type.get());
}

static llvm::Value * compileNumberToDecimal(
    llvm::IRBuilderBase & builder, const DataTypePtr & from_type, llvm::Value * from_value, const DataTypePtr & to_type, bool from_float)
{
    llvm::Value * result = nullptr;
    castDecimalType(to_type.get(), [&](const auto & decimal_type)
    {
        using DecimalFieldType = typename std::decay_t<decltype(decimal_type)>::FieldType;

        auto scale = decimal_type.getScale();
        auto multiplier = DecimalUtils::scaleMultiplier<NativeType<DecimalFieldType>>(scale);
        if (from_float)
        {
            auto * from_native_type = from_value->getType();
            result = builder.CreateFMul(from_value, llvm::ConstantFP::get(from_native_type, static_cast<double>(multiplier)));
            result = nativeCast(builder, from_type, result, to_type);
        }
        else
        {
            auto * converted_value = nativeCast(builder, from_type, from_value, to_type);
            auto * multiplier_value = getNativeValue(builder, to_type, DecimalFieldType(multiplier));
            result = builder.CreateMul(converted_value, multiplier_value);
        }
        return true;
    });
    return result;
}

static llvm::Value * compileDecimalToNumber(
    llvm::IRBuilderBase & builder, const DataTypePtr & from_type, llvm::Value * from_value, const DataTypePtr & to_type, bool to_float)
{
    llvm::Value * result = nullptr;
    castDecimalType(from_type.get(), [&](const auto & decimal_type)
    {
        using NativeDecimalType = NativeType<typename std::decay_t<decltype(decimal_type)>::FieldType>;

        auto scale = decimal_type.getScale();
        auto divider = DecimalUtils::scaleMultiplier<NativeDecimalType>(scale);
        if (to_float)
        {
            DataTypePtr double_type = make_intrusive<DataTypeFloat64>();
            auto * double_value = nativeCast(builder, from_type, from_value, double_type);
            auto * d = llvm::ConstantFP::get(builder.getDoubleTy(), static_cast<double>(divider));
            result = nativeCast(builder, double_type, builder.CreateFDiv(double_value, d), to_type);
        }
        else
        {
            llvm::Value * d = nullptr;
            auto * from_native_type = from_value->getType();
            if constexpr (std::is_integral_v<NativeDecimalType>)
                d = llvm::ConstantInt::get(from_native_type, static_cast<uint64_t>(divider), true);
            else
            {
                llvm::APInt v(from_native_type->getIntegerBitWidth(), divider.items);
                d = llvm::ConstantInt::get(from_native_type, v);
            }

            auto * whole_part = builder.CreateSDiv(from_value, d);
            result = nativeCast(builder, from_type, whole_part, to_type);
        }
        return true;
    });
    return result;
}

/// The code of the conversion of `from_value` of `from_type` to `to_type`, with `to_is_bool` if the result is `Bool`.
/// Returns nullptr if it is not a conversion between the numbers and the decimals, or it is from a decimal to a decimal.
static llvm::Value * compileNumericConversion(
    llvm::IRBuilderBase & builder, const DataTypePtr & from_type, llvm::Value * from_value, const DataTypePtr & to_type, bool to_is_bool)
{
    auto from = getCompiledConversionType(from_type.get());
    auto to = getCompiledConversionType(to_type.get());

    if (from.kind == CompiledConversionType::Kind::Other || to.kind == CompiledConversionType::Kind::Other)
        return nullptr;

    if (to_is_bool)
    {
        /// nativeBoolCast returns i1, but Bool (UInt8) needs i8
        auto * bool_value = nativeBoolCast(builder, from_type, from_value);
        return builder.CreateZExt(bool_value, builder.getInt8Ty());
    }

    if (from.isNumber() && to.isNumber())
        return nativeCast(builder, from_type, from_value, to_type);

    if (from.isNumber() && to.kind == CompiledConversionType::Kind::Decimal)
    {
        /// Interpreted, this conversion range-checks `value * 10^scale`; the lowerings below do not.
        chassert(false, "Number to Decimal must not be JIT-compiled");
        return compileNumberToDecimal(builder, from_type, from_value, to_type, from.kind == CompiledConversionType::Kind::Float);
    }

    if (from.kind == CompiledConversionType::Kind::Decimal && to.isNumber())
        return compileDecimalToNumber(builder, from_type, from_value, to_type, to.kind == CompiledConversionType::Kind::Float);

    return nullptr;
}

llvm::Value * convertCompileImpl(llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr & result_type)
{
    return compileNumericConversion(builder, arguments[0].type, arguments[0].value, result_type, isBool(result_type));
}


bool FunctionCast::isCompilable() const
{
    if (getName() != "CAST" || argument_types.size() != 2)
        return false;

    const auto & input_type = argument_types[0];
    const auto & result_type = getResultType();

    /// Converting a NULL to a non-Nullable type raises CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
    /// and a compiled expression produces a value with no way to raise.
    if (isNullableOrLowCardinalityNullable(input_type) && !isNullableOrLowCardinalityNullable(result_type))
        return false;

    auto denull_input_type = removeNullable(input_type);
    auto denull_result_type = removeNullable(result_type);
    if (!canBeNativeType(denull_input_type) || !canBeNativeType(denull_result_type))
        return false;

    return isCompilableNumericConversion(denull_input_type.get(), denull_result_type.get());
}

llvm::Value * FunctionCast::compile(llvm::IRBuilderBase & builder, const ValuesWithType & arguments) const
{
    const auto & input_type = arguments[0].type;
    const auto & result_type = getResultType();

    llvm::Value * input_value = arguments[0].value;
    llvm::Value * input_isnull = nullptr;
    if (input_type->isNullable())
    {
        input_isnull = builder.CreateExtractValue(input_value, {1});
        input_value = builder.CreateExtractValue(input_value, {0});
    }

    auto denull_input_type = removeNullable(input_type);
    auto denull_result_type = removeNullable(result_type);

    llvm::Value * result_value = compileNumericConversion(
        builder, denull_input_type, input_value, denull_result_type,
        isBool(denull_result_type) || isSimpleAggregateFunctionOfBool(*denull_result_type));

        if (!result_value)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot compile CAST function for types {} -> {}",
                input_type->getName(),
                result_type->getName());

        if (result_type->isNullable())
        {
            llvm::Value * result_isnull = input_isnull ? input_isnull : llvm::ConstantInt::get(builder.getInt1Ty(), 0);
            auto * nullable_structure_type = toNativeType(builder, result_type);
            llvm::Value * nullable_structure_value = llvm::Constant::getNullValue(nullable_structure_type);
            nullable_structure_value = builder.CreateInsertValue(nullable_structure_value, result_value, {0});
            return builder.CreateInsertValue(nullable_structure_value, result_isnull, {1});
        }
        else
        {
            return result_value;
        }
}

}
#endif

}
