#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/normalizeDivision.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/convertColumnToType.h>
#include <Core/ConstantValue.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/TokenIterator.h>
#include <Processors/Formats/Impl/ValuesBlockInputFormat.h>
#include <Formats/FormatFactory.h>
#include <Formats/EscapingRuleUtils.h>
#include <Formats/ParseError.h>
#include <Core/Block.h>
#include <base/find_symbols.h>
#include <Common/typeid_cast.h>
#include <Common/checkStackSize.h>
#include <Common/CurrentThread.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/LiteralTokenInfo.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/ReadBufferFromString.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SYNTAX_ERROR;
    extern const int TYPE_MISMATCH;
    extern const int SUPPORT_IS_DISABLED;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int DECIMAL_OVERFLOW;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
}


ValuesBlockInputFormat::ValuesBlockInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const RowInputFormatParams & params_,
    const FormatSettings & format_settings_)
    : ValuesBlockInputFormat(std::make_unique<PeekableReadBuffer>(in_), std::move(header_), params_, format_settings_)
{
}

ValuesBlockInputFormat::ValuesBlockInputFormat(
    std::unique_ptr<PeekableReadBuffer> buf_,
    SharedHeader header_,
    const RowInputFormatParams & params_,
    const FormatSettings & format_settings_)
    : IInputFormat(header_, buf_.get()), buf(std::move(buf_)),
        params(params_), format_settings(format_settings_), num_columns(header_->columns()),
        parser_type_for_column(num_columns, ParserType::Streaming),
        attempts_to_deduce_template(num_columns), attempts_to_deduce_template_cached(num_columns),
        rows_parsed_using_template(num_columns), keep_template_for_next_input(num_columns), templates(num_columns),
        types(header_->getDataTypes()), serializations(header_->getSerializations())
    , block_missing_values(getPort().getHeader().columns())
{
    null_as_default_for_column.resize(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        null_as_default_for_column[i] = format_settings.null_as_default && !isNullableOrLowCardinalityNullable(types[i]);
}

/// Can be used in fileSegmentationEngine for parallel parsing of Values
bool ValuesBlockInputFormat::skipToNextRow(ReadBuffer * buf, size_t min_chunk_bytes, int balance)
{
    skipWhitespaceIfAny(*buf);
    if (buf->eof() || *buf->position() == ';')
        return false;
    bool quoted = false;

    size_t chunk_begin_buf_count = buf->count();
    while (!buf->eof() && (balance || buf->count() - chunk_begin_buf_count < min_chunk_bytes))
    {
        buf->position() = find_first_symbols<'\\', '\'', ')', '('>(buf->position(), buf->buffer().end());
        if (buf->position() == buf->buffer().end())
            continue;
        if (*buf->position() == '\\')
        {
            ++buf->position();
            if (!buf->eof())
                ++buf->position();
        }
        else if (*buf->position() == '\'')
        {
            quoted ^= true;
            ++buf->position();
        }
        else if (*buf->position() == ')')
        {
            ++buf->position();
            if (!quoted)
                --balance;
        }
        else if (*buf->position() == '(')
        {
            ++buf->position();
            if (!quoted)
                ++balance;
        }
    }

    if (!buf->eof() && *buf->position() == ',')
        ++buf->position();
    return true;
}

Chunk ValuesBlockInputFormat::read()
{
    if (total_rows == 0)
        readPrefix();

    const Block & header = getPort().getHeader();
    MutableColumns columns = header.cloneEmptyColumns();
    block_missing_values.clear();
    size_t chunk_start = getDataOffsetMaybeCompressed(*buf);

    size_t rows_in_block = 0;
    for (; rows_in_block < params.max_block_size_rows; ++rows_in_block)
    {
        /// A loop of its own, so it needs its own checkpoint; see `CANCELLATION_CHECK_PERIOD_ROWS`
        /// and the equivalent one in `IRowInputFormat::read`.
        if (rows_in_block != 0 && rows_in_block % CANCELLATION_CHECK_PERIOD_ROWS == 0)
            CurrentThread::checkIfNotCancelled();

        try
        {
            skipWhitespaceAndSQLComments(*buf);
            if (buf->eof() || *buf->position() == ';')
                break;
            if (need_only_count)
                skipToNextRow(buf.get(), 1, 0);
            else
                readRow(columns, rows_in_block);
        }
        catch (Exception & e)
        {
            if (isParseError(e.code()))
                e.addMessage(" at row " + std::to_string(total_rows));
            throw;
        }
    }

    approx_bytes_read_for_chunk = getDataOffsetMaybeCompressed(*buf) - chunk_start;

    if (need_only_count)
    {
        if (!rows_in_block)
        {
            readSuffix();
            return {};
        }

        total_rows += rows_in_block;
        return getChunkForCount(rows_in_block);
    }

    /// Evaluate expressions, which were parsed using templates, if any
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (!templates[i] || !templates[i]->rowsCount())
            continue;

        const auto & expected_type = header.getByPosition(i).type;
        if (columns[i]->empty())
            columns[i] = IColumn::mutate(templates[i]->evaluateAll(block_missing_values, i, expected_type));
        else
        {
            ColumnPtr evaluated = templates[i]->evaluateAll(block_missing_values, i, expected_type, columns[i]->size());
            columns[i]->insertRangeFrom(*evaluated, 0, evaluated->size());
        }
    }

    if (columns.empty() || columns[0]->empty())
    {
        readSuffix();
        return {};
    }

    for (const auto & column : columns)
        column->finalize();

    size_t rows = columns[0]->size();
    return Chunk{std::move(columns), rows};
}

/// We need continuous memory containing the expression to use Lexer
/// Note that this is both reading and tokenizing until the end of the row
/// This is doing unnecessary work if the rest of the columns can be read with tryReadValue (which doesn't require tokens)
/// and it's more efficient if they don't (as everything is already tokenized)
void ValuesBlockInputFormat::readUntilTheEndOfRowAndReTokenize(size_t current_column_idx)
{
    if (tokens && token_iterator &&
        /// Make sure the underlying memory hasn't changed because of next() calls in the buffer
        ((*token_iterator)->begin >= buf->buffer().begin() && (*token_iterator)->begin <= buf->buffer().end()))
    {
        while ((*token_iterator)->begin < buf->position() && !(*token_iterator)->isError() && !(*token_iterator)->isEnd())
            ++(*token_iterator);

        if (!(*token_iterator)->isError() && !(*token_iterator)->isEnd())
            return;
    }

    skipToNextRow(buf.get(), 0, 1);
    buf->makeContinuousMemoryFromCheckpointToPos();
    auto * row_end = buf->position();
    buf->rollbackToCheckpoint();
    tokens.emplace(buf->position(), row_end);
    token_iterator.emplace(
        *tokens,
        static_cast<unsigned>(context->getSettingsRef()[Setting::max_parser_depth]),
        static_cast<unsigned>(context->getSettingsRef()[Setting::max_parser_backtracks]));
    auto const & first = (*token_iterator).get();
    if (first.isError() || first.isEnd())
    {
        const Block & header = getPort().getHeader();
        const IDataType & type = *header.getByPosition(current_column_idx).type;
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Cannot parse expression of type {} here: {}",
            type.getName(),
            std::string_view(buf->position(), std::min(SHOW_CHARS_ON_SYNTAX_ERROR, buf->buffer().end() - buf->position())));
    }
}

void ValuesBlockInputFormat::readRow(MutableColumns & columns, size_t row_num)
{
    tokens.reset();
    token_iterator.reset();
    assertChar('(', *buf);

    for (size_t column_idx = 0; column_idx < num_columns; ++column_idx)
    {
        skipWhitespaceIfAny(*buf);
        PeekableReadBufferCheckpoint checkpoint{*buf};
        bool read = false;

        /// Parse value using fast streaming parser for literals and slow SQL parser for expressions.
        /// If there is SQL expression in some row, template of this expression will be deduced,
        /// so it makes possible to parse the following rows much faster
        /// if expressions in the following rows have the same structure
        if (parser_type_for_column[column_idx] == ParserType::Streaming)
            read = tryReadValue(*columns[column_idx], column_idx);
        else if (parser_type_for_column[column_idx] == ParserType::BatchTemplate)
            read = tryParseExpressionUsingTemplate(columns[column_idx], column_idx);
        else
            read = parseExpression(*columns[column_idx], column_idx);

        if (!read)
            block_missing_values.setBit(column_idx, row_num);
        /// If read is true, value still may be missing. Bit mask for these values will be copied from ConstantExpressionTemplate later.
    }

    skipWhitespaceIfAny(*buf);
    if (!buf->eof() && *buf->position() == ',')
        ++buf->position();

    ++total_rows;
}

bool ValuesBlockInputFormat::tryParseExpressionUsingTemplate(MutableColumnPtr & column, size_t column_idx)
{
    readUntilTheEndOfRowAndReTokenize(column_idx);
    IParser::Pos start = *token_iterator;

    /// In the first row of an input the template can only be one that `resetParser` kept from the previous input.
    const bool kept_from_previous_input = total_rows == 0;

    /// Try to parse expression using template if one was successfully deduced while parsing the first row
    const auto & settings = context->getSettingsRef();
    bool parsed = false;
    if (!kept_from_previous_input || templates_cache.contains(*templates[column_idx]))
    {
        try
        {
            Exception::SuppressErrorCodesScope suppress_error_codes;
            parsed = templates[column_idx]->parseExpression(
                *buf, *token_iterator, format_settings, settings, /*match_fresh_deduction=*/ kept_from_previous_input);
        }
        catch (Exception & e)
        {
            e.recordToSystemErrors();
            throw;
        }
    }
    if (parsed)
    {
        if (kept_from_previous_input)
            ++attempts_to_deduce_template_cached[column_idx];
        ++rows_parsed_using_template[column_idx];
        return true;
    }

    const auto & header = getPort().getHeader();
    const auto & expected_type = header.getByPosition(column_idx).type;

    /// Expression in the current row is not match template deduced on the first row.
    /// Evaluate expressions, which were parsed using this template.
    if (column->empty())
        column = IColumn::mutate(templates[column_idx]->evaluateAll(block_missing_values, column_idx, expected_type));
    else
    {
        ColumnPtr evaluated = templates[column_idx]->evaluateAll(block_missing_values, column_idx, expected_type, column->size());
        column->insertRangeFrom(*evaluated, 0, evaluated->size());
    }
    /// Do not use this template anymore
    templates[column_idx].reset();
    buf->rollbackToCheckpoint();
    token_iterator = start;

    if (kept_from_previous_input)
    {
        parser_type_for_column[column_idx] = ParserType::Streaming;
        return tryReadValue(*column, column_idx);
    }

    /// It will deduce new template or fallback to slow SQL parser
    return parseExpression(*column, column_idx);
}

bool ValuesBlockInputFormat::tryReadValue(IColumn & column, size_t column_idx)
{
    bool rollback_on_exception = false;
    try
    {
        Exception::SuppressErrorCodesScope suppress_error_codes;
        bool read = true;
        const auto & type = types[column_idx];
        if (checkStringByFirstCharacterAndAssertTheRestCaseInsensitive("DEFAULT", *buf))
        {
            if (type->isDefaultInsertTrivial())
                column.insertDefault();
            else
                type->insertDefaultInto(column);
            read = false;
        }
        else
        {
            const auto & serialization = serializations[column_idx];
            if (null_as_default_for_column[column_idx])
                read = SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(column, *buf, format_settings, serialization, type.get());
            else
                serialization->deserializeTextQuoted(column, *buf, format_settings);
        }

        rollback_on_exception = true;

        assertDelimiterAfterValue(column_idx);
        return read;
    }
    catch (Exception & e)
    {
        /// Do not consider decimal overflow as parse error to avoid attempts to parse it as expression with float literal.
        /// The same goes for a `DateTime64` that is out of range (`DECIMAL_OVERFLOW`): as an expression,
        /// an out-of-range number would be stored saturated instead of being rejected.
        bool decimal_overflow = e.code() == ErrorCodes::ARGUMENT_OUT_OF_BOUND || e.code() == ErrorCodes::DECIMAL_OVERFLOW;
        /// A throwing read cancels its buffer for good, and the recovery below reads it again.
        if (!isParseError(e.code()) || decimal_overflow || buf->isCanceled())
        {
            e.recordToSystemErrors();
            throw;
        }
        if (rollback_on_exception)
            column.popBack(1);

        buf->rollbackToCheckpoint();

        /// We might hit something like ('{\'key1\':1, \'key2\':10}') which is valid, but escaped text
        /// for Map/Array/Tuple. Try reading it here rather than falling back to the more expensive
        /// expression parser.
        if (!buf->eof() && *buf->position() == '\'')
        {
            WhichDataType which(removeNullable(removeLowCardinality(types[column_idx])));
            if (which.isMap() || which.isArray() || which.isTuple())
            {
                String string_value;
                const bool parsed_string = tryReadQuotedStringWithSQLStyle(string_value, *buf)
                    && checkDelimiterAfterValue(column_idx);

                if (parsed_string)
                {
                    ReadBufferFromString in_buffer(string_value);
                    if (serializations[column_idx]->tryDeserializeWholeText(column, in_buffer, format_settings))
                        return true;
                }

                /// Deserialization failed or delimiter not found after the string
                /// Rollback and let the SQL parser handle it.
                buf->rollbackToCheckpoint();
            }
        }

        /// Switch to SQL parser and don't try to use streaming parser for complex expressions
        /// Note: Throwing exceptions for each expression may be very slow because of stacktraces
        return parseExpression(column, column_idx);
    }
}

namespace
{
    /// Replaces the NULL elements of a composite value that cannot be stored in its target type with the default value,
    /// for `input_format_null_as_default`.
    void tryToReplaceNullFieldsInComplexTypesWithDefaultValues(Field & value, const IDataType & data_type)
    {
        checkStackSize();

        WhichDataType type(data_type);

        if (type.isTuple() && value.getType() == Field::Types::Tuple)
        {
            const DataTypeTuple & type_tuple = static_cast<const DataTypeTuple &>(data_type);

            Tuple & tuple_value = value.safeGet<Tuple>();

            size_t src_tuple_size = tuple_value.size();
            size_t dst_tuple_size = type_tuple.getElements().size();

            if (src_tuple_size != dst_tuple_size)
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "Bad size of tuple in IN or VALUES section. Expected size: {}, actual size: {}",
                    dst_tuple_size, src_tuple_size);

            for (size_t i = 0; i < src_tuple_size; ++i)
            {
                const auto & element_type = *(type_tuple.getElements()[i]);

                if (tuple_value[i].isNull() && !element_type.isNullable())
                    tuple_value[i] = element_type.getDefault();

                tryToReplaceNullFieldsInComplexTypesWithDefaultValues(tuple_value[i], element_type);
            }
        }
        else if (type.isArray() && value.getType() == Field::Types::Array)
        {
            const DataTypeArray & type_array = static_cast<const DataTypeArray &>(data_type);
            const auto & element_type = *(type_array.getNestedType());

            if (element_type.isNullable())
                return;

            for (auto & element : value.safeGet<Array>())
            {
                if (element.isNull())
                    element = element_type.getDefault();

                tryToReplaceNullFieldsInComplexTypesWithDefaultValues(element, element_type);
            }
        }
        else if (type.isMap() && value.getType() == Field::Types::Map)
        {
            const DataTypeMap & type_map = static_cast<const DataTypeMap &>(data_type);

            const auto & key_type = *type_map.getKeyType();
            const auto & value_type = *type_map.getValueType();

            for (auto & entry : value.safeGet<Map>())
            {
                auto & map_entry = entry.safeGet<Tuple>();

                auto & entry_key = map_entry[0];
                auto & entry_value = map_entry[1];

                if (entry_key.isNull() && !key_type.isNullable())
                    entry_key = key_type.getDefault();

                tryToReplaceNullFieldsInComplexTypesWithDefaultValues(entry_key, key_type);

                if (entry_value.isNull() && !value_type.isNullable())
                    entry_value = value_type.getDefault();

                tryToReplaceNullFieldsInComplexTypesWithDefaultValues(entry_value, value_type);
            }
        }
    }

    /// Converts `value` (the evaluated expression, possibly with `NULL` members replaced with defaults
    /// by `tryToReplaceNullFieldsInComplexTypesWithDefaultValues`) to `to`. A member that was not replaced
    /// is converted from its source column (row 0 of the size-1 `column` of type `from`), because a `Field`
    /// read from the column loses the alternatives of `Variant` / `Dynamic` and the types of the paths of
    /// `JSON`, so it is not rendered to `String` as `CAST` renders it. The composite is assembled the same
    /// way `convertFieldToType` assembles it: an unconvertible element makes the whole value `NULL`.
    Field convertExpressionValueToType(
        const IColumn & column,
        const DataTypePtr & from,
        const Field & value,
        const DataTypePtr & to,
        const FormatSettings & format_settings)
    {
        checkStackSize();

        if (value == column[0])
        {
            ColumnPtr converted = convertColumnToTypeOrNull(
                column, from, to, format_settings, /*strict=*/false, /*convert_inexact_floats=*/true);
            return converted ? (*converted)[0] : Field(Null());
        }

        /// A composite may be held in a carrier: a non-`NULL` `Nullable(Tuple(...))`, or a `Dynamic` / `Variant`
        /// whose active alternative is a composite. Unwrap the carrier together with its column, so that the
        /// members of the composite that were not replaced are still converted from their source columns.
        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column))
        {
            if (!column_nullable->isNullAt(0))
                return convertExpressionValueToType(
                    column_nullable->getNestedColumn(), removeNullable(from), value, to, format_settings);
        }
        else if (typeid_cast<const ColumnVariant *>(&column) || typeid_cast<const ColumnDynamic *>(&column))
        {
            const ActiveAlternative alternative = resolveActiveAlternative(column, from, 0);
            if (alternative.column != &column)
            {
                ColumnPtr nested = alternative.column->cut(alternative.row, 1);
                return convertExpressionValueToType(*nested, alternative.type, value, to, format_settings);
            }
        }

        const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to.get());
        const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.get());
        const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column);
        if (to_tuple && from_tuple && column_tuple && value.getType() == Field::Types::Tuple
            && to_tuple->getElements().size() == from_tuple->getElements().size()
            && value.safeGet<Tuple>().size() == from_tuple->getElements().size())
        {
            const auto & src_tuple = value.safeGet<Tuple>();
            Tuple res(src_tuple.size());
            bool have_unconvertible_element = false;
            for (size_t i = 0; i < src_tuple.size(); ++i)
            {
                const auto & element_type = to_tuple->getElements()[i];
                res[i] = convertExpressionValueToType(
                    column_tuple->getColumn(i), from_tuple->getElements()[i], src_tuple[i], element_type, format_settings);
                if (res[i].isNull() && !canContainNull(*element_type))
                    have_unconvertible_element = true;
            }
            return have_unconvertible_element ? Field(Null()) : Field(res);
        }

        const auto * to_array = typeid_cast<const DataTypeArray *>(to.get());
        const auto * from_array = typeid_cast<const DataTypeArray *>(from.get());
        const auto * column_array = typeid_cast<const ColumnArray *>(&column);
        if (to_array && from_array && column_array && value.getType() == Field::Types::Array
            && value.safeGet<Array>().size() == column_array->getOffsets()[0])
        {
            const auto & src_array = value.safeGet<Array>();
            const auto & element_type = to_array->getNestedType();
            Array res(src_array.size());
            bool have_unconvertible_element = false;
            for (size_t i = 0; i < src_array.size(); ++i)
            {
                ColumnPtr element = column_array->getData().cut(i, 1);
                res[i] = convertExpressionValueToType(*element, from_array->getNestedType(), src_array[i], element_type, format_settings);
                if (res[i].isNull() && !canContainNull(*element_type))
                    have_unconvertible_element = true;
            }
            return have_unconvertible_element ? Field(Null()) : Field(res);
        }

        const auto * to_map = typeid_cast<const DataTypeMap *>(to.get());
        const auto * from_map = typeid_cast<const DataTypeMap *>(from.get());
        const auto * column_map = typeid_cast<const ColumnMap *>(&column);
        if (to_map && from_map && column_map && value.getType() == Field::Types::Map
            && value.safeGet<Map>().size() == column_map->getNestedColumn().getOffsets()[0])
        {
            const auto & src_map = value.safeGet<Map>();
            const auto & keys = column_map->getNestedData().getColumn(0);
            const auto & values = column_map->getNestedData().getColumn(1);
            Map res(src_map.size());
            bool have_unconvertible_element = false;
            for (size_t i = 0; i < src_map.size(); ++i)
            {
                const auto & src_entry = src_map[i].safeGet<Tuple>();
                Tuple entry(2);
                entry[0] = convertExpressionValueToType(*keys.cut(i, 1), from_map->getKeyType(), src_entry[0], to_map->getKeyType(), format_settings);
                if (entry[0].isNull() && !canContainNull(*to_map->getKeyType()))
                    have_unconvertible_element = true;
                entry[1] = convertExpressionValueToType(*values.cut(i, 1), from_map->getValueType(), src_entry[1], to_map->getValueType(), format_settings);
                if (entry[1].isNull() && !canContainNull(*to_map->getValueType()))
                    have_unconvertible_element = true;
                res[i] = std::move(entry);
            }
            return have_unconvertible_element ? Field(Null()) : Field(res);
        }

        /// The member was replaced with a default, so its column no longer holds it. The default is that of
        /// the destination type (see `tryToReplaceNullFieldsInComplexTypesWithDefaultValues`), so it must not be
        /// interpreted as a value of the source type: a `DateTime64` default is not a `Date` day number.
        if (column[0].isNull() && !value.isNull())
            return value;
        return convertFieldToType(value, *to, from.get(), format_settings, /*strict=*/false, /*convert_inexact_floats=*/true);
    }

    /// The same as `convertExpressionValueToType`, but for a destination type with dynamic structure (`Dynamic`,
    /// `JSON`, or a composite containing them): a `Field` cannot be inserted into such a column without losing its
    /// type, so the value is assembled as a size-1 column of type `to`. A member that was not replaced with a
    /// default is cast from its source column, so neither the type it carries into a `Dynamic` member nor its
    /// rendering into a `String` member depends on the `Field` read from the column.
    /// `castColumn` builds its cast without a context, i.e. with the default `FormatSettings`, so a `String` member it
    /// renders (`true` as `true` regardless of `bool_true_representation`) would not agree with `CAST` in the query.
    ColumnPtr castColumnWithQuerySettings(const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to, const ContextPtr & context)
    {
        /// Not `equals`: it ignores custom names, so `Tuple(UInt8, Dynamic)` equals `Tuple(Bool, Dynamic)`,
        /// and returning the column as is would keep a `UInt8` value 2 that the cast normalizes into `Bool` 1.
        if (from->getName() == to->getName())
            return column->convertToFullColumnIfConst();

        ColumnsWithTypeAndName arguments
        {
            {column, from, ""},
            {DataTypeString().createColumnConst(column->size(), to->getName()), make_intrusive<DataTypeString>(), ""},
        };
        FunctionBasePtr cast = createInternalCast(arguments[0], to, CastType::nonAccurate, {}, context);
        return cast->execute(arguments, to, column->size(), /*dry_run=*/false)->convertToFullColumnIfConst();
    }

    ColumnPtr convertExpressionValueToColumn(
        const IColumn & column,
        const DataTypePtr & from,
        const Field & value,
        const DataTypePtr & to,
        const FormatSettings & format_settings,
        const ContextPtr & context)
    {
        checkStackSize();

        if (!to->hasDynamicStructure())
        {
            auto res = to->createColumn();
            res->insert(convertExpressionValueToType(column, from, value, to, format_settings));
            return res;
        }

        if (value == column[0])
            return castColumnWithQuerySettings(column.getPtr(), from, to, context);

        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column))
        {
            if (!column_nullable->isNullAt(0))
                return convertExpressionValueToColumn(
                    column_nullable->getNestedColumn(), removeNullable(from), value, to, format_settings, context);
        }
        else if (typeid_cast<const ColumnVariant *>(&column) || typeid_cast<const ColumnDynamic *>(&column))
        {
            const ActiveAlternative alternative = resolveActiveAlternative(column, from, 0);
            if (alternative.column != &column)
            {
                ColumnPtr nested = alternative.column->cut(alternative.row, 1);
                return convertExpressionValueToColumn(*nested, alternative.type, value, to, format_settings, context);
            }
        }

        const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to.get());
        const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.get());
        const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column);
        if (to_tuple && from_tuple && column_tuple && value.getType() == Field::Types::Tuple
            && !to_tuple->getElements().empty()
            && to_tuple->getElements().size() == from_tuple->getElements().size()
            && value.safeGet<Tuple>().size() == from_tuple->getElements().size())
        {
            const auto & src_tuple = value.safeGet<Tuple>();
            Columns elements(src_tuple.size());
            for (size_t i = 0; i < src_tuple.size(); ++i)
                elements[i] = convertExpressionValueToColumn(
                    column_tuple->getColumn(i), from_tuple->getElements()[i], src_tuple[i], to_tuple->getElements()[i], format_settings, context);
            return ColumnTuple::create(elements);
        }

        const auto * to_array = typeid_cast<const DataTypeArray *>(to.get());
        const auto * from_array = typeid_cast<const DataTypeArray *>(from.get());
        const auto * column_array = typeid_cast<const ColumnArray *>(&column);
        if (to_array && from_array && column_array && value.getType() == Field::Types::Array
            && value.safeGet<Array>().size() == column_array->getOffsets()[0])
        {
            const auto & src_array = value.safeGet<Array>();
            auto data = to_array->getNestedType()->createColumn();
            for (size_t i = 0; i < src_array.size(); ++i)
            {
                ColumnPtr element = column_array->getData().cut(i, 1);
                data->insertFrom(
                    *convertExpressionValueToColumn(*element, from_array->getNestedType(), src_array[i], to_array->getNestedType(), format_settings, context),
                    0);
            }
            return ColumnArray::create(std::move(data), ColumnArray::ColumnOffsets::create(1, src_array.size()));
        }

        const auto * to_map = typeid_cast<const DataTypeMap *>(to.get());
        const auto * from_map = typeid_cast<const DataTypeMap *>(from.get());
        const auto * column_map = typeid_cast<const ColumnMap *>(&column);
        if (to_map && from_map && column_map && value.getType() == Field::Types::Map
            && value.safeGet<Map>().size() == column_map->getNestedColumn().getOffsets()[0])
        {
            const auto & src_map = value.safeGet<Map>();
            const auto & keys = column_map->getNestedData().getColumn(0);
            const auto & values = column_map->getNestedData().getColumn(1);
            auto res_keys = to_map->getKeyType()->createColumn();
            auto res_values = to_map->getValueType()->createColumn();
            for (size_t i = 0; i < src_map.size(); ++i)
            {
                const auto & src_entry = src_map[i].safeGet<Tuple>();
                res_keys->insertFrom(
                    *convertExpressionValueToColumn(*keys.cut(i, 1), from_map->getKeyType(), src_entry[0], to_map->getKeyType(), format_settings, context),
                    0);
                res_values->insertFrom(
                    *convertExpressionValueToColumn(*values.cut(i, 1), from_map->getValueType(), src_entry[1], to_map->getValueType(), format_settings, context),
                    0);
            }
            return ColumnMap::create(std::move(res_keys), std::move(res_values), ColumnArray::ColumnOffsets::create(1, src_map.size()));
        }

        /// The member was replaced with a default of the destination type, see `convertExpressionValueToType`.
        if (column[0].isNull() && !value.isNull())
        {
            auto res = to->createColumn();
            res->insert(value);
            return res;
        }
        ColumnPtr const_column = from->createColumnConst(1, value);
        return castColumnWithQuerySettings(const_column, from, to, context);
    }

    /// Whether `value` is a string that the text of a `Nullable` or `Variant` type reads as NULL, such as 'NULL'.
    bool isNullText(const Field & value)
    {
        if (value.getType() != Field::Types::String)
            return false;
        ReadBufferFromString buf(value.safeGet<String>());
        return SerializationNullable::tryDeserializeNullText(buf) && buf.eof();
    }

    /// Whether the conversion of `source` gave NULL at any depth where `source` is not NULL: the element there does not fit its type.
    /// An element of a `Nullable` type that does not fit becomes NULL inside a value that stays non-NULL. A string read as NULL, such
    /// as 'NULL' for a `Variant` element, is a NULL of the source.
    bool hasNullFromFailedConversion(const Field & source, const Field & converted)
    {
        checkStackSize();

        if (converted.isNull())
            return !source.isNull() && !isNullText(source);

        auto any_element = [](const auto & source_elements, const auto & converted_elements)
        {
            for (size_t i = 0; i < std::min(source_elements.size(), converted_elements.size()); ++i)
                if (hasNullFromFailedConversion(source_elements[i], converted_elements[i]))
                    return true;
            return false;
        };

        if (source.getType() == Field::Types::Array && converted.getType() == Field::Types::Array)
            return any_element(source.safeGet<Array>(), converted.safeGet<Array>());
        if (source.getType() == Field::Types::Tuple && converted.getType() == Field::Types::Tuple)
            return any_element(source.safeGet<Tuple>(), converted.safeGet<Tuple>());
        if (source.getType() == Field::Types::Map && converted.getType() == Field::Types::Map)
            return any_element(source.safeGet<Map>(), converted.safeGet<Map>());
        return false;
    }

    /// Whether a value has a NULL at any depth in a place where its type cannot hold one.
    bool hasNullThatTypeCannotHold(const Field & value, const IDataType & data_type)
    {
        checkStackSize();

        if (value.isNull())
            return !canContainNull(data_type);

        const auto type = removeNullable(removeLowCardinality(data_type.getPtr()));

        if (const auto * type_array = typeid_cast<const DataTypeArray *>(type.get()); type_array && value.getType() == Field::Types::Array)
        {
            const auto & element_type = *type_array->getNestedType();
            return std::ranges::any_of(value.safeGet<Array>(), [&](const Field & element) { return hasNullThatTypeCannotHold(element, element_type); });
        }

        if (const auto * type_tuple = typeid_cast<const DataTypeTuple *>(type.get()); type_tuple && value.getType() == Field::Types::Tuple)
        {
            const auto & tuple = value.safeGet<Tuple>();
            const auto & element_types = type_tuple->getElements();
            for (size_t i = 0; i < std::min(tuple.size(), element_types.size()); ++i)
                if (hasNullThatTypeCannotHold(tuple[i], *element_types[i]))
                    return true;
            return false;
        }

        if (const auto * type_map = typeid_cast<const DataTypeMap *>(type.get()); type_map && value.getType() == Field::Types::Map)
        {
            return std::ranges::any_of(value.safeGet<Map>(), [&](const Field & entry)
            {
                const auto & key_and_value = entry.safeGet<Tuple>();
                return hasNullThatTypeCannotHold(key_and_value[0], *type_map->getKeyType())
                    || hasNullThatTypeCannotHold(key_and_value[1], *type_map->getValueType());
            });
        }

        return false;
    }
}

bool ValuesBlockInputFormat::parseExpression(IColumn & column, size_t column_idx)
{
    const Block & header = getPort().getHeader();
    const IDataType & type = *header.getByPosition(column_idx).type;
    const auto & settings = context->getSettingsRef();

    /// Advance the token iterator until the start of the column expression
    readUntilTheEndOfRowAndReTokenize(column_idx);

    bool expression_parsed = false;
    bool delimiter_found = false;
    bool is_default = false;
    ASTPtr ast;
    std::optional<IParser::Pos> ti_start;
    LiteralTokenMap literal_token_map;

    /// The value of the last column is followed by ')', the others by ','.
    const bool is_last_column = column_idx + 1 == num_columns;

    if (!(*token_iterator)->isError() && !(*token_iterator)->isEnd())
    {
        Expected expected;
        expected.literal_token_map = &literal_token_map;
        /// Keep a copy to the start of the column tokens to use if later if necessary
        ti_start = IParser::Pos(
            *token_iterator, static_cast<unsigned>(settings[Setting::max_parser_depth]), static_cast<unsigned>(settings[Setting::max_parser_backtracks]));

        IParser::Pos after_default = *token_iterator;
        if (ParserKeyword{Keyword::DEFAULT}.ignore(after_default, expected)
            && (after_default->type == TokenType::Comma || after_default->type == TokenType::ClosingRoundBracket))
        {
            *token_iterator = after_default;
            expression_parsed = true;
            is_default = true;
        }
        else
            expression_parsed = parser.parse(*token_iterator, ast, expected);

        /// The delimiter after the value ( ',' or ')' ) is considered part of the expression.
        if (is_last_column)
        {
            /** The value of the last column may be followed by an optional trailing comma before ')' -
              * `checkDelimiterAfterValue` accepts that on the streaming path and
              * `03153_trailing_comma_in_values_list_in_insert` documents it. This path used to accept only
              * ')', so `(1, 2, 3,)` worked while `(1, 2, toDate('2020-01-02') + 1,)` did not, purely
              * because the last value needs the expression parser.
              */
            if ((*token_iterator)->type == TokenType::Comma)
            {
                auto after_comma = *token_iterator;
                ++after_comma;
                if (after_comma->type == TokenType::ClosingRoundBracket)
                {
                    ++(*token_iterator);
                    delimiter_found = true;
                }
            }
            else
                delimiter_found = (*token_iterator)->type == TokenType::ClosingRoundBracket;
        }
        else
            delimiter_found = (*token_iterator)->type == TokenType::Comma;
    }

    const auto text_here = [&]
    {
        return std::string_view(buf->position(), std::min(SHOW_CHARS_ON_SYNTAX_ERROR, buf->buffer().end() - buf->position()));
    };

    if (!expression_parsed)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Cannot parse expression of type {} here: {}",
            type.getName(),
            text_here());

    /** The value itself is fine and only the delimiter after it is missing, which is a different mistake and
      * used to be reported as if the value were at fault: a row with fewer values than the table has columns,
      * `INSERT INTO t (a, b, c) VALUES (1, 2)`, blamed the perfectly valid `2` for not being parseable as the
      * type of `b`. Name the delimiter that is missing and the column it should follow instead.
      */
    if (!delimiter_found)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Expected {} after the value of column {} of type {} here: {}",
            is_last_column ? "')'" : "','",
            backQuote(header.getByPosition(column_idx).name),
            type.getName(),
            text_here());

    ++(*token_iterator);

    if (is_default)
    {
        buf->position() = const_cast<char *>((*token_iterator)->begin);
        type.insertDefaultInto(column);
        parser_type_for_column[column_idx] = ParserType::Streaming;
        return false;
    }

    /** The data may be read with a context that has no user, so that nothing in it is checked against access rights:
      * this is how a streaming table engine consumes on its own and how a dictionary is loaded
      * (see `Context::areExpressionsInInputDataAllowed`).
      * An expression from such data, e.g. a subquery or `dictGet`, would run with unrestricted access on behalf of
      * whoever wrote the data, so only literals are accepted there. A literal is not an expression: it is converted
      * to the type of the column without running anything. The check stands before both ways an expression gets
      * evaluated below (a template and a single evaluation), and neither `input_format_values_interpret_expressions`
      * nor `input_format_values_deduce_templates_of_expressions` lifts it.
      * The error code is one of `isParseError`: the value is broken data, and the engines skip it or report it
      * the way they do with any other record that cannot be parsed.
      */
    if (!context->areExpressionsInInputDataAllowed() && !ast->as<ASTLiteral>())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Cannot parse the value of column {} of type {} here: {}. Only literals are accepted: SQL expressions "
            "are not interpreted in the data read without a user (e.g. consumed by a streaming table engine "
            "or loaded by a dictionary), because no access rights would apply to them",
            backQuote(header.getByPosition(column_idx).name),
            type.getName(),
            text_here());

    if (parser_type_for_column[column_idx] != ParserType::Streaming && dynamic_cast<const ASTLiteral *>(ast.get()))
    {
        /// It's possible that streaming parsing has failed on some row (e.g. because of an exponent
        /// such as `1e3` in an integer column), but it still can parse the following rows
        /// Check if we can use fast streaming parser instead if using templates
        bool rollback_on_exception = false;
        bool ok = false;
        bool read = true;
        try
        {
            Exception::SuppressErrorCodesScope suppress_error_codes;
            const auto & serialization = serializations[column_idx];
            const auto & column_type = types[column_idx];
            if (null_as_default_for_column[column_idx])
                read = SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(column, *buf, format_settings, serialization, column_type.get());
            else
                serialization->deserializeTextQuoted(column, *buf, format_settings);
            rollback_on_exception = true;
            skipWhitespaceIfAny(*buf);
            if (checkDelimiterAfterValue(column_idx))
                ok = true;
        }
        catch (Exception & e)
        {
            /// See `tryReadValue`.
            bool decimal_overflow = e.code() == ErrorCodes::ARGUMENT_OUT_OF_BOUND || e.code() == ErrorCodes::DECIMAL_OVERFLOW;
            if (!isParseError(e.code()) || decimal_overflow)
            {
                e.recordToSystemErrors();
                throw;
            }
        }
        if (ok)
        {
            parser_type_for_column[column_idx] = ParserType::Streaming;
            return read;
        }
        if (rollback_on_exception)
            column.popBack(1);
    }

    normalizeDivision(*ast, context);

    parser_type_for_column[column_idx] = ParserType::SingleExpressionEvaluation;

    /// Try to deduce template of expression and use it to parse the following rows
    if (shouldDeduceNewTemplate(column_idx))
    {
        if (templates[column_idx])
            throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Template for column {} already exists and it was not evaluated yet",
                                std::to_string(column_idx));
        std::exception_ptr exception;
        try
        {
            Exception::SuppressErrorCodesScope suppress_error_codes;
            bool found_in_cache = false;
            const auto & result_type = header.getByPosition(column_idx).type;
            const char * delimiter = (column_idx + 1 == num_columns) ? ")" : ",";
            auto structure = templates_cache.getFromCacheOrConstruct(
                result_type,
                format_settings.null_as_default,
                *ti_start,
                *token_iterator,
                ast,
                literal_token_map,
                context,
                &found_in_cache,
                delimiter);

            LOG_TEST(getLogger("ValuesBlockInputFormat"), "Will use an expression template to parse column {}: {}",
                     column_idx, structure->dumpTemplate());

            templates[column_idx].emplace(structure);
            /// Kept only if a fresh input would deduce the same template: not for a lone literal or inaccurate literal types.
            keep_template_for_next_input[column_idx] = !ast->as<ASTLiteral>() && format_settings.values.accurate_types_of_literals;
            if (found_in_cache)
                ++attempts_to_deduce_template_cached[column_idx];
            else
                ++attempts_to_deduce_template[column_idx];

            buf->rollbackToCheckpoint();
            if (templates[column_idx]->parseExpression(*buf, *ti_start, format_settings, settings))
            {
                ++rows_parsed_using_template[column_idx];
                parser_type_for_column[column_idx] = ParserType::BatchTemplate;
                return true;
            }
        }
        catch (...)
        {
            exception = std::current_exception();
        }
        if (!format_settings.values.interpret_expressions)
        {
            if (exception)
            {
                try
                {
                    std::rethrow_exception(exception);
                }
                catch (Exception & e)
                {
                    e.recordToSystemErrors();
                    throw;
                }
            }
            else
            {
                buf->rollbackToCheckpoint();
                size_t len = const_cast<char *>((*token_iterator)->begin) - buf->position();
                throw Exception(ErrorCodes::SYNTAX_ERROR, "Cannot deduce template of expression: {}", std::string(buf->position(), len));
            }
        }
        /// Continue parsing without template
        templates[column_idx].reset();
    }

    if (!format_settings.values.interpret_expressions)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Interpreting expressions is disabled");

    /// Try to evaluate single expression if other parsers don't work
    buf->position() = const_cast<char *>((*token_iterator)->begin);

    /// Keep the evaluated column: a `Field` read from it loses the alternatives of `Variant` / `Dynamic`
    /// members and the types of the paths of a `JSON` value, so a conversion from the `Field` alone does
    /// not render such a value to `String` as `CAST` does (and as the `values` table function does).
    const ConstantValue expression = evaluateConstantExpressionAsColumn(ast, context);
    const DataTypePtr & expression_type = expression.getType();
    Field expression_value = (*expression.getColumn())[0];

    if (format_settings.null_as_default)
        tryToReplaceNullFieldsInComplexTypesWithDefaultValues(expression_value, type);

    /// This materializes a value into a column (the `INSERT` VALUES expression fallback), so convert
    /// to the nearest representable floating-point value like CAST, consistent with the streaming
    /// literal path and the `values` table function (issue #43144). This is not a pruning/comparison
    /// path, so the lossy float conversion is safe here. See `convert_inexact_floats` in the header.
    const ColumnPtr expression_column = expression.getColumn()->convertToFullColumnIfConst();
    Field value = convertExpressionValueToType(*expression_column, expression_type, expression_value, type.getPtr(), format_settings);

    /// A value of a composite type with an element that does not fit, e.g. a `Map` with a negative value for `UInt64`, is converted to NULL,
    /// or, for an element of a `Nullable` type, gets NULL in place of that element, e.g. `map('a', tuple(-1, 'kept'))` for
    /// `Map(String, Nullable(Tuple(UInt64, String)))`. It is not a NULL value: inserting NULL or the default instead would silently lose the
    /// value, so it is rejected. A NULL element that the type cannot hold is reported as a NULL below (with `input_format_null_as_default` it
    /// is replaced above), but a NULL in a `Nullable` element of the source is valid and stays. A `Variant` converts the value to one of its
    /// types, so an element of a composite one can get NULL the same way; when no type fits, the whole value is NULL, as for a scalar.
    const auto nested_type = removeNullable(removeLowCardinality(type.getPtr()));
    const bool is_composite = isArray(nested_type) || isMap(nested_type) || isTuple(nested_type);
    if ((is_composite || (isVariant(nested_type) && !value.isNull())) && !expression_value.isNull()
        && !hasNullThatTypeCannotHold(expression_value, type) && hasNullFromFailedConversion(expression_value, value))
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Cannot convert value '{}' from {}: it cannot be represented as {}",
                        fieldToString(expression_value), expression_type->getName(), type.getName());

    /// Check that we are indeed allowed to insert a NULL.
    if (value.isNull() && !canContainNull(type))
    {
        if (format_settings.null_as_default)
        {
            type.insertDefaultInto(column);
            return false;
        }
        buf->rollbackToCheckpoint();
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Cannot insert NULL value into a column of type '{}' at: {}",
                        type.getName(), String(buf->position(),
                        std::min(SHOW_CHARS_ON_SYNTAX_ERROR, buf->buffer().end() - buf->position())));
    }

    /// Insert value into the column.
    /// For Dynamic type we cannot just insert Field as we lose information about the data type.
    /// Instead cast the evaluated column to the destination type, member by member where defaults were substituted.
    if (type.hasDynamicStructure())
    {
        ColumnPtr casted_column = convertExpressionValueToColumn(*expression_column, expression_type, expression_value, type.getPtr(), format_settings, context);
        column.insertFrom(*casted_column, 0);
    }
    else
    {
        column.insert(value);
    }
    return true;
}

void ValuesBlockInputFormat::assertDelimiterAfterValue(size_t column_idx)
{
    if (unlikely(!checkDelimiterAfterValue(column_idx)))
        throwAtAssertionFailed((column_idx + 1 == num_columns) ? ")" : ",", *buf);
}

bool ValuesBlockInputFormat::checkDelimiterAfterValue(size_t column_idx)
{
    skipWhitespaceIfAny(*buf);

    if (likely(column_idx + 1 != num_columns))
    {
        return checkChar(',', *buf);
    }

    /// Optional trailing comma.
    if (checkChar(',', *buf))
        skipWhitespaceIfAny(*buf);
    return checkChar(')', *buf);
}

bool ValuesBlockInputFormat::shouldDeduceNewTemplate(size_t column_idx)
{
    if (!format_settings.values.deduce_templates_of_expressions)
        return false;

    /// TODO better heuristic

    /// Using template from cache is approx 2x faster, than evaluating single expression
    /// Construction of new template is approx 1.5x slower, than evaluating single expression
    double attempts_weighted = 1.5 * static_cast<double>(attempts_to_deduce_template[column_idx]) +  0.5 * static_cast<double>(attempts_to_deduce_template_cached[column_idx]);

    constexpr size_t max_attempts = 100;
    if (attempts_weighted < max_attempts)
        return true;

    if (static_cast<double>(rows_parsed_using_template[column_idx]) / attempts_weighted > 1)
    {
        /// Try again
        attempts_to_deduce_template[column_idx] = 0;
        attempts_to_deduce_template_cached[column_idx] = 0;
        rows_parsed_using_template[column_idx] = 0;
        return true;
    }
    return false;
}

void ValuesBlockInputFormat::readPrefix()
{
    /// In this format, BOM at beginning of stream cannot be confused with value, so it is safe to skip it.
    skipBOMIfExists(*buf);
}

void ValuesBlockInputFormat::readSuffix()
{
    if (!buf->eof() && *buf->position() == ';')
    {
        ++buf->position();
        skipWhitespaceIfAny(*buf);
        if (buf->hasUnreadData())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read data after semicolon");
        return;
    }

    if (buf->hasUnreadData() || !buf->eof())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unread data in PeekableReadBuffer will be lost. Most likely it's a bug.");
}

void ValuesBlockInputFormat::resetParser()
{
    for (size_t i = 0; i < num_columns; ++i)
    {
        /// An exception may have left rows in the template that were never evaluated.
        if (got_exception || parser_type_for_column[i] != ParserType::BatchTemplate || !keep_template_for_next_input[i])
        {
            templates[i].reset();
            parser_type_for_column[i] = ParserType::Streaming;
        }
        attempts_to_deduce_template[i] = 0;
        attempts_to_deduce_template_cached[i] = 0;
        rows_parsed_using_template[i] = 0;
    }

    IInputFormat::resetParser();
    total_rows = 0;
}

void ValuesBlockInputFormat::setReadBuffer(ReadBuffer & in_)
{
    buf = std::make_unique<PeekableReadBuffer>(in_);
    IInputFormat::setReadBuffer(*buf);
}

void ValuesBlockInputFormat::resetReadBuffer()
{
    buf.reset();
    IInputFormat::resetReadBuffer();
}

void ValuesBlockInputFormat::setContext(const ContextPtr & context_)
{
    context = Context::createCopy(context_);
}

void ValuesBlockInputFormat::setQueryParameters(const NameToNameMap & parameters)
{
    if (parameters == context->getQueryParameters())
        return;

    auto context_copy = Context::createCopy(context);
    context_copy->setQueryParameters(parameters);
    context = std::move(context_copy);

    // Reset templates when parameters change
    for (size_t i = 0; i < num_columns; ++i)
    {
        templates[i].reset();
        parser_type_for_column[i] = ParserType::Streaming;
    }
}

ValuesSchemaReader::ValuesSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : IRowSchemaReader(buf, format_settings_), buf(in_)
{
}

std::optional<DataTypes> ValuesSchemaReader::readRowAndGetDataTypes()
{
    if (first_row)
    {
        skipBOMIfExists(buf);
        first_row = false;
    }

    skipWhitespaceAndSQLComments(buf);
    if (buf.eof() || end_of_data)
        return {};

    assertChar('(', buf);
    skipWhitespaceIfAny(buf);
    DataTypes data_types;
    String value;
    while (!buf.eof() && *buf.position() != ')')
    {
        if (!data_types.empty())
        {
            assertChar(',', buf);
            skipWhitespaceIfAny(buf);
        }

        readQuotedField(value, buf);
        auto type = tryInferDataTypeByEscapingRule(value, format_settings, FormatSettings::EscapingRule::Quoted);
        data_types.push_back(std::move(type));
        skipWhitespaceIfAny(buf);
    }

    assertChar(')', buf);

    skipWhitespaceIfAny(buf);
    if (!buf.eof() && *buf.position() == ',')
        ++buf.position();

    if (!buf.eof() && *buf.position() == ';')
    {
        ++buf.position();
        end_of_data = true;
    }

    return data_types;
}

void ValuesSchemaReader::transformTypesIfNeeded(DB::DataTypePtr & type, DB::DataTypePtr & new_type)
{
    transformInferredTypesIfNeeded(type, new_type, format_settings);
}

void registerInputFormatValues(FormatFactory & factory);
void registerInputFormatValues(FormatFactory & factory)
{
    factory.registerInputFormat("Values", [](
        ReadBuffer & buf,
        const Block & header,
        const RowInputFormatParams & params,
        const FormatSettings & settings)
    {
        return std::make_shared<ValuesBlockInputFormat>(buf, std::make_unique<const Block>(header), params, settings);
    }, /*supports_reset_parser=*/ true);

    factory.setDocumentation("Values", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

The `Values` format prints every row in brackets. 

- Rows are separated by commas without a comma after the last row. 
- The values inside the brackets are also comma-separated. 
- Numbers are output in a decimal format without quotes. 
- Arrays are output in `[]`.
- Strings, dates, and dates with times are output in quotes. 
- Escaping rules and parsing are similar to the [TabSeparated](/reference/formats/TabSeparated/TabSeparated) format.

During formatting, extra spaces aren't inserted, but during parsing, they are allowed and skipped (except for spaces inside array values, which are not allowed). 
[`NULL`](/reference/syntax) is represented as `NULL`.

The minimum set of characters that you need to escape when passing data in the `Values` format: 
- single quotes
- backslashes

This is the format that is used in `INSERT INTO t VALUES ...`, but you can also use it for formatting query results.

## Example usage {#example-usage}

### Inserting data {#inserting-data}

The `Values` format is what `INSERT` uses, so any `INSERT ... VALUES` statement
is already using it. The `FORMAT Values` clause can be stated explicitly, and the
rows can be supplied from a stream or a file. Each row is a bracketed,
comma-separated tuple, with the tuples themselves separated by commas:

```sql title="Query"
CREATE TABLE t (id UInt32, name String, values Array(UInt32)) ENGINE = Memory;

INSERT INTO t FORMAT Values (1, 'a', [10, 20]), (2, 'b', [30]);

SELECT * FROM t ORDER BY id;
```

```response title="Response"
┌─id─┬─name─┬─values──┐
│  1 │ a    │ [10,20] │
│  2 │ b    │ [30]    │
└────┴──────┴─────────┘
```

### Using expressions on input {#using-expressions}

Unlike most input formats, `Values` can evaluate SQL expressions in each field
rather than only accepting literals. This is controlled by
[`input_format_values_interpret_expressions`](#format-settings) (enabled by
default): when a field cannot be read by the fast streaming parser, ClickHouse
falls back to the SQL parser and interprets the field as an expression.

```sql title="Query"
CREATE TABLE prices (item String, total UInt32) ENGINE = Memory;

INSERT INTO prices FORMAT Values ('apple', 3 * 4), ('pear', length('hello') + 10);

SELECT * FROM prices ORDER BY total;
```

```response title="Response"
┌─item──┬─total─┐
│ apple │    12 │
│ pear  │    15 │
└───────┴───────┘
```

An expression is evaluated with the access rights of the user who runs the query,
the same way as if it were written in the query itself. For example, a subquery in
the data can read only the tables which that user can read.

When the server reads the data, it interprets the expressions only where the access
rights of a user apply to them. Where none apply, only literals are accepted, regardless
of the settings. A value that is not a literal is then a parsing error.

No user's access rights apply, for example, to the data read by:

- a streaming table engine ([Kafka](/reference/engines/table-engines/integrations/kafka),
  [RabbitMQ](/reference/engines/table-engines/integrations/rabbitmq),
  [NATS](/reference/engines/table-engines/integrations/nats),
  [S3Queue](/reference/engines/table-engines/integrations/s3queue),
  [FileLog](/reference/engines/table-engines/special/filelog) and the like) when it
  feeds materialized views;
- the source of a [dictionary](/reference/statements/create/dictionary) (a file, a
  response of an HTTP server, the output of a command);
- a mutation;
- a distributed DDL query that does not run as its initiator (see the server setting
  `distributed_ddl_use_initial_user_and_roles`);
- a startup script without a user;
- a view or another object with `SQL SECURITY NONE`.

`clickhouse-client` and `clickhouse-local` interpret the expressions in the data they
parse themselves, e.g. in an inline `INSERT ... VALUES`.

### Selecting data {#selecting-data}

The `Values` format can also be used to format query results. Numbers are
written without quotes, arrays in `[]`, and strings and dates in single quotes;
single quotes and backslashes inside strings are escaped with a backslash, and
[`NULL`](/reference/syntax) is written as `NULL`:

```sql title="Query"
SELECT 1 AS a, 'O''Reilly' AS b, NULL::Nullable(String) AS c FORMAT Values;
```

```response title="Response"
(1,'O\'Reilly',NULL)
```

## Format settings {#format-settings}

| Setting                                                                                                                                                     | Description                                                                                                                                                                                   | Default |
|-------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------|
| [`input_format_values_interpret_expressions`](/reference/settings/formats/input-format#input_format_values_interpret_expressions)                     | if the field could not be parsed by streaming parser, run SQL parser and try to interpret it as SQL expression.                                                                               | `true`  |
| [`input_format_values_deduce_templates_of_expressions`](/reference/settings/formats/input-format#input_format_values_deduce_templates_of_expressions) | if the field could not be parsed by streaming parser, run SQL parser, deduce template of the SQL expression, try to parse all rows using template and then interpret expression for all rows. | `true`  |
| [`input_format_values_accurate_types_of_literals`](/reference/settings/formats/input-format#input_format_values_accurate_types_of_literals)           | when parsing and interpreting expressions using template, check actual type of literal to avoid possible overflow and precision issues.                                                       | `true`  |
)DOCS_MD"});
}

void registerValuesSchemaReader(FormatFactory & factory);
void registerValuesSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader("Values", [](ReadBuffer & buf, const FormatSettings & settings)
    {
        return std::make_shared<ValuesSchemaReader>(buf, settings);
    });
    factory.registerAdditionalInfoForSchemaCacheGetter("Values", [](const FormatSettings & settings)
    {
        return getAdditionalFormatInfoByEscapingRule(settings, FormatSettings::EscapingRule::Quoted);
    });
}

}
