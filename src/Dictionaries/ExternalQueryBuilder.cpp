#include <Dictionaries/ExternalQueryBuilder.h>

#include <boost/range/join.hpp>

#include <Columns/IColumn.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Databases/removeWhereConditionPlaceholder.h>

#include <cmath>
#include <cstring>

namespace DB
{

static inline void writeParenthesisedString(const String & s, WriteBuffer & buf)
{
    writeChar('(', buf);
    writeString(s, buf);
    writeChar(')', buf);
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
}


ExternalQueryBuilder::ExternalQueryBuilder(
    const DictionaryStructure & dict_struct_,
    const std::string & db_,
    const std::string & schema_,
    const std::string & table_,
    const std::string & query_,
    const std::string & where_,
    IdentifierQuotingStyle quoting_style_)
    : dict_struct(dict_struct_)
    , db(db_)
    , schema(schema_)
    , table(table_)
    , query(query_)
    , where(where_)
    , quoting_style(quoting_style_)
{
    // SQL-standard DBs (PostgreSQL, Cassandra, etc.) treat '\' as a literal character, so use '' escaping.
    if (quoting_style == IdentifierQuotingStyle::DoubleQuotes || quoting_style == IdentifierQuotingStyle::DoubleQuotesPostgreSQL)
        format_settings.values.escape_quote_with_quote = true;

    if (table.empty() && query.empty())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Setting `table` or `query` must be non empty");

    if (!query.empty() && (!table.empty() || !where.empty()))
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Setting `table` or `where` cannot be used with `query` parameter");
}


void ExternalQueryBuilder::writeQuoted(const std::string & s, WriteBuffer & out) const
{
    switch (quoting_style)
    {
        case IdentifierQuotingStyle::Backticks:
            writeBackQuotedString(s, out);
            break;

        case IdentifierQuotingStyle::DoubleQuotes:
            writeDoubleQuotedString(s, out);
            break;

        case IdentifierQuotingStyle::BackticksMySQL:
            writeBackQuotedStringMySQL(s, out);
            break;

        case IdentifierQuotingStyle::DoubleQuotesPostgreSQL:
            writeDoubleQuotedStringPostgreSQL(s, out);
            break;

        case IdentifierQuotingStyle::BackticksSQLite:
        case IdentifierQuotingStyle::BackticksMySQLRemote:
            writeBackQuotedStringSQLite(s, out);
            break;
    }
}


std::string ExternalQueryBuilder::composeLoadAllQuery() const
{
    if (query.empty())
    {
        WriteBufferFromOwnString out;
        composeLoadAllQuery(out);
        writeChar(';', out);
        return out.str();
    }

    return removeWhereConditionPlaceholder(query);
}

void ExternalQueryBuilder::composeLoadAllQuery(WriteBuffer & out) const
{
    writeString("SELECT ", out);

    if (dict_struct.id)
    {
        if (!dict_struct.id->expression.empty())
        {
            writeParenthesisedString(dict_struct.id->expression, out);
            writeString(" AS ", out);
        }

        writeQuoted(dict_struct.id->name, out);

        if (dict_struct.range_min && dict_struct.range_max)
        {
            writeString(", ", out);

            if (!dict_struct.range_min->expression.empty())
            {
                writeParenthesisedString(dict_struct.range_min->expression, out);
                writeString(" AS ", out);
            }

            writeQuoted(dict_struct.range_min->name, out);

            writeString(", ", out);

            if (!dict_struct.range_max->expression.empty())
            {
                writeParenthesisedString(dict_struct.range_max->expression, out);
                writeString(" AS ", out);
            }

            writeQuoted(dict_struct.range_max->name, out);
        }
    }
    else if (dict_struct.key)
    {
        auto first = true;
        for (const auto & key : *dict_struct.key)
        {
            if (!first)
                writeString(", ", out);

            first = false;

            if (!key.expression.empty())
            {
                writeParenthesisedString(key.expression, out);
                writeString(" AS ", out);
            }

            writeQuoted(key.name, out);
        }

        if (dict_struct.range_min && dict_struct.range_max)
        {
            writeString(", ", out);

            if (!dict_struct.range_min->expression.empty())
            {
                writeParenthesisedString(dict_struct.range_min->expression, out);
                writeString(" AS ", out);
            }

            writeQuoted(dict_struct.range_min->name, out);

            writeString(", ", out);

            if (!dict_struct.range_max->expression.empty())
            {
                writeParenthesisedString(dict_struct.range_max->expression, out);
                writeString(" AS ", out);
            }

            writeQuoted(dict_struct.range_max->name, out);
        }
    }

    for (const auto & attr : dict_struct.attributes)
    {
        writeString(", ", out);

        if (!attr.expression.empty())
        {
            writeParenthesisedString(attr.expression, out);
            writeString(" AS ", out);
        }

        writeQuoted(attr.name, out);
    }

    writeString(" FROM ", out);
    if (!db.empty())
    {
        writeQuoted(db, out);
        writeChar('.', out);
    }
    if (!schema.empty())
    {
        writeQuoted(schema, out);
        writeChar('.', out);
    }
    writeQuoted(table, out);

    if (!where.empty())
    {
        writeString(" WHERE ", out);
        writeString(where, out);
    }
}


std::string ExternalQueryBuilder::composeUpdateQuery(const std::string & update_field, const std::string & time_point) const
{
    return composeUpdateQueryWithBound(update_field, "'" + time_point + "'");
}

std::string ExternalQueryBuilder::composeUpdateQueryWithBound(const std::string & update_field, const std::string & bound) const
{
    WriteBufferFromOwnString out;

    if (query.empty())
    {
        composeLoadAllQuery(out);

        if (!where.empty())
            writeString(" AND ", out);
        else
            writeString(" WHERE ", out);

        composeUpdateCondition(update_field, bound, out);

        writeChar(';', out);

        return out.str();
    }

    writeString(query, out);

    auto condition_position = query.find(CONDITION_PLACEHOLDER_TO_REPLACE_VALUE);
    if (condition_position == std::string::npos)
    {
        writeString(" WHERE ", out);
        composeUpdateCondition(update_field, bound, out);
        writeString(";", out);

        return out.str();
    }

    WriteBufferFromOwnString condition_value_buffer;
    composeUpdateCondition(update_field, bound, condition_value_buffer);
    const auto & condition_value = condition_value_buffer.str();

    auto query_copy = query;
    query_copy.replace(condition_position, CONDITION_PLACEHOLDER_TO_REPLACE_VALUE.size(), condition_value);

    return query_copy;
}


std::string ExternalQueryBuilder::composeLoadIdsQuery(const VectorWithMemoryTracking<UInt64> & ids) const
{
    if (!dict_struct.id)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Simple key required for method");

    WriteBufferFromOwnString out;

    if (query.empty())
    {
        writeString("SELECT ", out);

        if (!dict_struct.id->expression.empty())
        {
            writeParenthesisedString(dict_struct.id->expression, out);
            writeString(" AS ", out);
        }

        writeQuoted(dict_struct.id->name, out);

        for (const auto & attr : dict_struct.attributes)
        {
            writeString(", ", out);

            if (!attr.expression.empty())
            {
                writeParenthesisedString(attr.expression, out);
                writeString(" AS ", out);
            }

            writeQuoted(attr.name, out);
        }

        writeString(" FROM ", out);
        if (!db.empty())
        {
            writeQuoted(db, out);
            writeChar('.', out);
        }
        if (!schema.empty())
        {
            writeQuoted(schema, out);
            writeChar('.', out);
        }

        writeQuoted(table, out);

        writeString(" WHERE ", out);

        if (!where.empty())
        {
            writeString(where, out);
            writeString(" AND ", out);
        }

        composeIdsCondition(ids, out);
        writeString(";", out);

        return out.str();
    }

    writeString(query, out);

    auto condition_position = query.find(CONDITION_PLACEHOLDER_TO_REPLACE_VALUE);
    if (condition_position == std::string::npos)
    {
        writeString(" WHERE ", out);
        composeIdsCondition(ids, out);
        writeString(";", out);

        return out.str();
    }

    WriteBufferFromOwnString condition_value_buffer;
    composeIdsCondition(ids, condition_value_buffer);
    const auto & condition_value = condition_value_buffer.str();

    auto query_copy = query;
    query_copy.replace(condition_position, CONDITION_PLACEHOLDER_TO_REPLACE_VALUE.size(), condition_value);

    return query_copy;
}


std::string ExternalQueryBuilder::composeLoadKeysQuery(
    const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows, LoadKeysMethod method, size_t partition_key_prefix) const
{
    if (!dict_struct.key)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Composite key required for method");

    if (key_columns.size() != dict_struct.key->size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The size of key_columns does not equal to the size of dictionary key");

    WriteBufferFromOwnString out;

    if (query.empty())
    {
        writeString("SELECT ", out);

        auto first = true;
        for (const auto & key_or_attribute : boost::join(*dict_struct.key, dict_struct.attributes))
        {
            if (!first)
                writeString(", ", out);

            first = false;

            if (!key_or_attribute.expression.empty())
            {
                writeParenthesisedString(key_or_attribute.expression, out);
                writeString(" AS ", out);
            }

            writeQuoted(key_or_attribute.name, out);
        }

        writeString(" FROM ", out);
        if (!db.empty())
        {
            writeQuoted(db, out);
            writeChar('.', out);
        }
        if (!schema.empty())
        {
            writeQuoted(schema, out);
            writeChar('.', out);
        }

        writeQuoted(table, out);

        writeString(" WHERE ", out);

        if (!where.empty())
        {
            if (method != CASSANDRA_SEPARATE_PARTITION_KEY)
                writeString("(", out);
            writeString(where, out);
            if (method != CASSANDRA_SEPARATE_PARTITION_KEY)
                writeString(") AND (", out);
            else
                writeString(" AND ", out);
        }

        composeKeysCondition(key_columns, requested_rows, method, partition_key_prefix, out);

        if (!where.empty() && method != CASSANDRA_SEPARATE_PARTITION_KEY)
            writeString(")", out);

        writeString(";", out);

        return out.str();
    }

    auto condition_position = query.find(CONDITION_PLACEHOLDER_TO_REPLACE_VALUE);
    if (condition_position == std::string::npos)
    {
        writeString("SELECT * FROM (", out);
        writeString(query, out);
        writeString(") AS subquery WHERE ", out);
        composeKeysCondition(key_columns, requested_rows, method, partition_key_prefix, out);
        writeString(";", out);

        return out.str();
    }

    writeString(query, out);

    WriteBufferFromOwnString condition_value_buffer;
    composeKeysCondition(key_columns, requested_rows, method, partition_key_prefix, condition_value_buffer);
    const auto & condition_value = condition_value_buffer.str();

    auto query_copy = query;
    query_copy.replace(condition_position, CONDITION_PLACEHOLDER_TO_REPLACE_VALUE.size(), "(" + condition_value + ")");

    return query_copy;
}


void ExternalQueryBuilder::composeKeyCondition(const Columns & key_columns, size_t row, LoadKeysMethod method, WriteBuffer & out,
                                               size_t beg, size_t end) const
{
    const bool handle_nan = method == CLICKHOUSE_AND_OR_CHAIN;
    auto first = true;
    for (size_t i = beg; i < end; ++i)
    {
        if (!first)
            writeString(" AND ", out);

        first = false;

        const auto & key_description = (*dict_struct.key)[i];

        if (handle_nan && key_columns[i]->isNullAt(row))
        {
            writeString("isNull(", out);
            writeQuoted(key_description.name, out);
            writeChar(')', out);
            continue;
        }

        if (handle_nan && isFloat(removeNullable(removeLowCardinality(key_description.type)))
            && std::isnan(key_columns[i]->getFloat64(row)))
        {
            writeString("isNaN(", out);
            writeQuoted(key_description.name, out);
            writeChar(')', out);
            continue;
        }

        /// key_i=value_i
        writeQuoted(key_description.name, out);
        writeString("=", out);
        writeKeyValue(i, *key_columns[i], row, method, out);
    }
}


void ExternalQueryBuilder::composeInWithTuples(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows,
                                               LoadKeysMethod method, WriteBuffer & out, size_t beg, size_t end) const
{
    composeKeyTupleDefinition(out, beg, end);
    writeString(" IN (", out);

    bool first = true;
    for (const auto row : requested_rows)
    {
        if (!first)
            writeString(", ", out);

        first = false;
        composeKeyTuple(key_columns, row, method, out, beg, end);
    }

    writeString(")", out);
}


void ExternalQueryBuilder::composeKeyTupleDefinition(WriteBuffer & out, size_t beg, size_t end, bool reinterpret_float_keys) const
{
    if (!dict_struct.key)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Composite key required for method");

    writeChar('(', out);

    auto first = true;
    for (size_t i = beg; i < end; ++i)
    {
        if (!first)
            writeString(", ", out);

        first = false;
        const auto & key = (*dict_struct.key)[i];
        if (reinterpret_float_keys)
        {
            const auto type = removeNullable(removeLowCardinality(key.type));
            switch (type->getTypeId())
            {
                case TypeIndex::BFloat16: writeString("reinterpretAsUInt16(", out); break;
                case TypeIndex::Float32: writeString("reinterpretAsUInt32(", out); break;
                case TypeIndex::Float64: writeString("reinterpretAsUInt64(", out); break;
                default: break;
            }
            if (isFloat(type))
            {
                /// Source columns can have a different floating width from the
                /// dictionary key. Compare the bits after the same conversion
                /// that the dictionary applies to values read from the source.
                writeString("CAST(", out);
                writeQuoted(key.name, out);
                writeString(" AS Nullable(", out);
                writeString(type->getName(), out);
                writeString("))", out);
            }
            else
                writeQuoted(key.name, out);
            if (isFloat(type))
                writeChar(')', out);
        }
        else
            writeQuoted(key.name, out);
    }

    writeChar(')', out);
}


void ExternalQueryBuilder::composeKeyTuple(const Columns & key_columns, size_t row, LoadKeysMethod method, WriteBuffer & out, size_t beg, size_t end) const
{
    writeString("(", out);

    auto first = true;
    for (size_t i = beg; i < end; ++i)
    {
        if (!first)
            writeString(", ", out);

        first = false;
        const auto & key = (*dict_struct.key)[i];
        const auto type = removeNullable(removeLowCardinality(key.type));
        if (method == CLICKHOUSE_NULL_IN_WITH_TUPLES && isFloat(type) && !key_columns[i]->isNullAt(row))
        {
            const auto data = key_columns[i]->getDataAt(row);
            switch (type->getTypeId())
            {
                case TypeIndex::BFloat16:
                {
                    if (data.size() != sizeof(UInt16))
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected BFloat16 dictionary key size: {}", data.size());
                    UInt16 bits = 0;
                    std::memcpy(&bits, data.data(), sizeof(bits));
                    writeIntText(bits, out);
                    break;
                }
                case TypeIndex::Float32:
                {
                    if (data.size() != sizeof(UInt32))
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Float32 dictionary key size: {}", data.size());
                    UInt32 bits = 0;
                    std::memcpy(&bits, data.data(), sizeof(bits));
                    writeIntText(bits, out);
                    break;
                }
                case TypeIndex::Float64:
                {
                    if (data.size() != sizeof(UInt64))
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected Float64 dictionary key size: {}", data.size());
                    UInt64 bits = 0;
                    std::memcpy(&bits, data.data(), sizeof(bits));
                    writeIntText(bits, out);
                    break;
                }
                default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected floating dictionary key type");
            }
        }
        else if (method == CLICKHOUSE_INDEXED_FLOAT_IN_WITH_TUPLES && isFloat(type) && !key_columns[i]->isNullAt(row))
        {
            /// Emit the exact binary value as a `Float64` literal, keeping large
            /// tuple sets compact without a `CAST` expression for every key.
            writeFloatText(key_columns[i]->getFloat64(row), out, true);
        }
        else
            writeKeyValue(i, *key_columns[i], row, method, out);
    }

    writeString(")", out);
}

void ExternalQueryBuilder::writeKeyValue(size_t key_index, const IColumn & column, size_t row, LoadKeysMethod method, WriteBuffer & out) const
{
    const auto & key_description = (*dict_struct.key)[key_index];

    /// CQL has unquoted UUID constants and does not accept a string constant for `uuid` and `timeuuid` columns.
    if (method == CASSANDRA_SEPARATE_PARTITION_KEY && isUUID(removeNullable(key_description.type)) && !column.isNullAt(row))
        key_description.type_serialization->serializeText(column, row, out, format_settings);
    else
        key_description.type_serialization->serializeTextQuoted(column, row, out, format_settings);
}

void ExternalQueryBuilder::composeUpdateCondition(const std::string & update_field, const std::string & bound, WriteBuffer & out)
{
    writeString(update_field, out);
    writeString(" >= ", out);
    writeString(bound, out);
}

void ExternalQueryBuilder::composeIdsCondition(const VectorWithMemoryTracking<UInt64> & ids, WriteBuffer & out) const
{
    writeQuoted(dict_struct.id->name, out);
    writeString(" IN (", out);

    auto first = true;
    for (const auto id : ids)
    {
        if (!first)
            writeString(", ", out);

        first = false;
        writeString(DB::toString(id), out);
    }

    writeString(")", out);
}

void ExternalQueryBuilder::composeKeysCondition(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows, LoadKeysMethod method, size_t partition_key_prefix, WriteBuffer & out) const
{
    if (requested_rows.empty())
    {
        writeChar('0', out);
        return;
    }

    bool first = true;

    if (method == CLICKHOUSE_NULL_IN_WITH_TUPLES)
    {
        VectorWithMemoryTracking<size_t> regular_rows;
        VectorWithMemoryTracking<size_t> special_float_rows;
        VectorWithMemoryTracking<size_t> nullable_rows;
        for (const auto row : requested_rows)
        {
            bool has_null = false;
            bool has_special_float = false;
            for (size_t i = 0; i < key_columns.size(); ++i)
            {
                if (key_columns[i]->isNullAt(row))
                    has_null = true;
                else if (isFloat(removeNullable(removeLowCardinality((*dict_struct.key)[i].type))))
                {
                    const auto value = key_columns[i]->getFloat64(row);
                    has_special_float |= !std::isfinite(value) || value == 0;
                }
            }
            if (has_null)
                nullable_rows.push_back(row);
            else if (has_special_float)
                special_float_rows.push_back(row);
            else
                regular_rows.push_back(row);
        }

        if (regular_rows.empty() && special_float_rows.empty() && nullable_rows.empty())
        {
            writeChar('0', out);
            return;
        }

        auto write_null_in = [&](const VectorWithMemoryTracking<size_t> & rows, bool requires_null_policy, bool allow_indexed_float)
        {
            if (rows.empty())
                return;
            if (!first)
                writeString(" OR ", out);
            if (requires_null_policy)
                writeString("(getSetting('transform_null_in') AND ", out);

            /// The source type is constant during query analysis. Matching floating
            /// widths can use the indexed `nullIn` form for finite nonzero keys even
            /// when source and dictionary nullability differ. Different widths and
            /// special values keep the bitwise predicate.
            bool has_float_key = false;
            if (allow_indexed_float)
            {
                for (const auto & key : *dict_struct.key)
                {
                    if (!isFloat(removeNullable(removeLowCardinality(key.type))))
                        continue;
                    writeString(has_float_key ? " AND " : "if(", out);
                    writeString("toTypeName(", out);
                    writeQuoted(key.name, out);
                    writeString(") IN ('", out);
                    const auto float_type = removeNullable(removeLowCardinality(key.type));
                    writeString(float_type->getName(), out);
                    writeString("', 'Nullable(", out);
                    writeString(float_type->getName(), out);
                    writeString(")')", out);
                    has_float_key = true;
                }
                if (has_float_key)
                    writeString(", ", out);
            }

            auto write_predicate = [&](bool reinterpret_float_keys)
            {
                writeString("nullIn(", out);
                composeKeyTupleDefinition(out, 0, key_columns.size(), reinterpret_float_keys);
                writeString(", (", out);
                for (size_t index = 0; index < rows.size(); ++index)
                {
                    if (index)
                        writeString(", ", out);
                    composeKeyTuple(
                        key_columns, rows[index],
                        reinterpret_float_keys ? CLICKHOUSE_NULL_IN_WITH_TUPLES : CLICKHOUSE_INDEXED_FLOAT_IN_WITH_TUPLES,
                        out, 0, key_columns.size());
                }
                writeString("))", out);
            };

            if (has_float_key)
            {
                write_predicate(false);
                writeString(", ", out);
            }
            write_predicate(true);
            if (has_float_key)
                writeChar(')', out);
            if (requires_null_policy)
                writeChar(')', out);
            first = false;
        };

        write_null_in(regular_rows, false, true);
        write_null_in(special_float_rows, false, false);
        write_null_in(nullable_rows, true, false);

        return;
    }

    if (method == AND_OR_CHAIN || method == CLICKHOUSE_AND_OR_CHAIN)
    {
        first = true;
        for (const auto row : requested_rows)
        {
            if (!first)
                writeString(" OR ", out);

            first = false;

            writeString("(", out);
            composeKeyCondition(key_columns, row, method, out, 0, key_columns.size());
            writeString(")", out);
        }
    }
    else if (method == IN_WITH_TUPLES)
    {
        composeInWithTuples(key_columns, requested_rows, method, out, 0, key_columns.size());
    }
    else /* if (method == CASSANDRA_SEPARATE_PARTITION_KEY) */
    {
        /// CQL does not allow using OR conditions
        /// and does not allow using multi-column IN expressions with partition key columns.
        /// So we have to use multiple queries with conditions like
        /// (partition_key_1 = val1 AND partition_key_2 = val2 ...) AND (clustering_key_1, ...) IN ((val3, ...), ...)
        /// for each partition key.
        /// `partition_key_prefix` is a number of columns from partition key.
        /// All `requested_rows` must have the same values of partition key.
        composeKeyCondition(key_columns, requested_rows.at(0), method, out, 0, partition_key_prefix);
        if (partition_key_prefix && partition_key_prefix < key_columns.size())
            writeString(" AND ", out);
        if (partition_key_prefix < key_columns.size())
            composeInWithTuples(key_columns, requested_rows, method, out, partition_key_prefix, key_columns.size());
    }

}

}
