#include <Dictionaries/ExternalQueryBuilder.h>


#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Common/Hex.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TypeTree.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Databases/removeWhereConditionPlaceholder.h>

#include <algorithm>

namespace DB
{

static inline void writeParenthesisedString(const String & s, WriteBuffer & buf)
{
    writeChar('(', buf);
    writeString(s, buf);
    writeChar(')', buf);
}

static VectorWithMemoryTracking<size_t> makeKeyIndexes(size_t beg, size_t end)
{
    VectorWithMemoryTracking<size_t> key_indexes(end - beg);
    iota(key_indexes.data(), key_indexes.size(), beg);
    return key_indexes;
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
}


QualifiedTableName makeQualifiedTableName(const std::string & schema, const std::string & table)
{
    QualifiedTableName qualified_name{schema, table};

    /// `table` is empty when the source is configured with `query` instead, and there is nothing to
    /// split into schema and table then. Parsing an empty name is a syntax error, so skip it.
    if (qualified_name.database.empty() && !qualified_name.table.empty())
        qualified_name = QualifiedTableName::parseFromString(qualified_name.table);

    return qualified_name;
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
        auto write_key_or_attribute = [&](const DictionaryAttribute & key_or_attribute)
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
        };

        for (const auto & key : *dict_struct.key)
            write_key_or_attribute(key);
        for (const auto & attribute : dict_struct.attributes)
            write_key_or_attribute(attribute);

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

    /// The condition can be an `OR`, and the query can have an `AND` next to the placeholder. CQL has no parentheses around conditions.
    const bool need_parentheses = method != CASSANDRA_SEPARATE_PARTITION_KEY;
    WriteBufferFromOwnString condition_value_buffer;
    if (need_parentheses)
        writeChar('(', condition_value_buffer);
    composeKeysCondition(key_columns, requested_rows, method, partition_key_prefix, condition_value_buffer);
    if (need_parentheses)
        writeChar(')', condition_value_buffer);
    const auto & condition_value = condition_value_buffer.str();

    auto query_copy = query;
    query_copy.replace(condition_position, CONDITION_PLACEHOLDER_TO_REPLACE_VALUE.size(), condition_value);

    return query_copy;
}


void ExternalQueryBuilder::composeKeyCondition(const Columns & key_columns, size_t row, LoadKeysMethod method, WriteBuffer & out,
                                               size_t beg, size_t end) const
{
    auto first = true;
    for (size_t i = beg; i < end; ++i)
    {
        if (!first)
            writeString(" AND ", out);

        first = false;

        const auto & key_description = (*dict_struct.key)[i];

        writeQuoted(key_description.name, out);

        /// CQL has no `IS NULL`, and the primary key columns of Cassandra are never NULL.
        if (method == AND_OR_CHAIN && key_columns[i]->isNullAt(row))
        {
            writeString(" IS NULL", out);
            continue;
        }

        writeString("=", out);
        writeKeyValue(i, *key_columns[i], row, method, out);
    }
}


void ExternalQueryBuilder::composeInWithTuples(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows,
                                               LoadKeysMethod method, WriteBuffer & out, const VectorWithMemoryTracking<size_t> & key_indexes,
                                               bool nullable_in_tuples) const
{
    composeKeyTupleDefinition(out, key_indexes, nullable_in_tuples);
    writeString(" IN (", out);

    bool first = true;
    for (const auto row : requested_rows)
    {
        if (!first)
            writeString(", ", out);

        first = false;
        composeKeyTuple(key_columns, row, method, out, key_indexes, nullable_in_tuples);
    }

    writeString(")", out);
}


void ExternalQueryBuilder::composeInWithTuplesOrNulls(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows,
                                                      LoadKeysMethod method, WriteBuffer & out) const
{
    /// `IN` does not match NULL. Rows with NULL in the same columns share one `IN` to stay within `max_ast_elements`.
    MapWithMemoryTracking<VectorWithMemoryTracking<size_t>, VectorWithMemoryTracking<size_t>> rows_by_non_null_keys;
    VectorWithMemoryTracking<size_t> non_null_keys;
    bool has_null = false;
    for (const auto row : requested_rows)
    {
        non_null_keys.clear();
        for (size_t i = 0; i < key_columns.size(); ++i)
            if (!key_columns[i]->isNullAt(row))
                non_null_keys.push_back(i);

        has_null |= non_null_keys.size() != key_columns.size();
        rows_by_non_null_keys[non_null_keys].push_back(row);
    }

    if (!has_null)
    {
        composeInWithTuples(key_columns, requested_rows, method, out, makeKeyIndexes(0, key_columns.size()));
        return;
    }

    /// Many groups exceed `max_ast_elements` too. `IN` matches NULL inside a nested tuple, but it does not use the index for that column.
    static constexpr size_t max_groups = 64;
    if (rows_by_non_null_keys.size() > max_groups)
    {
        composeInWithTuples(key_columns, requested_rows, method, out, makeKeyIndexes(0, key_columns.size()), /*nullable_in_tuples=*/ true);
        return;
    }

    bool first_group = true;
    for (const auto & [key_indexes, rows] : rows_by_non_null_keys)
    {
        if (!first_group)
            writeString(" OR ", out);

        first_group = false;
        writeChar('(', out);

        bool first = true;
        if (!key_indexes.empty())
        {
            composeInWithTuples(key_columns, rows, method, out, key_indexes);
            first = false;
        }

        for (size_t i = 0; i < key_columns.size(); ++i)
        {
            if (std::ranges::binary_search(key_indexes, i))
                continue;

            if (!first)
                writeString(" AND ", out);

            first = false;
            writeQuoted((*dict_struct.key)[i].name, out);
            writeString(" IS NULL", out);
        }

        writeChar(')', out);
    }
}


void ExternalQueryBuilder::composeKeyTupleDefinition(WriteBuffer & out, const VectorWithMemoryTracking<size_t> & key_indexes, bool nullable_in_tuples) const
{
    if (!dict_struct.key)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Composite key required for method");

    writeChar('(', out);

    auto first = true;
    for (const auto i : key_indexes)
    {
        if (!first)
            writeString(", ", out);

        first = false;
        const bool in_tuple = nullable_in_tuples && (*dict_struct.key)[i].type->isNullable();
        if (in_tuple)
            writeChar('(', out);
        writeQuoted((*dict_struct.key)[i].name, out);
        if (in_tuple)
            writeString(", 0)", out);
    }

    writeChar(')', out);
}


void ExternalQueryBuilder::composeKeyTuple(const Columns & key_columns, size_t row, LoadKeysMethod method, WriteBuffer & out,
                                           const VectorWithMemoryTracking<size_t> & key_indexes, bool nullable_in_tuples) const
{
    writeString("(", out);

    auto first = true;
    for (const auto i : key_indexes)
    {
        if (!first)
            writeString(", ", out);

        first = false;
        const bool in_tuple = nullable_in_tuples && (*dict_struct.key)[i].type->isNullable();
        if (in_tuple)
            writeChar('(', out);
        writeKeyValue(i, *key_columns[i], row, method, out);
        if (in_tuple)
            writeString(", 0)", out);
    }

    writeString(")", out);
}

static bool needsNumberQuoting(const IDataType & type)
{
    const WhichDataType which(type);
    return which.isIntegerOrDecimal() && !which.isNativeInteger();
}

void ExternalQueryBuilder::writeKeyValue(size_t key_index, const IColumn & column, size_t row, LoadKeysMethod method, WriteBuffer & out) const
{
    const auto & key_description = (*dict_struct.key)[key_index];
    const auto & type = removeNullable(*key_description.type);
    const bool non_null_clickhouse_key = method == CLICKHOUSE_IN_WITH_TUPLES && !column.isNullAt(row);

    if (!bytea_key_columns.empty() && bytea_key_columns.contains(key_description.name) && isStringOrFixedString(type)
        && !column.isNullAt(row))
    {
        const auto * nullable = typeid_cast<const ColumnNullable *>(&column);
        const auto bytes = (nullable ? nullable->getNestedColumn() : column).getDataAt(row);
        /// Not a `'\x...'::bytea` literal: a backslash in a string constant is an escape if `standard_conforming_strings` is off.
        writeCString("decode('", out);
        writeString(hexString(bytes.data(), bytes.size()), out);
        writeCString("', 'hex')", out);
        return;
    }

    /// CQL has unquoted UUID constants and does not accept a string constant for `uuid` and `timeuuid` columns.
    if (method == CASSANDRA_SEPARATE_PARTITION_KEY && isUUID(type) && !column.isNullAt(row))
        key_description.type_serialization->serializeText(column, row, out, format_settings);
    else if (non_null_clickhouse_key && needsNumberQuoting(type))
    {
        /// `IN` converts strings directly to the key type. Bare wide integers and `Decimal` literals can lose precision as `Float64`.
        writeChar('\'', out);
        key_description.type_serialization->serializeText(column, row, out, format_settings);
        writeChar('\'', out);
    }
    else if (non_null_clickhouse_key && isArray(type) && anyInTypeTree(type, needsNumberQuoting))
    {
        /// `IN` cannot convert a string to an array implicitly. Parse the elements directly as their declared types.
        WriteBufferFromOwnString value;
        key_description.type_serialization->serializeText(column, row, value, format_settings);
        writeString("CAST(", out);
        writeQuotedString(value.str(), out);
        writeString(", ", out);
        writeQuotedString(type.getName(), out);
        writeChar(')', out);
    }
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
    bool first = true;

    if (method == AND_OR_CHAIN)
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
    else if (method == IN_WITH_TUPLES || method == CLICKHOUSE_IN_WITH_TUPLES)
    {
        composeInWithTuplesOrNulls(key_columns, requested_rows, method, out);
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
            composeInWithTuples(key_columns, requested_rows, method, out, makeKeyIndexes(partition_key_prefix, key_columns.size()));
    }

    if (!where.empty() && method != CASSANDRA_SEPARATE_PARTITION_KEY)
    {
        writeString(")", out);
    }
}

}
