#pragma once

#include <Core/Names.h>
#include <Core/QualifiedTableName.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Formats/FormatSettings.h>
#include <Parsers/IdentifierQuotingStyle.h>

#include <string>

namespace DB
{
struct DictionaryStructure;
class WriteBuffer;


/** Splits a dictionary source's `table` setting into its schema and table parts.
  *
  * An unqualified `table` may be written as `schema.table`, in which case the schema it carries
  * overrides the `schema` setting. An empty `table` is left alone: the source is then configured
  * with `query` instead, and there is nothing to split.
  */
QualifiedTableName makeQualifiedTableName(const std::string & schema, const std::string & table);

/** Builds a query to load data from external database.
  */
struct ExternalQueryBuilder
{
    const DictionaryStructure dict_struct;
    const std::string db;
    const std::string schema;
    const std::string table;
    const std::string query;
    const std::string where;

    IdentifierQuotingStyle quoting_style;

    /// PostgreSQL only: key columns of the type `bytea`, whose values are written as `bytea` constants.
    NameSet bytea_key_columns;

    ExternalQueryBuilder(
        const DictionaryStructure & dict_struct_,
        const std::string & db_,
        const std::string & schema_,
        const std::string & table_,
        const std::string & query_,
        const std::string & where_,
        IdentifierQuotingStyle quoting_style_);

    ExternalQueryBuilder(const ExternalQueryBuilder &) = default;

    virtual ~ExternalQueryBuilder() = default;

    /** Generate a query to load all data. */
    [[nodiscard]] std::string composeLoadAllQuery() const;

    /** Generate a query to load data after certain time point */
    [[nodiscard]] std::string composeUpdateQuery(const std::string & update_field, const std::string & time_point) const;

    /** Same, but `bound` is an SQL expression instead of a time point to quote */
    [[nodiscard]] std::string composeUpdateQueryWithBound(const std::string & update_field, const std::string & bound) const;

    /** Generate a query to load data by set of UInt64 keys. */
    [[nodiscard]] std::string composeLoadIdsQuery(const VectorWithMemoryTracking<UInt64> & ids) const;

    /** Generate a query to load data by set of composite keys.
      * There are three methods of specification of composite keys in WHERE:
      * 1. (x = c11 AND y = c12) OR (x = c21 AND y = c22) ...
      * 2. (x, y) IN ((c11, c12), (c21, c22), ...)
      *    With NULLs in the keys: ((x, y) IN ((c11, c12), ...)) OR ((x) IN ((c21), ...) AND y IS NULL) ...
      * 3. (x = c1 AND (y, z) IN ((c2, c3), ...))
      */
    enum LoadKeysMethod
    {
        AND_OR_CHAIN,
        IN_WITH_TUPLES,
        CASSANDRA_SEPARATE_PARTITION_KEY,
        CLICKHOUSE_IN_WITH_TUPLES,
    };

    [[nodiscard]] std::string composeLoadKeysQuery(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows, LoadKeysMethod method, size_t partition_key_prefix = 0) const;


protected:
    FormatSettings format_settings;

    virtual void composeLoadAllQuery(WriteBuffer & out) const;

    /// In the following methods `beg` and `end`, or `key_indexes`, specify which columns to write in expression

    /// Expression in form (x = c1 AND y = c2 ...), with `y IS NULL` for a NULL
    void composeKeyCondition(const Columns & key_columns, size_t row, LoadKeysMethod method, WriteBuffer & out, size_t beg, size_t end) const;

    /// Expression in form (x, y, ...) IN ((c1, c2, ...), ...), or (x, (y, 0), ...) IN ((c1, (c2, 0), ...), ...) for a Nullable y and `nullable_in_tuples`
    void composeInWithTuples(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows, LoadKeysMethod method, WriteBuffer & out, const VectorWithMemoryTracking<size_t> & key_indexes, bool nullable_in_tuples = false) const;

    /// Same over all key columns, but a NULL in a requested key matches a NULL in the source
    void composeInWithTuplesOrNulls(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows, LoadKeysMethod method, WriteBuffer & out) const;

    /// Expression in form (x, y, ...)
    void composeKeyTupleDefinition(WriteBuffer & out, const VectorWithMemoryTracking<size_t> & key_indexes, bool nullable_in_tuples) const;

    /// Expression in form (c1, c2, ...)
    void composeKeyTuple(const Columns & key_columns, size_t row, LoadKeysMethod method, WriteBuffer & out, const VectorWithMemoryTracking<size_t> & key_indexes, bool nullable_in_tuples) const;

    /// Value of the key column `key_index` as a constant of the query language of `method`
    void writeKeyValue(size_t key_index, const IColumn & column, size_t row, LoadKeysMethod method, WriteBuffer & out) const;

    /// Compose update condition
    static void composeUpdateCondition(const std::string & update_field, const std::string & bound, WriteBuffer & out);

    /// Compose ids condition
    void composeIdsCondition(const VectorWithMemoryTracking<UInt64> & ids, WriteBuffer & out) const;

    /// Compose keys condition
    void composeKeysCondition(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows, LoadKeysMethod method, size_t partition_key_prefix, WriteBuffer & out) const;

    /// Write string with specified quoting style.
    void writeQuoted(const std::string & s, WriteBuffer & out) const;
};

using ExternalQueryBuilderPtr = std::shared_ptr<ExternalQueryBuilder>;

}
