#include <Databases/PostgreSQL/fetchPostgreSQLTableStructure.h>

#if USE_LIBPQXX

#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <Common/quoteString.h>
#include <Core/PostgreSQL/Utils.h>
#include <base/FnTraits.h>
#include <IO/ReadHelpers.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_TABLE;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

namespace
{

/// PostgreSQL itself does not allow more than 6 dimensions (MAXDIM). The number comes from the remote server,
/// and each dimension is one more level of `Array`, so refuse absurd values instead of building a type
/// so deep that working with it exhausts the stack.
constexpr Int64 MAX_POSTGRESQL_ARRAY_DIMENSIONS = 100;

DataTypePtr wrapInArrays(DataTypePtr type, Int64 dimensions)
{
    if (dimensions < 1 || dimensions > MAX_POSTGRESQL_ARRAY_DIMENSIONS)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "PostgreSQL array has unsupported number of dimensions: {} (must be from 1 to {})",
            dimensions, MAX_POSTGRESQL_ARRAY_DIMENSIONS);

    for (Int64 i = 0; i < dimensions; ++i)
        type = std::make_shared<DataTypeArray>(type);
    return type;
}

}


template<typename T>
std::set<String> fetchPostgreSQLTablesList(T & tx, const String & postgres_schema)
{
    Names schemas;
    boost::split(schemas, postgres_schema, [](char c){ return c == ','; });
    for (String & key : schemas)
        boost::trim(key);

    std::set<std::string> tables;
    if (schemas.size() <= 1)
    {
        std::string query = fmt::format(
            "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = {}",
            postgres_schema.empty() ? quoteStringPostgreSQL("public") : quoteStringPostgreSQL(postgres_schema));

        for (auto table_name : tx.template stream<std::string>(query))
            tables.insert(std::get<0>(table_name));

        return tables;
    }

    /// We add schema to table name only in case of multiple schemas for the whole database engine.
    /// Because there is no need to add it if there is only one schema.
    /// If we add schema to table name then table can be accessed only this way: database_name.`schema_name.table_name`
    for (const auto & schema : schemas)
    {
        std::string query = fmt::format(
            "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = {}",
            quoteStringPostgreSQL(schema));

        for (auto table_name : tx.template stream<std::string>(query))
            tables.insert(schema + '.' + std::get<0>(table_name));
    }

    return tables;
}


DataTypePtr convertPostgreSQLDataType(String & type, std::function<void()> recheck_array, bool is_nullable, uint16_t dimensions, bool is_array_element_nullable)
{
    DataTypePtr res;
    bool is_array = false;

    /// Get rid of trailing '[]' for arrays
    if (type.ends_with("[]"))
    {
        is_array = true;

        while (type.ends_with("[]"))
            type.resize(type.size() - 2);
    }

    if (type == "smallint")
        res = std::make_shared<DataTypeInt16>();
    else if (type == "integer")
        res = std::make_shared<DataTypeInt32>();
    else if (type == "bigint")
        res = std::make_shared<DataTypeInt64>();
    else if (type == "boolean")
        res = std::make_shared<DataTypeUInt8>();
    else if (type == "real")
        res = std::make_shared<DataTypeFloat32>();
    else if (type == "double precision")
        res = std::make_shared<DataTypeFloat64>();
    else if (type == "serial")
        res = std::make_shared<DataTypeUInt32>();
    else if (type == "oid")
        /// Object identifiers are unsigned 32-bit integers in PostgreSQL. The emulated `pg_catalog` of the
        /// PostgreSQL wire-protocol handler declares its `oid` columns with this type, so a self-connected
        /// read of a catalog view recovers them as numbers rather than falling through to `String`.
        res = std::make_shared<DataTypeUInt32>();
    else if (type == "bigserial")
        res = std::make_shared<DataTypeUInt64>();
    else if (type.starts_with("timestamp"))
    {
        /// PostgreSQL renders an explicit fractional-second precision as `timestamp(p) ...`
        /// (`format_type` decodes it from the type modifier). Honor it, so that a self-connected
        /// `DateTime` / `DateTime64(p)` column round-trips with its scale intact. A bare `timestamp`
        /// (no precision specified) keeps the historical `DateTime64(6)` mapping, which covers
        /// PostgreSQL's default microsecond precision.
        ///
        /// Every precision, including 0, maps to `DateTime64`: `timestamp` is a native PostgreSQL
        /// type whose range is much wider than that of the 32-bit `DateTime`, so mapping
        /// `timestamp(0)` to `DateTime` would narrow it for real PostgreSQL sources - a value before
        /// 1970 or after 2106 would be clamped or truncated on read. `DateTime64(0)` has the same
        /// second resolution without that loss; a self-connected `DateTime` column therefore comes
        /// back as `DateTime64(0)` - a wider type holding exactly the same values.
        UInt32 precision = 6;
        auto open_bracket_pos = type.find('(');
        if (open_bracket_pos != std::string::npos)
        {
            auto close_bracket_pos = type.find(')', open_bracket_pos);
            if (close_bracket_pos != std::string::npos)
            {
                std::string precision_str = type.substr(open_bracket_pos + 1, close_bracket_pos - open_bracket_pos - 1);
                boost::trim(precision_str);
                precision = parse<UInt32>(precision_str);
            }
        }

        res = std::make_shared<DataTypeDateTime64>(precision);
    }
    else if (type == "date")
        res = std::make_shared<DataTypeDate32>();
    else if (type == "uuid")
        res = std::make_shared<DataTypeUUID>();
    else if (type.starts_with("numeric"))
    {
        /// Numeric and decimal will both end up here as numeric. If it has type and precision,
        /// there will be Numeric(x, y), otherwise just Numeric
        UInt32 precision = 0;
        UInt32 scale = 0;
        if (type.ends_with(")"))
        {
            /// Parse precision and scale directly from e.g. "numeric(78,0)" instead of going
            /// through DataTypeFactory, because Decimal rejects a precision above 76 before we
            /// get a chance to map it to Int256.
            auto open_bracket_pos = type.find('(');
            std::string args = type.substr(open_bracket_pos + 1, type.size() - open_bracket_pos - 2);
            auto comma_pos = args.find(',');
            std::string precision_str = args.substr(0, comma_pos);
            boost::trim(precision_str);
            precision = parse<UInt32>(precision_str);
            if (comma_pos != std::string::npos)
            {
                std::string scale_str = args.substr(comma_pos + 1);
                boost::trim(scale_str);
                scale = parse<UInt32>(scale_str);
            }

            if (precision <= DecimalUtils::max_precision<Decimal256>)
                /// createDecimal validates the precision/scale (in particular it rejects scale > precision,
                /// e.g. numeric(5, 7)) and dispatches to the smallest Decimal type that fits the precision.
                res = createDecimal<DataTypeDecimal>(precision, scale);
            else if (scale == 0)
                /// PostgreSQL numeric with precision higher than Decimal256 supports (76 digits) and no
                /// fractional part (e.g. numeric(78, 0), used to store 256-bit integers). It cannot be
                /// represented as a ClickHouse Decimal, so use Int256. Values that do not fit into Int256
                /// are rejected at insert time (see insertPostgreSQLValue). This mapping is fixed: PostgreSQL
                /// `numeric` is signed, so a self-connected `UInt256` above the Int256 maximum is rejected
                /// there (fail-closed) rather than recovered - a distinct `UInt256` mapping would collide with
                /// this contract for real PostgreSQL sources.
                res = std::make_shared<DataTypeInt256>();
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Precision {} and scale {} are too big and not supported", precision, scale);
        }
        else
        {
            precision = DecimalUtils::max_precision<Decimal128>;
            scale = precision / 2;
            res = std::make_shared<DataTypeDecimal<Decimal128>>(precision, scale);
        }
    }

    if (!res)
        res = std::make_shared<DataTypeString>();
    if (is_nullable && !is_array)
        res = std::make_shared<DataTypeNullable>(res);

    if (is_array)
    {
        /// PostgreSQL's `attnotnull` describes the array value, not its elements. The native PostgreSQL
        /// catalog does not expose element nullability, but the ClickHouse PostgreSQL protocol emulation
        /// carries it in an extra `pg_attribute.attelemnotnull` column so that self-connected arrays retain
        /// it. Keep the historical `attnotnull` interpretation for real PostgreSQL servers, where it is the
        /// only available signal.
        if (is_array_element_nullable || is_nullable)
            res = std::make_shared<DataTypeNullable>(res);

        /// In some cases att_ndims does not return correct number of dimensions
        /// (it might return incorrect 0 number, for example, when a postgres table is created via 'as select * from table_with_arrays').
        /// So recheck all arrays separately afterwards. (Cannot check here on the same connection because another query is in execution).
        if (!dimensions)
        {
            /// Return 1d array type and recheck all arrays dims with array_ndims
            res = std::make_shared<DataTypeArray>(res);
            recheck_array();
        }
        else
        {
            res = wrapInArrays(res, dimensions);
        }
    }

    return res;
}

/// Check if PostgreSQL relation is empty.
/// postgres_table must be already quoted + schema-qualified.
template <typename T>
bool isTableEmpty(T & tx, const String & postgres_table)
{
    auto query = fmt::format("SELECT NOT EXISTS (SELECT * FROM {} LIMIT 1);", postgres_table);
    pqxx::result result{tx.exec(query)};
    return result[0][0].as<bool>();
}

/// `postgres_table` is quoted and schema-qualified, ready to be pasted into a query.
/// `postgres_table_for_messages` is the same relation as it is named in diagnostics: identifier
/// quoting belongs in the SQL we send, not in what we show the user.
template<typename T>
PostgreSQLTableStructure::ColumnsInfoPtr readNamesAndTypesList(
    T & tx,
    const String & postgres_table,
    const String & postgres_table_for_messages,
    const String & query,
    bool use_nulls,
    bool only_names_and_types)
{
    auto columns = NamesAndTypes();
    PostgreSQLTableStructure::Attributes attributes;

    try
    {
        std::set<size_t> recheck_arrays_indexes;
        {
            auto stream{pqxx::stream_from::query(tx, query)};

            size_t i = 0;
            auto recheck_array = [&]() { recheck_arrays_indexes.insert(i); };

            if (only_names_and_types)
            {
                std::tuple<std::string, std::string> row;
                while (stream >> row)
                {
                    columns.push_back(NameAndTypePair(std::get<0>(row), convertPostgreSQLDataType(std::get<1>(row), recheck_array)));
                    ++i;
                }
            }
            else
            {
                std::tuple<std::string, std::string, std::string, uint16_t, std::string, std::string, std::string, std::string, std::string, std::string> row;
                while (stream >> row)
                {
                    const auto column_name = std::get<0>(row);
                    const auto attgenerated = std::get<7>(row);
                    const auto data_type = convertPostgreSQLDataType(
                        std::get<1>(row), recheck_array,
                        use_nulls && (std::get<2>(row) == /* not nullable */"f"),
                        std::get<3>(row), std::get<8>(row) == /* element is nullable */"f");

                    columns.push_back(NameAndTypePair(column_name, data_type));
                    attributes.emplace(
                        column_name,
                        PostgreSQLTableStructure::PGAttribute{
                            .atttypid = parse<int>(std::get<4>(row)),
                            .atttypmod = parse<int>(std::get<5>(row)),
                            .attnum = parse<int>(std::get<6>(row)),
                            .atthasdef = false,
                            .attgenerated = attgenerated.empty() ? char{} : char(attgenerated[0]),
                            .attr_def = {},
                            .attnotnull = std::get<2>(row) == /* not null */"t",
                            .collation_is_deterministic = std::get<9>(row) != /* non-deterministic */"f",
                    });

                    ++i;
                }
            }

            stream.complete();
        }

        for (const auto & i : recheck_arrays_indexes)
        {
            const auto & name_and_type = columns[i];

            /// If the relation is empty, then array_ndims returns NULL.
            /// ClickHouse cannot support this use case.
            if (isTableEmpty(tx, postgres_table))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "PostgreSQL relation containing arrays cannot be empty: {}", postgres_table_for_messages);

            /// All rows must contain the same number of dimensions.
            /// 1 is ok. If number of dimensions in all rows is not the same -
            /// such arrays are not able to be used as ClickHouse Array at all.
            ///
            /// For empty arrays, array_ndims([]) will return NULL.
            auto postgres_column = doubleQuoteStringPostgreSQL(name_and_type.name);
            pqxx::result result{tx.exec(
                fmt::format("SELECT {} IS NULL, array_ndims({}) FROM {} LIMIT 1;", postgres_column, postgres_column, postgres_table))};

            /// Nullable(Array) is not supported.
            auto is_null_array = result[0][0].as<bool>();
            if (is_null_array)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "PostgreSQL array cannot be NULL: {}.{}", postgres_table_for_messages, postgres_column);

            /// Cannot infer dimension of empty arrays.
            auto is_empty_array = result[0][1].is_null();
            if (is_empty_array)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "PostgreSQL cannot infer dimensions of an empty array: {}.{}. Make sure no empty array values in the first row.",
                    postgres_table_for_messages,
                    postgres_column);
            }

            int dimensions = result[0][1].as<int>();

            /// It is always 1d array if it is in recheck.
            DataTypePtr type = wrapInArrays(assert_cast<const DataTypeArray *>(name_and_type.type.get())->getNestedType(), dimensions);

            columns[i] = NameAndTypePair(name_and_type.name, type);
        }
    }
    catch (const pqxx::undefined_table &)
    {
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "PostgreSQL table {} does not exist", postgres_table_for_messages);
    }
    catch (const pqxx::syntax_error & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error: {} (in query: {})", e.what(), query);
    }
    catch (Exception & e)
    {
        e.addMessage("while fetching postgresql table structure");
        throw;
    }

    return !columns.empty()
        ? std::make_shared<PostgreSQLTableStructure::ColumnsInfo>(NamesAndTypesList(columns.begin(), columns.end()), std::move(attributes))
        : nullptr;
}


template<typename T>
PostgreSQLTableStructure fetchPostgreSQLTableStructure(
        T & tx, const String & postgres_table, const String & postgres_schema, bool use_nulls, bool with_primary_key, bool with_replica_identity_index, const Strings & columns)
{
    PostgreSQLTableStructure table;

    auto where = fmt::format("relname = {}", quoteStringPostgreSQL(postgres_table));

    /// When no schema is specified, the table has to be looked up the way the server itself resolves
    /// unqualified names, because that is how the `COPY` statements of the read and write paths will
    /// read and write the rows: the first schema of the search path that contains a relation of this
    /// name wins (`current_schemas(false)` lists the existing schemas of the search path in order,
    /// and `array_position` both filters to them - it is `NULL`, and so not `> 0`, for any other
    /// schema - and ranks them). PostgreSQL additionally searches `pg_catalog` implicitly *before* the
    /// explicit path (unless the path lists it explicitly, which fixes its position), so an unqualified
    /// `pg_type` or `pg_class` resolves to the system catalog: the `nspname = 'pg_catalog'` disjunct
    /// admits it and the `coalesce(..., 0)` ranks it ahead of the explicit schemas (when `pg_catalog`
    /// is listed explicitly, its `array_position` is not `NULL` and its listed position wins, as in
    /// PostgreSQL). For PostgreSQL with the default search path the explicit part is `public`, and a
    /// ClickHouse server (which exposes its databases as schemas) lists just the connected database,
    /// so schema discovery and the data path always agree on the same relation.
    /// `ns.nspname` must stay `name`, the element type of `current_schemas`: PostgreSQL < 14 `array_position` needs an exact match.
    const String relnamespace_expr = postgres_schema.empty()
        ? fmt::format(
            "(SELECT ns.oid FROM pg_namespace AS ns JOIN pg_class AS tbl ON tbl.relnamespace = ns.oid"
            " WHERE tbl.relname = {0} AND (ns.nspname = 'pg_catalog'"
            " OR array_position(current_schemas(false), ns.nspname) > 0)"
            " ORDER BY coalesce(array_position(current_schemas(false), ns.nspname), 0) LIMIT 1)",
            quoteStringPostgreSQL(postgres_table))
        : fmt::format("(SELECT oid FROM pg_namespace WHERE nspname = {})", quoteStringPostgreSQL(postgres_schema));

    where += " AND relnamespace = " + relnamespace_expr;

    std::string columns_part;
    if (!columns.empty())
    {
        /// Quote each column name individually so a name containing a quote cannot break out of the
        /// literal (a plain join with `','` left the interpolated names unescaped).
        WriteBufferFromOwnString buffer;
        buffer << " AND a.attname IN (";
        for (size_t i = 0; i < columns.size(); ++i)
        {
            if (i != 0)
                buffer << ", ";
            writeQuotedStringPostgreSQLLossless(columns[i], buffer);
        }
        buffer << ')';
        columns_part = std::move(buffer.str());
    }

    /// Bypassing the error of the missing column `attgenerated` in the system table `pg_attribute` for PostgreSQL versions below 12.
    /// This trick involves executing a special query to the DBMS in advance to obtain the correct line with comment /// if column has GENERATED.
    /// The result of the query will be the name of the column `attgenerated` or an empty string declaration for PostgreSQL version 11 and below.
    /// This change does not degrade the function's performance but restores support for older versions and fix ERROR: column "attgenerated" does not exist.
    pqxx::result gen_result{tx.exec("select case when current_setting('server_version_num')::int < 120000 then '''''' else 'attgenerated' end as generated")};
    std::string generated = gen_result[0][0].as<std::string>();

    /// A real PostgreSQL catalog cannot report the nullability of array *elements*; the ClickHouse
    /// PostgreSQL protocol emulation adds an `attelemnotnull` column to `pg_attribute` for it. Detect it
    /// through `pg_attribute`'s own description of itself, using only standard catalog columns, and select
    /// the PostgreSQL-native constant 't' (elements not nullable) when it is absent.
    pqxx::result elem_result{tx.exec(
        "select case when exists (select 1 from pg_attribute where attrelid = 1249 and attname = 'attelemnotnull') "
        "then 'attelemnotnull' else '''t''' end as element_not_null")};
    std::string element_not_null = elem_result[0][0].as<std::string>();

    /// Whether the column's collation is deterministic is read only to validate mutation (DELETE)
    /// pushdown; it is joined in only when the server can answer it, and defaults to deterministic
    /// otherwise. Two servers cannot: PostgreSQL < 12 has no `pg_collation.collisdeterministic` (and no
    /// non-deterministic collations at all), and the ClickHouse PostgreSQL protocol emulation exposes
    /// neither `pg_collation` nor an `attcollation` column on its `pg_attribute` (so the join would fail
    /// to resolve). Detect both the same way the array-element trick above does - a version check, and
    /// `pg_attribute`'s own description of itself - and when either is missing, drop the join and report
    /// every collation as deterministic (correct for both: old PostgreSQL has only deterministic
    /// collations, and ClickHouse String comparison is plain byte ordering).
    pqxx::result coll_support{tx.exec(
        "select current_setting('server_version_num')::int >= 120000 "
        "and exists (select 1 from pg_attribute where attrelid = 1249 and attname = 'attcollation')")};
    const bool with_collation = coll_support[0][0].as<bool>();
    const std::string collation_deterministic = with_collation ? "coalesce(c.collisdeterministic, true)" : "true";
    const std::string collation_join = with_collation ? "LEFT JOIN pg_collation c ON c.oid = a.attcollation" : "";

    std::string query = fmt::format(
           "SELECT a.attname AS name, " /// column name
           "format_type(a.atttypid, a.atttypmod) AS type, " /// data type
           "a.attnotnull AS not_null, " /// is nullable
           "a.attndims AS dims, " /// array dimensions
           "a.atttypid as type_id, "
           "a.atttypmod as type_modifier, "
           "a.attnum as att_num, "
           "{} as generated, " /// if column has GENERATED
           "{} as element_not_null, " /// ClickHouse emulation only: nullability of the array elements
           "{} as collation_deterministic " /// whether the column's collation is deterministic
           "FROM pg_attribute a "
           "{} " /// optional LEFT JOIN pg_collation, only when the server exposes it (see above)
           "WHERE a.attrelid = (SELECT oid FROM pg_class WHERE {}){}"
           " AND NOT a.attisdropped AND a.attnum > 0 "
           "ORDER BY a.attnum ASC", generated, element_not_null, collation_deterministic, collation_join, where, columns_part); /// Now we use variable `generated` to form query string. End of trick.

    auto postgres_table_with_schema = postgres_schema.empty()
        ? doubleQuoteStringPostgreSQL(postgres_table)
        : doubleQuoteStringPostgreSQL(postgres_schema) + '.' + doubleQuoteStringPostgreSQL(postgres_table);
    /// How the relation is named in diagnostics. Deliberately the spelling this function used before
    /// the table identifier was quoted for the empty-schema branch, so that no error message
    /// changes: the schema-qualified form has always been shown quoted, the bare one unquoted.
    auto postgres_table_for_messages = postgres_schema.empty()
        ? postgres_table
        : doubleQuoteString(postgres_schema) + '.' + doubleQuoteString(postgres_table);
    table.physical_columns
        = readNamesAndTypesList(tx, postgres_table_with_schema, postgres_table_for_messages, query, use_nulls, false);

    if (!table.physical_columns)
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "PostgreSQL table {} does not exist", postgres_table_for_messages);

    for (const auto & column : table.physical_columns->columns)
    {
        table.physical_columns->names.push_back(column.name);
    }

    bool check_generated = table.physical_columns->attributes.end() != std::find_if(
        table.physical_columns->attributes.begin(),
        table.physical_columns->attributes.end(),
        [](const auto & attr){ return attr.second.attgenerated == 's'; });

    if (check_generated)
    {
        std::string attrdef_query = fmt::format(
            "SELECT adnum, pg_get_expr(adbin, adrelid) as generated_expression "
            "FROM pg_attrdef "
            "WHERE adrelid = (SELECT oid FROM pg_class WHERE {});", where);

        pqxx::result result{tx.exec(attrdef_query)};
        if (static_cast<uint64_t>(result.size()) > table.physical_columns->names.size())
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Received {} attrdef, but currently fetched columns list has {} columns",
                            result.size(), table.physical_columns->attributes.size());
        }

        for (const auto & column_attrs : table.physical_columns->attributes)
        {
            if (column_attrs.second.attgenerated != 's') /// e.g. not a generated column
            {
                continue;
            }

            for (const auto row : result)
            {
                int adnum = row[0].as<int>();
                if (column_attrs.second.attnum == adnum)
                {
                    table.physical_columns->attributes.at(column_attrs.first).attr_def = row[1].as<std::string>();
                    break;
                }
            }
        }
    }

    if (with_primary_key)
    {
        /// wiki.postgresql.org/wiki/Retrieve_primary_key_columns
        query = fmt::format(
                "SELECT a.attname, " /// column name
                "format_type(a.atttypid, a.atttypmod) AS data_type " /// data type
                "FROM pg_index i "
                "JOIN pg_attribute a ON a.attrelid = i.indrelid "
                "AND a.attnum = ANY(i.indkey[0:i.indnkeyatts - 1]) " /// key columns only, indkey also lists the INCLUDE columns
                "WHERE attrelid = (SELECT oid FROM pg_class WHERE {}) AND i.indisprimary "
                "ORDER BY array_position(i.indkey::int2[], a.attnum)", where); /// in the order of the index columns

        table.primary_key_columns
            = readNamesAndTypesList(tx, postgres_table_with_schema, postgres_table_for_messages, query, use_nulls, true);
    }

    if (with_replica_identity_index && !table.primary_key_columns)
    {
        query = fmt::format(
            "SELECT "
            "a.attname AS column_name, " /// column name
            "format_type(a.atttypid, a.atttypmod) as type " /// column type
            "FROM "
            "pg_class t, "
            "pg_class i, "
            "pg_index ix, "
            "pg_attribute a "
            "WHERE "
            "t.oid = ix.indrelid "
            "and i.oid = ix.indexrelid "
            "and a.attrelid = t.oid "
            "and a.attnum = ANY(ix.indkey[0:ix.indnkeyatts - 1]) " /// key columns only, as above
            "and t.relkind in ('r', 'p') " /// simple tables
            "and t.relname = {} " /// Connection is already done to a needed database, only table name is needed.
            "and t.relnamespace = {} "
            "and ix.indisreplident = 't' " /// index is is replica identity index
            "ORDER BY array_position(ix.indkey::int2[], a.attnum)", /// in the order of the index columns
            quoteStringPostgreSQL(postgres_table),
            /// The same schema the columns above were taken from - see the comment on `where`. Resolving the
            /// replica identity in a different schema than the physical columns would describe two relations.
            relnamespace_expr
        );

        table.replica_identity_columns
            = readNamesAndTypesList(tx, postgres_table_with_schema, postgres_table_for_messages, query, use_nulls, true);
    }

    return table;
}


PostgreSQLTableStructure fetchPostgreSQLTableStructure(pqxx::connection & connection, const String & postgres_table, const String & postgres_schema, bool use_nulls)
{
    pqxx::ReadTransaction tx(connection);
    auto result = fetchPostgreSQLTableStructure(tx, postgres_table, postgres_schema, use_nulls, false, false, {});
    tx.commit();
    return result;
}


std::set<String> fetchPostgreSQLTablesList(pqxx::connection & connection, const String & postgres_schema)
{
    pqxx::ReadTransaction tx(connection);
    auto result = fetchPostgreSQLTablesList(tx, postgres_schema);
    tx.commit();
    return result;
}


template
PostgreSQLTableStructure fetchPostgreSQLTableStructure(
        pqxx::ReadTransaction & tx, const String & postgres_table, const String & postgres_schema,
        bool use_nulls, bool with_primary_key, bool with_replica_identity_index, const Strings & columns);

template
PostgreSQLTableStructure fetchPostgreSQLTableStructure(
        pqxx::ReplicationTransaction & tx, const String & postgres_table, const String & postgres_schema,
        bool use_nulls, bool with_primary_key, bool with_replica_identity_index, const Strings & columns);

template
PostgreSQLTableStructure fetchPostgreSQLTableStructure(
        pqxx::nontransaction & tx, const String & postgres_table, const String & postrges_schema,
        bool use_nulls, bool with_primary_key, bool with_replica_identity_index, const Strings & columns);

/// The mutation (DELETE) path reads the target table's structure inside its own read-write transaction
/// (a `pqxx::work`), so that the schema it validates is the snapshot the delete runs against.
template
PostgreSQLTableStructure fetchPostgreSQLTableStructure(
        pqxx::work & tx, const String & postgres_table, const String & postgres_schema,
        bool use_nulls, bool with_primary_key, bool with_replica_identity_index, const Strings & columns);

std::set<String> fetchPostgreSQLTablesList(pqxx::work & tx, const String & postgres_schema);

template
std::set<String> fetchPostgreSQLTablesList(pqxx::ReadTransaction & tx, const String & postgres_schema);

template
std::set<String> fetchPostgreSQLTablesList(pqxx::nontransaction & tx, const String & postgres_schema);

}

#endif
