#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCodecDeclaration.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/CommonParsers.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>
#include <Parsers/StorageID.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Core/UUID.h>
#include <Parsers/Prometheus/CreateQueryTimeSeriesSettings.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

ASTPtr ASTStorage::clone() const
{
    auto res = make_intrusive<ASTStorage>(*this);
    res->children.clear();

    /// Children must be added in the canonical order used by `formatImpl` and
    /// `normalizeChildrenOrder`. `IAST::updateTreeHash` iterates `children` in sequence.
    if (engine)
        res->set(res->engine, engine->clone());
    if (partition_by)
        res->set(res->partition_by, partition_by->clone());
    if (primary_key)
        res->set(res->primary_key, primary_key->clone());
    if (order_by)
        res->set(res->order_by, order_by->clone());
    if (unique_key)
        res->set(res->unique_key, unique_key->clone());
    if (sample_by)
        res->set(res->sample_by, sample_by->clone());
    if (ttl_table)
        res->set(res->ttl_table, ttl_table->clone());

    if (settings)
        res->set(res->settings, settings->clone());

    return res;
}

void ASTColumns::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "Columns definition");
    w.writeChild("columns", columns);
    w.writeChild("codec_declarations", codec_declarations);
    w.writeChild("indices", indices);
    w.writeChild("constraints", constraints);
    w.writeChild("projections", projections);
    /// `primary_key`/`primary_key_from_columns` are parser-intermediate slots that are always cleared
    /// on the final AST, so for any parser-produced query nothing is emitted here. They are still
    /// written (rather than skipped) so that a parser-impossible in-memory AST fails loudly in
    /// `readJSON` instead of losing the hidden primary-key state silently.
    w.writeChild("primary_key", primary_key);
    w.writeChild("primary_key_from_columns", primary_key_from_columns);
}

void ASTColumns::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    /// `columns`/`indices`/`constraints`/`projections` are parser-produced `ASTExpressionList`s whose
    /// children are concrete declaration nodes. Both layers are downcast later (a wrong outer type makes
    /// `set` raise `LOGICAL_ERROR`; a wrong child reaches code such as `getColumnsDescription`, which does
    /// `ast->as<ASTColumnDeclaration &>()`). Validate both so malformed `clickhouse_json` fails closed.
    auto readDeclarationList = [&]<typename T>(const char * key, ASTExpressionList *& member)
    {
        auto child = r.readChildOfType<ASTExpressionList>(key);
        if (!child)
            return;
        for (const auto & element : child->children)
            if (!element || !element->as<T>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Unexpected element type in '{}' of `Columns` during AST JSON deserialization", key);
        set(member, child);
    };

    readDeclarationList.operator()<ASTColumnDeclaration>("columns", columns);

    /// A column-level PRIMARY KEY is a parser-intermediate bit in a CREATE column list:
    /// `ParserTablePropertiesDeclarationList` transfers it into `primary_key_from_columns` (which
    /// `ParserCreateQuery` then normalizes into the storage definition or rejects) and clears the
    /// flag, so the final AST never carries it here. `InterpreterCreateQuery` ignores the flag while
    /// `ASTColumnDeclaration::formatImpl` still prints `PRIMARY KEY`, so accepting it from JSON would
    /// execute one definition and persist another. The flag stays legal in `ALTER` column commands,
    /// where the declaration is not part of a `Columns` node.
    if (columns)
        for (const auto & element : columns->children)
            if (element->as<ASTColumnDeclaration &>().primary_key_specifier)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "A column-level 'primary_key_specifier' is not allowed in `Columns` during AST JSON deserialization");

    readDeclarationList.operator()<ASTCodecDeclaration>("codec_declarations", codec_declarations);
    readDeclarationList.operator()<ASTIndexDeclaration>("indices", indices);

    /// Only `ParserCreateIndexQuery` sets `part_of_create_index_query`, for the index of a standalone `CREATE INDEX`,
    /// which prints the index name itself. An index of a `Columns` node with the flag is formatted without its name,
    /// so `CREATE TABLE` would store a definition that does not parse.
    if (indices)
        for (const auto & element : indices->children)
            if (element->as<ASTIndexDeclaration &>().part_of_create_index_query)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "'part_of_create_index_query' is not allowed for an index in `Columns` during AST JSON deserialization");

    readDeclarationList.operator()<ASTConstraintDeclaration>("constraints", constraints);
    readDeclarationList.operator()<ASTProjectionDeclaration>("projections", projections);

    /// `primary_key`/`primary_key_from_columns` are parser-intermediate slots: `ParserCreateQuery`
    /// normalizes them into `storage->primary_key` and resets them here before returning the final AST,
    /// and both `ASTColumns::formatImpl` and `InterpreterCreateQuery` ignore them afterwards. Accepting
    /// them from JSON would carry a hidden primary-key request that formatting and execution silently
    /// drop, so reject them as parser-impossible.
    if (r.has("primary_key") || r.has("primary_key_from_columns"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'primary_key' and 'primary_key_from_columns' are not allowed in `Columns` during AST JSON deserialization");
}

void ASTStorage::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "Storage");
    w.writeChild("engine", engine);
    w.writeChild("partition_by", partition_by);
    w.writeChild("primary_key", primary_key);
    w.writeChild("order_by", order_by);
    w.writeChild("unique_key", unique_key);
    w.writeChild("sample_by", sample_by);
    w.writeChild("ttl_table", ttl_table);
    w.writeChild("settings", settings);
}

void ASTStorage::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    /// `engine` (`ASTFunction`) and `settings` (`ASTSetQuery`) are concrete typed members; a wrong node
    /// type from malformed `clickhouse_json` would otherwise reach `set` as a `LOGICAL_ERROR` cast
    /// failure instead of a user-facing `BAD_ARGUMENTS`. The remaining slots are arbitrary expressions.
    auto child = r.readFunctionChildWithExpressionArguments("engine");
    if (child)
        set(engine, child);

    child = r.readExpressionChild("partition_by");
    if (child)
        set(partition_by, child);

    child = r.readExpressionChild("primary_key");
    if (child)
        set(primary_key, child);

    child = r.readExpressionChild("order_by");
    if (child)
        set(order_by, child);

    child = r.readChild("unique_key");
    if (child)
        set(unique_key, child);

    child = r.readExpressionChild("sample_by");
    if (child)
        set(sample_by, child);

    /// `ttl_table` is the `ASTExpressionList` produced by `ParserTTLExpressionList`;
    /// `TTLTableDescription::getTTLForTableFromAST` iterates `definition_ast->children`, each an
    /// `ASTTTLElement`. Reject any other node type (or non-TTL children) so malformed `clickhouse_json`
    /// cannot format as `TTL ...` while execution applies no table TTL (an `Identifier` has no children).
    child = r.readChildOfType<ASTExpressionList>("ttl_table");
    if (child)
    {
        /// `ParserTTLExpressionList` reads at least one element, and an empty list formats as a bare
        /// `TTL` clause that the metadata reparse rejects.
        if (child->children.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`ttl_table` must not be an empty list during AST JSON deserialization");
        for (const auto & ttl_element : child->children)
            if (!ttl_element || !ttl_element->as<ASTTTLElement>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`ttl_table` must be a list of TTL elements during AST JSON deserialization");
        set(ttl_table, child);
    }

    child = r.readChildOfType<ASTSetQuery>("settings");
    if (child)
        set(settings, child);
}

void ASTStorage::formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const
{
    auto modified_frame{frame};
    if (engine)
    {
        modified_frame.create_engine_name = engine->name;
        ostr << s.nl_or_ws << "ENGINE" << " = ";
        engine->format(ostr, s, state, modified_frame);
    }
    if (partition_by)
    {
        ostr << s.nl_or_ws << "PARTITION BY ";
        auto nested_frame = modified_frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(partition_by); ast_alias && !ast_alias->tryGetAlias().empty())
            nested_frame.need_parens = true;
        partition_by->format(ostr, s, state, nested_frame);
    }
    if (primary_key)
    {
        ostr << s.nl_or_ws << "PRIMARY KEY ";
        auto nested_frame = modified_frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(primary_key); ast_alias && !ast_alias->tryGetAlias().empty())
            nested_frame.need_parens = true;
        primary_key->format(ostr, s, state, nested_frame);
    }
    if (order_by)
    {
        ostr << s.nl_or_ws << "ORDER BY ";
        auto nested_frame = modified_frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(order_by); ast_alias && !ast_alias->tryGetAlias().empty())
            nested_frame.need_parens = true;
        order_by->format(ostr, s, state, nested_frame);
    }
    if (unique_key)
    {
        ostr << s.nl_or_ws << "UNIQUE KEY ";
        auto nested_frame = modified_frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(unique_key); ast_alias && !ast_alias->tryGetAlias().empty())
            nested_frame.need_parens = true;
        unique_key->format(ostr, s, state, nested_frame);
    }
    if (sample_by)
    {
        ostr << s.nl_or_ws << "SAMPLE BY ";
        auto nested_frame = modified_frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(sample_by); ast_alias && !ast_alias->tryGetAlias().empty())
            nested_frame.need_parens = true;
        sample_by->format(ostr, s, state, nested_frame);
    }
    if (ttl_table)
    {
        ostr << s.nl_or_ws << "TTL ";
        ttl_table->format(ostr, s, state, modified_frame);
    }
    if (settings)
    {
        ostr << s.nl_or_ws << "SETTINGS ";
        settings->format(ostr, s, state, modified_frame);
    }
}

void ASTStorage::normalizeChildrenOrder()
{
    /// Keep old children alive while we rebuild the vector, because the raw
    /// member pointers (engine, primary_key, …) do not hold ownership —
    /// the intrusive_ptrs in `children` do.  Clearing first would destroy
    /// the objects and leave dangling raw pointers.
    ASTs old_children;
    old_children.swap(children);

    if (engine) children.emplace_back(engine);
    if (partition_by) children.emplace_back(partition_by);
    if (primary_key) children.emplace_back(primary_key);
    if (order_by) children.emplace_back(order_by);
    if (unique_key) children.emplace_back(unique_key);
    if (sample_by) children.emplace_back(sample_by);
    if (ttl_table) children.emplace_back(ttl_table);
    if (settings) children.emplace_back(settings);
}


bool ASTStorage::isEmpty() const
{
    return !engine && !partition_by && !primary_key && !order_by && !sample_by && !ttl_table && !unique_key && !settings;
}

bool ASTStorage::isExtendedStorageDefinition() const
{
    return partition_by || primary_key || order_by || unique_key || sample_by || settings;
}


class ASTColumnsElement : public IAST
{
public:
    String prefix;
    IAST * elem{};

    String getID(char c) const override { return "ASTColumnsElement for " + elem->getID(c); }

    ASTPtr clone() const override;

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(&elem, nullptr);
    }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;
};

ASTPtr ASTColumnsElement::clone() const
{
    auto res = make_intrusive<ASTColumnsElement>();
    res->prefix = prefix;
    if (elem)
        res->set(res->elem, elem->clone());
    return res;
}

void ASTColumnsElement::formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const
{
    if (!elem)
        return;

    if (prefix.empty())
    {
        elem->format(ostr, s, state, frame);
        return;
    }

    ostr << prefix << ' ';
    elem->format(ostr, s, state, frame);
}


ASTPtr ASTColumns::clone() const
{
    auto res = make_intrusive<ASTColumns>();

    if (columns)
        res->set(res->columns, columns->clone());
    if (codec_declarations)
        res->set(res->codec_declarations, codec_declarations->clone());
    if (indices)
        res->set(res->indices, indices->clone());
    if (constraints)
        res->set(res->constraints, constraints->clone());
    if (projections)
        res->set(res->projections, projections->clone());
    if (primary_key)
        res->set(res->primary_key, primary_key->clone());
    if (primary_key_from_columns)
        res->set(res->primary_key_from_columns, primary_key_from_columns->clone());

    return res;
}

void ASTColumns::formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const
{
    ASTExpressionList list;

    if (columns)
    {
        if (s.align_column_types && !s.one_line)
        {
            for (const auto & column : columns->children)
            {
                if (const auto * col = column->as<ASTColumnDeclaration>())
                    frame.column_name_max_width = std::max(frame.column_name_max_width, col->getFormattedNameWidth(s));
            }
        }

        for (const auto & column : columns->children)
        {
            auto elem = make_intrusive<ASTColumnsElement>();
            elem->prefix = "";
            elem->set(elem->elem, column->clone());
            list.children.push_back(elem);
        }
    }
    if (codec_declarations)
    {
        for (const auto & declaration : codec_declarations->children)
        {
            auto elem = make_intrusive<ASTColumnsElement>();
            elem->prefix = "CODEC";
            elem->set(elem->elem, declaration->clone());
            list.children.push_back(elem);
        }
    }
    if (indices)
    {
        for (const auto & index : indices->children)
        {
            auto elem = make_intrusive<ASTColumnsElement>();
            elem->prefix = "INDEX";
            elem->set(elem->elem, index->clone());
            list.children.push_back(elem);
        }
    }
    if (constraints)
    {
        for (const auto & constraint : constraints->children)
        {
            auto elem = make_intrusive<ASTColumnsElement>();
            elem->prefix = "CONSTRAINT";
            elem->set(elem->elem, constraint->clone());
            list.children.push_back(elem);
        }
    }
    if (projections)
    {
        for (const auto & projection : projections->children)
        {
            auto elem = make_intrusive<ASTColumnsElement>();
            elem->prefix = "PROJECTION";
            elem->set(elem->elem, projection->clone());
            list.children.push_back(elem);
        }
    }

    if (!list.children.empty())
    {
        if (s.one_line)
            list.format(ostr, s, state, frame);
        else
            list.formatImplMultiline(ostr, s, state, frame);
    }
}


ASTPtr ASTCreateQuery::clone() const
{
    auto res = make_intrusive<ASTCreateQuery>(*this);
    res->children.clear();

    /// The parser adds the database/table children before everything else; reproduce that order
    /// so the clone has the same tree hash.
    cloneTableOptions(*res);

    if (is_dictionary)
    {
        chassert(is_dictionary);
        if (dictionary_attributes_list)
            res->set(res->dictionary_attributes_list, dictionary_attributes_list->clone());
        if (dictionary)
            res->set(res->dictionary, dictionary->clone());
        if (sql_security)
            res->set(res->sql_security, sql_security->clone());
        if (comment)
            res->set(res->comment, comment->clone());
    }
    else if (is_ordinary_view || is_materialized_view)
    {
        if (columns_list)
            res->set(res->columns_list, columns_list->clone());
        if (aliases_list)
            res->set(res->aliases_list, aliases_list->clone());
        if (refresh_strategy)
            res->set(res->refresh_strategy, refresh_strategy->clone());
        if (comment)
            res->set(res->comment, comment->clone());
        if (sql_security)
            res->set(res->sql_security, sql_security->clone());
        if (select)
            res->set(res->select, select->clone());
        if (targets)
            res->set(res->targets, targets->clone());
    }
    else if (database && !table)
    {
        if (storage)
            res->set(res->storage, storage->clone());
        if (comment)
            res->set(res->comment, comment->clone());
        if (table_overrides)
            res->set(res->table_overrides, table_overrides->clone());
    }
    else
    {
        if (columns_list)
            res->set(res->columns_list, columns_list->clone());
        if (storage)
            res->set(res->storage, storage->clone());
        if (as_table_function)
            res->set(res->as_table_function, as_table_function->clone());
        if (comment)
            res->set(res->comment, comment->clone());
        if (sql_security)
            res->set(res->sql_security, sql_security->clone());
        if (select)
            res->set(res->select, select->clone());
        if (targets)
            res->set(res->targets, targets->clone());
        if (insert_select)
        res->set(res->insert_select, insert_select->clone());
    }

    cloneOutputOptions(*res);

    return res;
}

String ASTCreateQuery::getID(char delim) const
{
    String res = attach ? "AttachQuery" : "CreateQuery";
    String database = getDatabase();
    if (!database.empty())
        res += (delim + getDatabase());
    res += (delim + getTable());
    return res;
}

void ASTCreateQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// These members select the CREATE form or add clauses, but do not appear in `children`.
    /// `has_uuid_clause` and `attach_short_syntax` are intentionally excluded: they are parser-
    /// normalization / internal state that formatting does not preserve (see their declarations).
    const auto update_string = [&hash_state](const String & value)
    {
        hash_state.update(value.size());
        hash_state.update(value);
    };

    update_string(cluster);
    update_string(as_database);
    update_string(as_table);
    update_string(attach_from_path);
    update_string(insert_format);
    hash_state.update(attach_as_replicated.has_value());
    if (attach_as_replicated.has_value())
        hash_state.update(*attach_as_replicated);
    hash_state.update(if_not_exists);
    hash_state.update(is_ordinary_view);
    hash_state.update(is_materialized_view);
    hash_state.update(is_time_series_table);
    hash_state.update(is_populate);
    hash_state.update(is_create_empty);
    hash_state.update(is_clone_as);
    hash_state.update(replace_view);
    hash_state.update(has_uuid);
    hash_state.update(has_inner_uuid_clause);
    hash_state.update(is_dictionary);
    hash_state.update(replace_table);
    hash_state.update(create_or_replace);
    hash_state.update(has_attach_from_path);
    hash_state.update(has_and_insert);
    hash_state.update(has_as_insert);
    ASTQueryWithTableAndOutput::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTCreateQuery::writeJSON(WriteBuffer & out) const
{
    /// Inline data (`AS INSERT VALUES (1)`, `AS INSERT FORMAT ... <payload>`) is a non-owning view into the
    /// original query buffer that `formatImpl` does not print. Rather than emit lossy JSON, reject such queries.
    if (insert_data || insert_tail)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`CREATE ... AS/AND INSERT` with inline data is not supported by parseQueryToJSON during AST JSON deserialization");

    JSONObjectWriter w(out, "CreateQuery");

    w.writeString("database", getDatabase());
    w.writeString("table", getTable());

    /// Preserve the full `database`/`table` ASTs so parameterized targets like `{tbl:Identifier}`
    /// (whose `getTable()` is empty) survive the round-trip. The string form above is kept for
    /// backward compatibility and readability; the AST form takes precedence on read.
    w.writeChild("database_ast", database);
    w.writeChild("table_ast", table);

    if (isTemporary())
        w.writeBool("is_temporary", true);

    if (!cluster.empty())
        w.writeString("cluster", cluster);

    if (!as_database.empty())
        w.writeString("as_database", as_database);
    if (!as_table.empty())
        w.writeString("as_table", as_table);
    if (!attach_from_path.empty())
        w.writeString("attach_from_path", attach_from_path);
    if (!insert_format.empty())
        w.writeString("insert_format", insert_format);

    w.writeBool("attach", attach);
    w.writeBool("if_not_exists", if_not_exists);
    w.writeBool("is_ordinary_view", is_ordinary_view);
    w.writeBool("is_materialized_view", is_materialized_view);
    w.writeBool("is_time_series_table", is_time_series_table);
    w.writeBool("is_populate", is_populate);
    w.writeBool("is_create_empty", is_create_empty);
    w.writeBool("is_clone_as", is_clone_as);
    w.writeBool("replace_view", replace_view);
    w.writeBool("has_uuid", has_uuid);
    w.writeBool("has_uuid_clause", has_uuid_clause);
    w.writeBool("has_inner_uuid_clause", has_inner_uuid_clause);
    if (uuid != UUIDHelpers::Nil)
        w.writeString("uuid", toString(uuid));
    w.writeBool("is_dictionary", is_dictionary);
    /// `attach_short_syntax` is interpreter-only state for re-attaching an existing metadata
    /// file. It has no SQL spelling and must not be exposed through `clickhouse_json`.
    w.writeBool("replace_table", replace_table);
    w.writeBool("create_or_replace", create_or_replace);
    w.writeBool("has_attach_from_path", has_attach_from_path);
    if (attach_as_replicated.has_value())
        w.writeBool("attach_as_replicated", *attach_as_replicated);
    w.writeBool("has_and_insert", has_and_insert);
    w.writeBool("has_as_insert", has_as_insert);

    w.writeChild("columns_list", columns_list);
    w.writeChild("aliases_list", aliases_list);
    w.writeChild("storage", storage);
    w.writeChild("as_table_function", as_table_function);
    w.writeChild("select", select);

    if (targets)
    {
        std::optional<UInt64> time_series_version;
        if (is_time_series_table)
            time_series_version = getTimeSeriesVersionForFormatting(*this);
        w.writeKey("targets");
        targets->writeJSON(out, time_series_version);
    }

    w.writeChild("comment", comment);
    w.writeChild("sql_security", sql_security);
    w.writeChild("table_overrides", table_overrides);
    w.writeChild("dictionary_attributes_list", dictionary_attributes_list);
    w.writeChild("dictionary", dictionary);
    w.writeChild("refresh_strategy", refresh_strategy);
    w.writeChild("insert_select", insert_select);
    writeOutputOptionsJSON(w);
}

void ASTCreateQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    String db = r.getString("database");
    if (!db.empty())
        setDatabase(db);
    String tbl = r.getString("table");
    if (!tbl.empty())
        setTable(tbl);

    /// The full ASTs take precedence over the string form: parameterized targets like
    /// `{tbl:Identifier}` have an empty `getTable()` and can only be restored from the AST.
    /// `setOrReplace` keeps `children` consistent regardless of whether the string form above
    /// already populated the member. These slots are parser-produced identifiers;
    /// `getDatabase`/`getTable` read them via `tryGetIdentifierNameInto`, so reject other node
    /// types here.
    if (auto database_ast = r.readIdentifierChild("database_ast"))
        setOrReplace(database, database_ast);
    if (auto table_ast = r.readIdentifierChild("table_ast"))
        setOrReplace(table, table_ast);

    if (r.getBool("is_temporary"))
        setIsTemporary(true);

    cluster = r.getString("cluster");
    as_database = r.getString("as_database");
    as_table = r.getString("as_table");
    attach_from_path = r.getString("attach_from_path");
    insert_format = r.getString("insert_format");

    attach = r.getBool("attach");
    if_not_exists = r.getBool("if_not_exists");
    is_ordinary_view = r.getBool("is_ordinary_view");
    is_materialized_view = r.getBool("is_materialized_view");
    is_time_series_table = r.getBool("is_time_series_table");
    is_populate = r.getBool("is_populate");
    is_create_empty = r.getBool("is_create_empty");
    is_clone_as = r.getBool("is_clone_as");
    replace_view = r.getBool("replace_view");
    has_uuid = r.getBool("has_uuid");
    has_uuid_clause = r.getBool("has_uuid_clause");
    has_inner_uuid_clause = r.getBool("has_inner_uuid_clause");
    if (r.has("uuid"))
        uuid = parseFromString<UUID>(r.getString("uuid"));
    is_dictionary = r.getBool("is_dictionary");
    if (r.has("attach_short_syntax"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'attach_short_syntax' is internal-only and is not allowed during AST JSON deserialization");
    replace_table = r.getBool("replace_table");
    create_or_replace = r.getBool("create_or_replace");
    has_attach_from_path = r.getBool("has_attach_from_path");
    if (r.has("attach_as_replicated"))
        attach_as_replicated = r.getBool("attach_as_replicated");
    has_and_insert = r.getBool("has_and_insert");
    has_as_insert = r.getBool("has_as_insert");
    /// `WINDOW VIEW` was removed, so the fields above no longer include `is_window_view`, the watermark
    /// strategies, `allowed_lateness`, or the `watermark_function` / `lateness_function` children, and
    /// `JSONObjectReader` ignores keys it does not read. Dropping them silently would deserialize a legacy
    /// window-view payload as an ordinary `CREATE TABLE ... AS SELECT`, which `isCreateQueryWithImmediateInsertSelect`
    /// then executes as an immediate-population table create - a different query than the JSON describes.
    /// Fail closed instead. The flags are rejected only when set, because `writeJSON` emitted them for
    /// every `CREATE` form (`writeBool` always writes the key, `false` included), while `writeChild`
    /// skipped null children, so their mere presence carries no information.
    if (r.getBool("is_window_view")
        || r.getBool("is_watermark_strictly_ascending")
        || r.getBool("is_watermark_ascending")
        || r.getBool("is_watermark_bounded")
        || r.getBool("allowed_lateness")
        || r.has("watermark_function")
        || r.has("lateness_function"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` JSON carries `WINDOW VIEW` state ('is_window_view', a watermark strategy, "
            "'allowed_lateness', 'watermark_function' or 'lateness_function') during AST JSON deserialization, "
            "but `WINDOW VIEW` was removed");

    /// `has_attach_from_path` / `attach_from_path` and `attach_as_replicated` are produced only for
    /// `ATTACH TABLE` forms: the parser gates the `FROM '<path>'` and `AS [NOT] REPLICATED` clauses
    /// behind `attach`. Reject them from non-`ATTACH` JSON so `clickhouse_json`
    /// cannot build a parser-impossible `CREATE TABLE` whose formatting hides attach-only state that
    /// `InterpreterCreateQuery` still consumes (and which would also trip the `attach || !has_attach_from_path`
    /// assertion in `formatImpl`).
    if (!attach)
    {
        if (has_attach_from_path || !attach_from_path.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'attach_from_path' / 'has_attach_from_path' are only valid for ATTACH queries during AST JSON deserialization");
        if (attach_as_replicated.has_value())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'attach_as_replicated' is only valid for ATTACH queries during AST JSON deserialization");
    }
    /// The path and its presence flag always travel together (the parser sets both, and `formatImpl`
    /// emits ` FROM <attach_from_path>` whenever `has_attach_from_path` is set), so reject any payload
    /// that carries one without the other.
    if (has_attach_from_path != !attach_from_path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'has_attach_from_path' must match whether a non-empty 'attach_from_path' is present during AST JSON deserialization");

    /// `has_uuid` is not an independent parser input: every SQL parser path derives it from
    /// `uuid != Nil`. Reject JSON that sets it inconsistently with the restored `uuid`, otherwise a
    /// payload with `"has_uuid": true` and no `uuid` would enable `{uuid}` macro expansion
    /// (see `TableZnodeInfo::resolve` / `DatabaseReplicated`) while `formatQueryFromJSON` shows no
    /// `UUID` clause.
    if (has_uuid != (uuid != UUIDHelpers::Nil))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'has_uuid' must match whether a non-Nil 'uuid' is present during AST JSON deserialization");
    if (attach && has_uuid_clause && uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "ATTACH queries cannot use a Nil UUID during AST JSON deserialization");

    /// Restore concrete-typed members with `readChildOfType` so a wrong node type from malformed
    /// `clickhouse_json` is rejected with `BAD_ARGUMENTS` here, instead of reaching `set` as a
    /// `LOGICAL_ERROR` cast failure (or, for `sql_security`, a downstream `as<ASTSQLSecurity>`
    /// invariant violation). The `*_function` and `comment` slots hold arbitrary expressions.
    auto child = r.readChildOfType<ASTColumns>("columns_list");
    if (child)
        set(columns_list, child);

    child = r.readChildOfType<ASTExpressionList>("aliases_list");
    if (child)
    {
        /// `aliases_list` is parser-produced as an `ASTExpressionList` of `ASTIdentifier`
        /// (`ParserAliasesExpressionList`); `InterpreterCreateQuery` later does
        /// `aliases_children[i]->as<ASTIdentifier &>()` when applying view column aliases,
        /// so validate the children too, not just the outer list type.
        for (const auto & alias : child->children)
            if (!alias || !alias->as<ASTIdentifier>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "View column aliases in 'aliases_list' must be identifiers during AST JSON deserialization");
        set(aliases_list, child);
    }

    child = r.readChildOfType<ASTStorage>("storage");
    if (child)
        set(storage, child);

    /// `as_table_function` is parser-produced as an `ASTFunction` (`AS table_function(...)`);
    /// `InterpreterCreateQuery::setEngine` does `as_table_function->as<ASTFunction>()->name`.
    child = r.readScreenedChildOfType<ASTFunction>("as_table_function");
    if (child)
    {
        child->as<ASTFunction &>().setKind(ASTFunction::Kind::TABLE_FUNCTION);
        set(as_table_function, child);
    }

    /// A table created from a table function has no storage definition of its own, so the grammar
    /// accepts only one of the two and formatting prints them in an order it cannot read back.
    if (storage && as_table_function)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` declares both 'storage' and 'as_table_function' during AST JSON deserialization");

    child = r.readScreenedChildOfType<ASTSelectWithUnionQuery>("select");
    if (child)
        set(select, child);

    child = r.readChildOfType<ASTViewTargets>("targets");
    if (child)
        set(targets, child);

    const bool has_inner_uuid = targets && targets->as<const ASTViewTargets &>().hasInnerUUID(ViewTarget::To);
    if (has_inner_uuid_clause != has_inner_uuid)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'has_inner_uuid_clause' must match whether a non-Nil `TO INNER UUID` target is present during AST JSON deserialization");

    /// `comment` is parsed by `ParserStringLiteral`; `StorageFactory::get`/`DatabaseFactory::get`
    /// read `comment->as<ASTLiteral &>().value.safeGet<String>()`, so require a string literal here.
    child = r.readStringLiteralChild("comment");
    if (child)
        set(comment, child);

    child = r.readChildOfType<ASTSQLSecurity>("sql_security");
    if (child)
    {
        /// Accepted where the SQL parser accepts it: views, table definitions without `AS table`
        /// or `AS table_function`, and dictionaries. Whether the engine supports it is checked at execution, as for SQL text.
        /// `ParserCreateDictionaryQuery` reads it together with the definition, so not for `ATTACH DICTIONARY`.
        const bool is_table_definition = table && !is_dictionary && as_table.empty() && !as_table_function;
        const bool is_dictionary_definition = is_dictionary && !attach;
        if (!supportSQLSecurity() && !is_table_definition && !is_dictionary_definition)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`sql_security` is only valid for a view, a table definition without `AS` or a dictionary during AST JSON deserialization");
        set(sql_security, child);
    }

    child = r.readChildOfType<ASTTableOverrideList>("table_overrides");
    if (child)
        set(table_overrides, child);

    child = r.readChildOfType<ASTExpressionList>("dictionary_attributes_list");
    if (child)
    {
        /// `ParserDictionaryAttributeDeclarationList` reads at least one attribute.
        if (child->children.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'dictionary_attributes_list' must be a non-empty list of dictionary attribute declarations during AST JSON deserialization");
        /// Dictionary configuration walks this list and downcasts each child to
        /// `ASTDictionaryAttributeDeclaration` (the only type `ParserDictionaryAttributeDeclarationList` produces).
        for (const auto & attribute : child->children)
            if (!attribute || !attribute->as<ASTDictionaryAttributeDeclaration>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "'dictionary_attributes_list' must contain only dictionary attribute declarations during AST JSON deserialization");
        set(dictionary_attributes_list, child);
    }

    child = r.readChildOfType<ASTDictionary>("dictionary");
    if (child)
        set(dictionary, child);

    /// `ParserCreateDictionaryQuery` reads the attributes together with the definition, except for `ATTACH`; no other query has them.
    const bool expect_definition = is_dictionary && !attach;
    if ((dictionary_attributes_list != nullptr) != expect_definition || (dictionary != nullptr) != expect_definition)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` must have both 'dictionary_attributes_list' and 'dictionary' in a `CREATE DICTIONARY` and neither "
            "in other queries during AST JSON deserialization");

    child = r.readChildOfType<ASTRefreshStrategy>("refresh_strategy");
    if (child)
        set(refresh_strategy, child);

    /// `insert_select` is parser-produced as an `ASTSelectWithUnionQuery` (`ParserSelectWithUnionQuery` in
    /// `parseInsertPayload`); `InterpreterCreateQuery` uses it as a generic `SELECT`, so reject any other node type.
    child = r.readChildOfType<ASTSelectWithUnionQuery>("insert_select");
    if (child)
        set(insert_select, child);

    /// `formatQueryImpl` only enters the `CREATE DATABASE` branch when `database` is set and `table` is unset.
    /// All other forms (`TABLE`, `VIEW`, `MATERIALIZED VIEW`, `DICTIONARY`, ...) require `table`;
    /// otherwise we fall into a `chassert(table); table->format(...)` path that null-derefs in release builds.
    /// Without form-shape validation, JSON such as `{"database":"db","is_ordinary_view":true}` would silently
    /// format as `CREATE DATABASE db`, dropping the view-specific flags instead of being rejected.
    if (!table && !database)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`CreateQuery` must specify at least one of 'database' or 'table' during AST JSON deserialization");

    const bool requires_table =
        is_ordinary_view || is_materialized_view
        || is_dictionary || is_time_series_table
        || is_populate || is_create_empty || is_clone_as || has_and_insert || has_as_insert
        || replace_view || replace_table || create_or_replace
        || has_attach_from_path || attach_as_replicated.has_value()
        || columns_list || aliases_list || select || insert_select
        || as_table_function
        || targets || sql_security
        || dictionary_attributes_list || dictionary || refresh_strategy
        || !as_table.empty() || !attach_from_path.empty();
    if (requires_table && !table)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` is missing 'table' during AST JSON deserialization, but the surrounding flags indicate a non-database form");

    /// The parser attaches each of these clause families only to specific `CREATE` variants:
    /// `refresh_strategy` only to materialized views; `targets` (`ASTViewTargets`) to materialized
    /// views (`TO`/`TO INNER UUID`), `TimeSeries` tables (`SAMPLES`/`TAGS`/`METRIC FAMILIES`) and plain tables
    /// with an explicit `TO INNER UUID` clause (`SharedSet`/`SharedJoin`). Malformed `clickhouse_json`
    /// could attach them to other variants; `formatQueryImpl` would then emit SQL the parser never
    /// accepts (e.g. `CREATE TABLE t REFRESH ...` or `CREATE TABLE t TO dst ...`) while execution
    /// still partially consumes the hidden state. Reject such shapes instead.
    if (refresh_strategy && !is_materialized_view)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` has 'refresh_strategy' set but is not a materialized view during AST JSON deserialization");
    /// The parser sets `is_time_series_table` exactly for the `TimeSeries` engine, and the checks of such a table rely on it.
    if (is_time_series_table != (storage && storage->engine && storage->engine->name == "TimeSeries"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` has 'is_time_series_table' that does not match its engine during AST JSON deserialization");
    if (targets && !is_materialized_view && !is_time_series_table)
    {
        /// The only non-view / non-`TimeSeries` form that carries `targets` is a plain table with a
        /// `TO INNER UUID` clause. `ParserCreateQuery` builds it only for `SharedSet`/`SharedJoin` engines
        /// (see `to_inner_uuid` handling in `ParserCreateQuery.cpp`), and the resulting `ASTViewTargets`
        /// holds exactly one `To` target whose sole payload is `inner_uuid` — no external table name, no
        /// inner engine, no inner columns, and no other target kinds. Merely honouring `has_inner_uuid_clause`
        /// is not enough: any other `targets` shape (an external `TO dst` table, `ENGINE`/`SAMPLES`/`TAGS`
        /// targets, or a non-`SharedSet`/`SharedJoin` engine) makes `formatQueryImpl` emit SQL such as
        /// `CREATE TABLE t TO dst ...` that the SQL parser never accepts. Require the flag, the exact target
        /// shape, and the matching engine.
        if (!has_inner_uuid_clause)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` has 'targets' set but is not a materialized view, `TimeSeries` table, "
                "or a table with a 'TO INNER UUID' clause during AST JSON deserialization");

        const auto & view_targets = targets->as<const ASTViewTargets &>();
        const bool valid_inner_uuid_shape =
            view_targets.targets.size() == 1
            && view_targets.targets[0].kind == ViewTarget::To
            && view_targets.targets[0].inner_uuid != UUIDHelpers::Nil
            && view_targets.targets[0].table_id.empty()
            && !view_targets.targets[0].inner_engine
            && !view_targets.targets[0].inner_columns
            && !view_targets.targets[0].table_ast;
        if (!valid_inner_uuid_shape)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` with a 'TO INNER UUID' clause on a plain table must carry exactly one inner-UUID "
                "'TO' target and nothing else during AST JSON deserialization");

        const bool inner_uuid_engine =
            storage && storage->engine
            && (storage->engine->name == "SharedSet" || storage->engine->name == "SharedJoin");
        if (!inner_uuid_engine)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` with a 'TO INNER UUID' clause is only valid for the `SharedSet` / `SharedJoin` "
                "engines during AST JSON deserialization");
    }

    /// `is_ordinary_view`, `is_materialized_view` and `is_dictionary` are mutually
    /// exclusive query kinds: the parser produces exactly one, and `formatQueryImpl` selects the form via
    /// an `if (!is_dictionary)` / `if`-`else if` chain over the view flags. Setting several at once would
    /// let formatting and execution disagree (e.g. both `is_ordinary_view` and `is_materialized_view`
    /// formats as `CREATE VIEW` while `InterpreterCreateQuery` still runs materialized-view setup).
    const size_t create_kinds =
        static_cast<size_t>(is_ordinary_view)
        + static_cast<size_t>(is_materialized_view)
        + static_cast<size_t>(is_dictionary);
    if (create_kinds > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` sets more than one of 'is_ordinary_view'/'is_materialized_view'/"
            "'is_dictionary' during AST JSON deserialization, but they are mutually exclusive");

    /// `POPULATE` / `EMPTY` are not free-floating flags: every SQL parser path constrains them, and
    /// `InterpreterCreateQuery` still consults them (they decide whether the initial `INSERT SELECT`
    /// runs), so malformed `clickhouse_json` must not be able to reach a combination the parser
    /// rejects. `formatQueryImpl` prints ` POPULATE` / ` EMPTY` unconditionally, so such a payload
    /// would also format into SQL that no longer parses back.
    ///
    /// The parser can set at most one of them (an `if`/`else if` over the two keywords).
    if (is_populate && is_create_empty)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` sets both 'is_populate' and 'is_create_empty' during AST JSON deserialization, "
            "but they are mutually exclusive");

    /// `POPULATE` is accepted only by `ParserCreateViewQuery` for a materialized view.
    /// A plain table, an ordinary view and a dictionary never carry it.
    if (is_populate && !is_materialized_view)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` has 'is_populate' set but is not a materialized view "
            "during AST JSON deserialization");

    /// The first refresh of a refreshable materialized view already fills it with data, so `POPULATE`
    /// would load the initial data twice; the parser rejects the combination outright.
    if (is_populate && refresh_strategy)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` declares 'is_populate' together with 'refresh_strategy' during AST JSON "
            "deserialization, but a refreshable materialized view is filled by its first refresh");

    /// `EMPTY` is accepted by `ParserCreateTableQuery` (`CREATE TABLE ... EMPTY AS ...`) and by
    /// `ParserCreateViewQuery` for a materialized view.
    /// An ordinary view and a dictionary never carry it.
    if (is_create_empty && (is_ordinary_view || is_dictionary))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` has 'is_create_empty' set on an ordinary view or a dictionary during AST JSON "
            "deserialization, but the parser accepts `EMPTY` only for tables and materialized views");

    /// For a materialized view with an external target the parser accepts `EMPTY` only together with a
    /// refresh strategy, where it means "skip the initial refresh". Without one there is no initial load
    /// to skip, so the flag would be silently ignored on one side and printed on the other.
    if (is_create_empty && is_materialized_view_with_external_target() && !refresh_strategy)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` declares 'is_create_empty' for a materialized view with 'TO [db].[table]' but "
            "without 'refresh_strategy' during AST JSON deserialization");

    /// The parser reaches `POPULATE` / `EMPTY` only on paths that go on to require a source: `AS SELECT`
    /// for the view forms, and `AS <table>` / `AS <table function>` / `AS SELECT` for `CREATE TABLE`.
    /// Without one, formatting emits a trailing ` POPULATE` / ` EMPTY` that cannot be reparsed.
    if ((is_populate || is_create_empty) && !select && !as_table_function && as_table.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` declares 'is_populate' or 'is_create_empty' without a source to fill from "
            "during AST JSON deserialization");

    /// `CLONE` is owned by `ParserCreateTableQuery` alone: it is set only there, and only after an
    /// `AS` that must be followed by a source. `formatQueryImpl` prints ` CLONE` for every shape that
    /// carries a source, so a `clickhouse_json` payload that puts the flag on a view / dictionary form,
    /// or on a source-less table, would format into SQL that no SQL parser can read back. The
    /// interpreter also branches on the flag (`InterpreterCreateQuery` attaches the source partitions),
    /// so reject the impossible combinations at the JSON boundary.
    ///
    /// The parser sets at most one of `EMPTY` / `CLONE` (an `if`/`else if` over the two keywords, and it
    /// bails out entirely once either is set).
    if (is_clone_as && is_create_empty)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` sets both 'is_clone_as' and 'is_create_empty' during AST JSON deserialization, "
            "but they are mutually exclusive");

    /// Views and dictionaries have their own parsers, which never accept `CLONE`.
    if (is_clone_as && (is_ordinary_view || is_materialized_view || is_dictionary))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` has 'is_clone_as' set on a view or a dictionary during AST JSON "
            "deserialization, but the parser accepts `CLONE` only for tables");

    /// `CLONE` requires an `AS` clause, so one of `AS SELECT` / `AS table` / `AS table function` is
    /// always present. Without one, formatting emits a trailing ` CLONE` that cannot be reparsed.
    if (is_clone_as && !select && !as_table_function && as_table.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` declares 'is_clone_as' without a source to clone from during AST JSON "
            "deserialization");

    /// `AS INSERT` / `AND INSERT` are mutually exclusive: the parser sets exactly one of them, and `formatQueryImpl`
    /// prints `AND INSERT` whenever `has_and_insert` is set, which would hide `has_as_insert`.
    if (has_and_insert && has_as_insert)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` sets both 'has_and_insert' and 'has_as_insert' during AST JSON deserialization, but they are mutually exclusive");

    const bool has_insert_clause = has_and_insert || has_as_insert;

    /// `insert_select` / `insert_format` are only formatted inside the `AS INSERT` / `AND INSERT` clause,
    /// but `InterpreterCreateQuery` consumes them whenever they are set. Reject hidden state.
    if (!has_insert_clause && (insert_select || !insert_format.empty()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`CreateQuery` has 'insert_select' / 'insert_format' set without 'has_and_insert' or 'has_as_insert' during AST JSON deserialization");

    if (has_insert_clause)
    {
        /// `parseInsertPayload` requires a `SELECT`, `VALUES` or `FORMAT <name>`; without any of them
        /// `formatQueryImpl` would emit a bare `AS INSERT`.
        if (!insert_select && insert_format.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` has 'has_and_insert' or 'has_as_insert' set but neither 'insert_select' nor 'insert_format' during AST JSON deserialization");

        /// The parser accepts `AND INSERT` only after `IF NOT EXISTS`, and neither form together with `EMPTY` / `CLONE`.
        if (has_and_insert && !if_not_exists)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` has 'has_and_insert' set without 'if_not_exists' during AST JSON deserialization");
        if (is_create_empty || is_clone_as)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` cannot combine 'has_and_insert' / 'has_as_insert' with 'is_create_empty' / 'is_clone_as' during AST JSON deserialization");

        /// The parser takes the `AS INSERT` branch instead of `AS SELECT` / `AS <table>` / `AS <table function>`;
        /// a surviving `select` would be hidden by the `else if (select)` in `formatQueryImpl` yet still executed.
        if (select || as_table_function || !as_table.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` cannot combine 'has_and_insert' / 'has_as_insert' with 'select', 'as_table_function' or 'as_table' during AST JSON deserialization");

        /// Only `ParserCreateTableQuery` produces these clauses.
        if (isView() || is_dictionary)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`CreateQuery` has 'has_and_insert' / 'has_as_insert' set for a view or dictionary during AST JSON deserialization");
    }

    readOutputOptionsJSON(r);
}

void ASTCreateQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    if (database && !table)
    {
        ostr
            << (attach ? "ATTACH DATABASE " : "CREATE DATABASE ")
            << (if_not_exists ? "IF NOT EXISTS " : "");

        database->format(ostr, settings, state, frame);

        if (uuid != UUIDHelpers::Nil)
            ostr << " UUID " << quoteString(toString(uuid));

        formatOnCluster(ostr, settings);

        if (storage)
            storage->format(ostr, settings, state, frame);

        if (table_overrides)
        {
            ostr << settings.nl_or_ws;
            table_overrides->format(ostr, settings, state, frame);
        }

        if (comment)
        {
            ostr << settings.nl_or_ws << "COMMENT ";
            comment->format(ostr, settings, state, frame);
        }

        return;
    }

    if (!is_dictionary)
    {
        String action = "CREATE";
        if (attach)
            action = "ATTACH";
        else if (replace_view)
            action = "CREATE OR REPLACE";
        else if (replace_table && create_or_replace)
            action = "CREATE OR REPLACE";
        else if (replace_table)
            action = "REPLACE";

        String what = "TABLE";
        if (is_ordinary_view)
            what = "VIEW";
        else if (is_materialized_view)
            what = "MATERIALIZED VIEW";

        ostr << action;
        ostr << " ";
        ostr << (isTemporary() ? "TEMPORARY " : "")
                << what << " "
                << (if_not_exists ? "IF NOT EXISTS " : "")
           ;

        if (database)
        {
            database->format(ostr, settings, state, frame);
            ostr << '.';
        }

        chassert(table);
        table->format(ostr, settings, state, frame);

        if (uuid != UUIDHelpers::Nil)
            ostr << " UUID " << quoteString(toString(uuid));

        chassert(attach || !has_attach_from_path);
        if (has_attach_from_path)
            ostr << " FROM " << quoteString(attach_from_path);

        if (attach_as_replicated.has_value())
        {
            if (attach_as_replicated.value())
                ostr << " AS REPLICATED";
            else
                ostr << " AS NOT REPLICATED";
        }

        formatOnCluster(ostr, settings);
    }
    else
    {
        String action = "CREATE";
        if (attach)
            action = "ATTACH";
        else if (replace_table && create_or_replace)
            action = "CREATE OR REPLACE";
        else if (replace_table)
            action = "REPLACE";

        /// Always DICTIONARY
        ostr << action << " DICTIONARY " << (if_not_exists ? "IF NOT EXISTS " : "");

        if (database)
        {
            database->format(ostr, settings, state, frame);
            ostr << '.';
        }

        chassert(table);
        table->format(ostr, settings, state, frame);

        if (uuid != UUIDHelpers::Nil)
            ostr << " UUID " << quoteString(toString(uuid));
        formatOnCluster(ostr, settings);
    }

    if (refresh_strategy)
    {
        ostr << settings.nl_or_ws;
        refresh_strategy->format(ostr, settings, state, frame);
    }

    if (auto to_table_id = getTargetTableID(ViewTarget::To))
    {
        ostr <<  " " << toStringView(Keyword::TO)
              << " "
              << (!to_table_id.database_name.empty() ? backQuoteIfNeed(to_table_id.database_name) + "." : "")
              << backQuoteIfNeed(to_table_id.table_name);
    }
    else if (targets && targets->hasTableASTWithQueryParams(ViewTarget::To))
    {
        auto to_table_ast = targets->getTableASTWithQueryParams(ViewTarget::To);

        chassert(to_table_ast);

        ostr << " " << toStringView(Keyword::TO) << " ";
        to_table_ast->format(ostr, settings, state, frame);
    }

    if (auto to_inner_uuid = getTargetInnerUUID(ViewTarget::To); to_inner_uuid != UUIDHelpers::Nil)
    {
        ostr << " " << toStringView(Keyword::TO_INNER_UUID)
                      << " " << quoteString(toString(to_inner_uuid));
    }

    bool should_add_empty = is_create_empty;
    auto add_empty_if_needed = [&]
    {
        if (!should_add_empty)
            return;
        should_add_empty = false;
        ostr << " EMPTY";
    };

    bool should_add_clone = is_clone_as;
    auto add_clone_if_needed = [&]
    {
        if (!should_add_clone)
            return;
        should_add_clone = false;
        ostr << " CLONE";
    };

    /// A query SETTINGS right after the storage (or its last TimeSeries target engine) is parsed back as that storage's,
    /// so then `AS table` goes after the storage and its targets, the other place the parser accepts it.
    const bool as_table_after_storage = storage && !comment && frame.parent_has_trailing_settings;
    auto write_as_table = [&]
    {
        add_empty_if_needed();
        add_clone_if_needed();
        ostr
            << " AS "
            << (!as_database.empty() ? backQuoteIfNeed(as_database) + "." : "") << backQuoteIfNeed(as_table);
    };

    if (!as_table.empty() && !as_table_after_storage)
        write_as_table();

    if (as_table_function)
    {
        if (columns_list && !columns_list->empty())
        {
            frame.expression_list_always_start_on_new_line = true;
            ostr << (settings.one_line ? " (" : "\n(");
            columns_list->format(ostr, settings, state, frame);
            ostr << (settings.one_line ? ")" : "\n)");
            frame.expression_list_always_start_on_new_line = false;
        }

        add_empty_if_needed();
        add_clone_if_needed();
        ostr << " AS ";
        as_table_function->format(ostr, settings, state, frame);
    }

    frame.expression_list_always_start_on_new_line = true;

    if (columns_list && !columns_list->empty() && !as_table_function)
    {
        ostr << (settings.one_line ? " (" : "\n(");
        columns_list->format(ostr, settings, state, frame);
        ostr << (settings.one_line ? ")" : "\n)");
    }

    frame.expression_list_always_start_on_new_line = true;

    if ((is_ordinary_view || is_materialized_view) && aliases_list && !as_table_function)
    {
        ostr << (settings.one_line ? " (" : "\n(");
        aliases_list->format(ostr, settings, state, frame);
        ostr << (settings.one_line ? ")" : "\n)");
    }

    if (dictionary_attributes_list)
    {
        ostr << (settings.one_line ? " (" : "\n(");
        if (settings.one_line)
            dictionary_attributes_list->format(ostr, settings, state, frame);
        else
            dictionary_attributes_list->formatImplMultiline(ostr, settings, state, frame);
        ostr << (settings.one_line ? ")" : "\n)");
    }

    frame.expression_list_always_start_on_new_line = false;

    if (storage)
        storage->format(ostr, settings, state, frame);

    if (auto * inner_storage = getTargetInnerEngine(ViewTarget::Inner))
    {
        ostr << " " << toStringView(Keyword::INNER);
        inner_storage->format(ostr, settings, state, frame);
    }

    if (auto * to_storage = getTargetInnerEngine(ViewTarget::To))
        to_storage->format(ostr, settings, state, frame);

    if (targets)
    {
        std::optional<UInt64> time_series_version;
        if (is_time_series_table)
            time_series_version = getTimeSeriesVersionForFormatting(*this);
        for (const auto & target : targets->targets)
        {
            /// `To` and `Inner` are formatted separately above (for materialized views).
            if ((target.kind != ViewTarget::To) && (target.kind != ViewTarget::Inner))
                ASTViewTargets::formatTarget(target, ostr, settings, state, frame, time_series_version);
        }
    }

    if (!as_table.empty() && as_table_after_storage)
        write_as_table();

    if (dictionary)
        dictionary->format(ostr, settings, state, frame);

    if (is_populate)
        ostr << " POPULATE";

    add_empty_if_needed();

    if (sql_security && sql_security->as<ASTSQLSecurity &>().type.has_value())
    {
        ostr << settings.nl_or_ws;
        sql_security->format(ostr, settings, state, frame);
    }

    if (comment)
    {
        ostr << settings.nl_or_ws << "COMMENT ";
        comment->format(ostr, settings, state, frame);
    }

    if (has_and_insert || has_as_insert)
    {
        ostr << settings.nl_or_ws;
        ostr << (has_and_insert ? "AND INSERT " : "AS INSERT ");

        if (insert_select)
        {
            if (settings_ast || frame.has_trailing_output_options)
            {
                ostr << "(";
                frame.parent_has_trailing_settings = false;
                frame.has_trailing_output_options = false;
                insert_select->format(ostr, settings, state, frame);
                ostr << ")";
            }
            else
            {
                insert_select->format(ostr, settings, state, frame);
            }

            if (!insert_format.empty())
                ostr << " FORMAT " << insert_format;
        }
        else if (insert_format == "Values")
        {
            ostr << "VALUES";
        }
        else if (!insert_format.empty())
        {
            ostr << "FORMAT " << insert_format;
        }
    }
    else if (select)
    {
        /// Emit CLONE for `CLONE AS SELECT`; the other CLONE shapes are handled in the branches above.
        add_clone_if_needed();
        ostr << settings.nl_or_ws;
        ostr << "AS ";

        /// When the query has trailing output options like SETTINGS, FORMAT, or INTO OUTFILE
        /// (either from this CREATE query or from an outer query like EXPLAIN),
        /// we must wrap the AS-select in parentheses. Otherwise the trailing
        /// SETTINGS clause would be consumed by `ParserSelectQuery` as part of the
        /// last SELECT in the UNION/INTERSECT chain during re-parsing, instead of
        /// remaining on the outer query — breaking the formatting roundtrip.
        /// The outer parentheses already protect against consumption, so
        /// clear the flags to prevent inner nodes from adding redundant parentheses.
        if (settings_ast || frame.has_trailing_output_options)
        {
            ostr << "(";
            frame.parent_has_trailing_settings = false;
            frame.has_trailing_output_options = false;
            select->format(ostr, settings, state, frame);
            ostr << ")";
        }
        else
        {
            select->format(ostr, settings, state, frame);
        }
    }
}

bool ASTCreateQuery::isParameterizedView() const
{
    if (is_ordinary_view && select && select->hasQueryParameters())
        return true;
    return false;
}

NameToNameMap ASTCreateQuery::getQueryParameters() const
{
    if (!select || !isParameterizedView())
        return {};

    return select->getQueryParameters();
}

StorageID ASTCreateQuery::getTargetTableID(ViewTarget::Kind target_kind) const
{
    if (targets)
        return targets->getTableID(target_kind);
    return StorageID::createEmpty();
}

bool ASTCreateQuery::hasTargetTableID(ViewTarget::Kind target_kind) const
{
    if (targets)
        return targets->hasTableID(target_kind);
    return false;
}

UUID ASTCreateQuery::getTargetInnerUUID(ViewTarget::Kind target_kind) const
{
    if (targets)
        return targets->getInnerUUID(target_kind);
    return UUIDHelpers::Nil;
}

bool ASTCreateQuery::hasInnerUUIDs() const
{
    if (targets)
        return targets->hasInnerUUIDs();
    return false;
}

ASTStorage * ASTCreateQuery::getTargetInnerEngine(ViewTarget::Kind target_kind) const
{
    if (targets)
        return targets->getInnerEngine(target_kind);
    return nullptr;
}

void ASTCreateQuery::setTargetInnerEngine(ViewTarget::Kind target_kind, ASTPtr storage_def)
{
    if (!targets)
        set(targets, make_intrusive<ASTViewTargets>());
    targets->setInnerEngine(target_kind, storage_def);
}

ASTColumns * ASTCreateQuery::getTargetInnerColumns(ViewTarget::Kind target_kind) const
{
    if (targets)
        return targets->getInnerColumns(target_kind);
    return nullptr;
}

void ASTCreateQuery::setTargetInnerColumns(ViewTarget::Kind target_kind, ASTPtr columns_ast)
{
    if (!targets)
        set(targets, make_intrusive<ASTViewTargets>());
    targets->setInnerColumns(target_kind, columns_ast);
}

bool ASTCreateQuery::isCreateQueryWithImmediateInsertSelect() const
{
    return (select || has_and_insert || has_as_insert) && !attach && !is_create_empty && !is_ordinary_view && (!is_materialized_view || is_populate);
}

void ASTCreateQuery::tryFindInputFunction(ASTPtr & input_function) const
{
    if (insert_select)
        ASTInsertQuery::tryFindInputFunction(insert_select, input_function);
    else if (select)
        ASTInsertQuery::tryFindInputFunction(select, input_function);
}

}
