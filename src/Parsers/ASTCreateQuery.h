#pragma once

#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTTableOverrides.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Interpreters/StorageID.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTFunction;
class ASTSetQuery;
class ASTSelectWithUnionQuery;
struct CreateQueryUUIDs;


class ASTStorage : public IAST
{
public:
    ASTFunction * engine = nullptr;
    IAST * partition_by = nullptr;
    IAST * primary_key = nullptr;
    IAST * order_by = nullptr;
    IAST * sample_by = nullptr;
    IAST * ttl_table = nullptr;
    IAST * unique_key = nullptr;
    ASTSetQuery * settings = nullptr;

    String getID(char) const override { return "Storage definition"; }

    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    bool isExtendedStorageDefinition() const;

    /// True when the node carries no part of a storage definition at all. This happens after
    /// `InterpreterSetQuery::applySettingsFromQuery` moves every setting of a `SETTINGS` clause that
    /// came without an `ENGINE` onto the query context and drops the now-empty clause.
    bool isEmpty() const;

    /// Rebuild `children` in canonical order (engine, partition_by, primary_key, order_by, ...).
    /// Needed after moving primary_key from columns_list because `set()` always appends.
    void normalizeChildrenOrder();

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(reinterpret_cast<IAST **>(&engine), nullptr);
        f(&partition_by, nullptr);
        f(&primary_key, nullptr);
        f(&order_by, nullptr);
        f(&sample_by, nullptr);
        f(&ttl_table, nullptr);
        f(&unique_key, nullptr);
        f(reinterpret_cast<IAST **>(&settings), nullptr);
    }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;
};


class ASTExpressionList;

class ASTColumns : public IAST
{
public:
    ASTExpressionList * columns = nullptr;
    ASTExpressionList * codec_declarations = nullptr;
    ASTExpressionList * indices = nullptr;
    ASTExpressionList * constraints = nullptr;
    ASTExpressionList * projections = nullptr;
    IAST              * primary_key = nullptr;
    IAST              * primary_key_from_columns = nullptr;

    String getID(char) const override { return "Columns definition"; }

    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    bool empty() const
    {
        return (!columns || columns->children.empty()) && (!codec_declarations || codec_declarations->children.empty())
            && (!indices || indices->children.empty()) && (!constraints || constraints->children.empty())
            && (!projections || projections->children.empty());
    }

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(reinterpret_cast<IAST **>(&columns), nullptr);
        f(reinterpret_cast<IAST **>(&codec_declarations), nullptr);
        f(reinterpret_cast<IAST **>(&indices), nullptr);
        f(&primary_key, nullptr);
        f(reinterpret_cast<IAST **>(&constraints), nullptr);
        f(reinterpret_cast<IAST **>(&projections), nullptr);
        f(&primary_key_from_columns, nullptr);
    }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;
};


/// CREATE TABLE or ATTACH TABLE query
class ASTCreateQuery : public ASTQueryWithTableAndOutput, public ASTQueryWithOnCluster
{
public:
    /// Pointers (8 bytes each, grouped for alignment)
    ASTColumns * columns_list = nullptr;
    ASTExpressionList * aliases_list = nullptr; /// Aliases such as "(a, b)" in "CREATE VIEW my_view (a, b) AS SELECT 1, 2"
    ASTStorage * storage = nullptr;
    IAST * as_table_function = nullptr;
    ASTSelectWithUnionQuery * select = nullptr;
    ASTViewTargets * targets = nullptr;
    IAST * comment = nullptr;
    IAST * sql_security = nullptr;
    ASTTableOverrideList * table_overrides = nullptr; /// For CREATE DATABASE with engines that automatically create tables
    ASTExpressionList * dictionary_attributes_list = nullptr; /// attributes of dictionary
    ASTDictionary * dictionary = nullptr; /// dictionary definition (layout, primary key, etc.)
    ASTRefreshStrategy * refresh_strategy = nullptr; /// For CREATE MATERIALIZED VIEW ... REFRESH ...

    /// Strings
    String as_database;
    String as_table;
    String attach_from_path;

    /// Optional bool (3 states)
    std::optional<bool> attach_as_replicated = std::nullopt;

    /// Bit-packed bools (16 bools packed into 2 bytes instead of 16 bytes)
    bool attach : 1 = false;               /// Query ATTACH TABLE, not CREATE TABLE.
    bool if_not_exists : 1 = false;
    bool is_ordinary_view : 1 = false;
    bool is_materialized_view : 1 = false;
    bool is_time_series_table : 1 = false; /// CREATE TABLE ... ENGINE=TimeSeries() ...
    bool is_populate : 1 = false;
    bool is_create_empty : 1 = false;      /// CREATE TABLE ... EMPTY AS SELECT ...
    bool is_clone_as : 1 = false;          /// CREATE TABLE ... CLONE AS ...
    bool replace_view : 1 = false;         /// CREATE OR REPLACE VIEW
    bool has_uuid : 1 = false;             /// CREATE TABLE x UUID '...' with a non-`Nil` value (see `has_uuid_clause` for clause-presence tracking)
    /// Parser saw an explicit `UUID '...'` clause, true even when the value is `Nil`.
    /// Deliberately outside the tree hash: formatting prints the clause only when `uuid` is not `Nil`
    /// (and many places - `SHOW CREATE`, `system.tables`, backups - zero `uuid` for display), so a hash
    /// that depended on this flag would differ from the hash of the reparsed formatted query and
    /// `ATTACH TABLE t UUID '00000000-0000-0000-0000-000000000000'` would raise `Inconsistent AST
    /// formatting` in a debug build. The only pair of queries that collide because of that -
    /// an explicit `Nil` clause and no clause at all - never both execute: `ATTACH` rejects the
    /// former, and for `CREATE` the clause carries no meaning.
    bool has_uuid_clause : 1 = false;
    bool has_inner_uuid_clause : 1 = false; /// Parser saw an explicit `TO INNER UUID '...'` clause
    bool is_dictionary : 1 = false;        /// CREATE DICTIONARY
    bool attach_short_syntax : 1 = false;
    bool replace_table : 1 = false;
    bool create_or_replace : 1 = false;
    bool has_attach_from_path : 1 = false; /// Whether attach_from_path is set

    /** Get the text that identifies this element. */
    String getID(char delim) const override;

    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams & params) const override
    {
        return removeOnCluster<ASTCreateQuery>(clone(), params.default_database);
    }

    bool isView() const { return is_ordinary_view || is_materialized_view; }

    bool isParameterizedView() const;

    NameToNameMap getQueryParameters() const;

    bool supportSQLSecurity() const { return is_ordinary_view || is_materialized_view; }

    QueryKind getQueryKind() const override { return QueryKind::Create; }

    /// Generates a random UUID for this create query if it's not specified already.
    /// The function also generates random UUIDs for inner target tables if this create query implies that
    /// (for example, if it's a `CREATE MATERIALIZED VIEW` query with an inner storage).
    void generateRandomUUIDs();

    /// Removes UUID from this create query.
    /// The function also removes UUIDs for inner target tables from this create query (see also generateRandomUUID()).
    /// It also resets the UUIDs of the columns, so that a formatted query without any identity can be compared
    /// or re-created (see also `resetColumnUUIDs`).
    void resetUUIDs();

    /// Drop the UUIDs of the columns only, keeping the table UUID (used to hide `COLUMN_UUID` from
    /// `SHOW CREATE TABLE` and `system.tables.create_table_query`). This includes the clauses inside
    /// table-function structure strings unless `reset_table_function_structures` is false.
    void resetColumnUUIDs(bool reset_table_function_structures = true) const;

    /// Give a fresh random UUID to every column that does not have one yet.
    void generateColumnRandomUUIDs() const;

    /// Returns information about a target table.
    /// If that information isn't specified in this create query (or even not allowed) then the function returns an empty value.
    StorageID getTargetTableID(ViewTarget::Kind target_kind) const;
    bool hasTargetTableID(ViewTarget::Kind target_kind) const;
    UUID getTargetInnerUUID(ViewTarget::Kind target_kind) const;
    bool hasInnerUUIDs() const;
    ASTStorage * getTargetInnerEngine(ViewTarget::Kind target_kind) const;
    void setTargetInnerEngine(ViewTarget::Kind target_kind, ASTPtr storage_def);
    ASTColumns * getTargetInnerColumns(ViewTarget::Kind target_kind) const;
    void setTargetInnerColumns(ViewTarget::Kind target_kind, ASTPtr columns_ast);

    bool is_materialized_view_with_external_target() const { return is_materialized_view && hasTargetTableID(ViewTarget::To); }
    bool is_materialized_view_with_inner_table() const { return is_materialized_view && !hasTargetTableID(ViewTarget::To); }

    bool isCreateQueryWithImmediateInsertSelect() const;

protected:
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(reinterpret_cast<IAST **>(&columns_list), nullptr);
        f(reinterpret_cast<IAST **>(&aliases_list), nullptr);
        f(reinterpret_cast<IAST **>(&storage), nullptr);
        f(reinterpret_cast<IAST **>(&targets), nullptr);
        f(&as_table_function, nullptr);
        f(reinterpret_cast<IAST **>(&select), nullptr);
        f(&comment, nullptr);
        f(&sql_security, nullptr);
        f(reinterpret_cast<IAST **>(&refresh_strategy), nullptr);
        f(reinterpret_cast<IAST **>(&table_overrides), nullptr);
        f(reinterpret_cast<IAST **>(&dictionary_attributes_list), nullptr);
        f(reinterpret_cast<IAST **>(&dictionary), nullptr);
    }
};

}
