#pragma once

#include <Parsers/StorageID.h>
#include <Parsers/IAST.h>
#include <IO/ReadBuffer.h>

class SipHash;

namespace Poco::JSON { class Object; }

namespace DB
{

class ReadBuffer;

/// INSERT query
class ASTInsertQuery : public IAST
{
public:
    StorageID table_id = StorageID::createEmpty();

    ASTPtr database;
    ASTPtr table;

    ASTPtr columns;
    String format;
    ASTPtr table_function;
    ASTPtr partition_by;
    ASTPtr settings_ast;

    ASTPtr select;
    /// INSERT ... RETURNING (SELECT ...): a query to run on top of the inserted blocks.
    ASTPtr returning;
    ASTPtr infile;
    ASTPtr compression;

    /// Data inlined into query
    const char * data = nullptr;
    const char * end = nullptr;

    /// Set when a transpiling parser (`ParserPolyglotQuery`) parsed this `INSERT` out of a transient
    /// buffer holding the transpiled query and therefore had to clear `data`/`end`: the statement does
    /// carry inline data, but only the server-side transpilation owns a live buffer for it. Whoever
    /// decides whether external data can still be streamed alongside the query must consult this flag -
    /// an `INSERT` that has no inline data at all keeps the ordinary streaming path.
    bool inline_data_owned_by_transpiled_query = false;

    /// Data from buffer to insert after inlined one - may be nullptr.
    mutable ReadBufferPtr tail = nullptr;

    bool async_insert_flush = false;

    String getDatabase() const;
    String getTable() const;

    void setDatabase(const String & name);
    void setTable(const String & name);

    bool hasInlinedData() const { return data || tail; }

    /// Try to find table function input() in SELECT part
    void tryFindInputFunction(ASTPtr & input_function) const;
    static void tryFindInputFunction(const ASTPtr & ast, ASTPtr & input_function);

    /** Get the text that identifies this element. */
    String getID(char delim) const override { return "InsertQuery" + (delim + table_id.database_name) + delim + table_id.table_name; }

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr clone() const override
    {
        auto res = make_intrusive<ASTInsertQuery>(*this);
        res->children.clear();

        if (database) { res->database = database->clone(); res->children.push_back(res->database); }
        if (table) { res->table = table->clone(); res->children.push_back(res->table); }
        if (columns) { res->columns = columns->clone(); res->children.push_back(res->columns); }
        if (table_function) { res->table_function = table_function->clone(); res->children.push_back(res->table_function); }
        if (partition_by) { res->partition_by = partition_by->clone(); res->children.push_back(res->partition_by); }
        if (settings_ast) { res->settings_ast = settings_ast->clone(); res->children.push_back(res->settings_ast); }
        if (select) { res->select = select->clone(); res->children.push_back(res->select); }
        if (returning) { res->returning = returning->clone(); res->children.push_back(res->returning); }
        if (infile) { res->infile = infile->clone(); res->children.push_back(res->infile); }
        if (compression) { res->compression = compression->clone(); res->children.push_back(res->compression); }

        return res;
    }

    QueryKind getQueryKind() const override { return async_insert_flush ? QueryKind::AsyncInsertFlush : QueryKind::Insert; }

protected:
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(nullptr, &database);
        f(nullptr, &table);
        f(nullptr, &columns);
        f(nullptr, &table_function);
        f(nullptr, &partition_by);
        f(nullptr, &settings_ast);
        f(nullptr, &select);
        f(nullptr, &returning);
        f(nullptr, &infile);
        f(nullptr, &compression);
    }

    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
};

}
