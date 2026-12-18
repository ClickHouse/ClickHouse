#pragma once

namespace DB
{

struct QueryFlags
{
    bool internal = false; /// If true, this query is caused by another query and thus needn't be registered in the ProcessList.
    /// If true, the query was written by the user even though it is executed as an `internal` query, i.e. it is not
    /// initiated by the server itself. Subqueries of `PARALLEL WITH` are like that: they are re-executed as nested
    /// queries, but their text comes from the user. Such queries must be subject to all the restrictions of a regular
    /// user query, in particular to access checks - `internal` alone must never be treated as a permission to skip them.
    bool user_initiated = false;
    bool distributed_backup_restore = false; /// If true, this query is a part of backup restore.
    bool parse_query_from_initial_buffer = false; /// If true, do not read more data while parsing the query. The remaining input can be streaming insert data.
    /// If true, parse only the main query text without parser limits. Auxiliary expressions, such as
    /// query-construction settings, continue to use the limits from the query context.
    bool parse_server_owned_query_without_limits = false;
    /// If true, the main query text is SQL that this server formatted from an already parsed AST (e.g. a
    /// distributed DDL entry replayed by `DDLWorker`), so only the `max_query_size` limit is lifted for
    /// parsing it: the formatted text may be longer than what the initiator typed, while the parser depth
    /// and backtracks limits, the `dialect` and every other setting keep applying as they are.
    /// Unlike `parse_server_owned_query_without_limits` this does not touch the query context's settings,
    /// so `max_query_size` keeps its other meanings (e.g. the size limit of the resulting table metadata).
    bool parse_server_formatted_query_text = false;
    bool background = false; /// If true, this query is the background run scheduled by executeQueryInBackground.
    /// If true, `INSERT ... RETURNING` is rejected right after parsing, before its input format is created: creating the
    /// format can already read the data. The native protocol sets it for the formatted data encoding.
    bool reject_insert_returning = false;
    /// If true, the data of an `INSERT` may continue after the data inline in the query text, and only the query itself
    /// can read the rest: such an `INSERT` cannot run in the background. The native protocol sets it for the formatted
    /// data encoding, where the client sends the rest of the data only when the query asks for it.
    bool data_may_follow_query_text = false;
    /// If true, the initiator of a query to a `Replicated` database runs its own copy of the entry as the submitting user.
    /// Otherwise the copy runs with the full access of the DDL worker. The other replicas run only the entries that
    /// succeeded on the initiator. So the query is checked as it would be on a local database.
    bool run_as_submitting_user = false;
    /// If true, `QueryResultDetails::result_column_origins` is filled for `SELECT` queries, so that a protocol
    /// can report which table column each result column comes from (e.g. the MySQL protocol does).
    bool collect_result_column_origins = false;
    /// If true, the URL of the HTTP request sets `http_response_headers`, so the value of the query is not the one of
    /// the session even if it is equal to it.
    bool http_response_headers_from_request = false;
};

}
