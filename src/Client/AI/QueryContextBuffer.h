#pragma once

#include <deque>
#include <Core/Block.h>
#include <base/types.h>

namespace DB
{

/// Buffers the queries recently executed in the interactive client session, together with a
/// token-frugal sample of their results (the first and the last formatted rows) and error
/// messages. The buffer serves two purposes for the embedded AI agent:
/// - it provides the agent with the context of what the user has been doing;
/// - it captures the outcome of the queries the agent itself runs through the client,
///   so the tool results can be reported back to the model.
class QueryContextBuffer
{
public:
    struct Entry
    {
        UInt64 seqno = 0;
        String query;
        String header;                  /// `name:Type` pairs of the result columns, tab-separated
        std::vector<String> head_lines; /// first rows of the result, formatted as TSV
        std::deque<String> tail_lines;  /// last rows of the result, formatted as TSV
        size_t result_rows = 0;
        double elapsed_seconds = 0.0;
        String error;                   /// exception message, empty on success
        bool cancelled = false;
        bool from_ai = false;           /// the query was initiated by the AI agent, not typed by the user
        bool finished = false;
    };

    static constexpr size_t max_entries = 12;
    static constexpr size_t head_rows = 10;
    static constexpr size_t tail_rows = 10;
    static constexpr size_t max_line_bytes = 500;
    static constexpr size_t max_query_bytes = 2000;
    static constexpr size_t max_error_bytes = 2000;

    /// Open a new entry. An entry left unfinished (e.g. after a lost connection) is closed as is.
    void startQuery(const String & query, bool from_ai);

    /// Sample a result block of the current query. Blocks with zero rows contribute the header only.
    void addBlock(const Block & block);

    /// Count the rows of a result of the current query whose blocks did not pass through the client
    /// (the server encoded it, see `--server-side-formatting`). They are not sampled.
    void addRowsWithoutSample(size_t rows);

    /// Attach an error message to the open entry. When there is no open entry (e.g. the query
    /// failed to parse and was never started), a standalone finished entry is created from
    /// `fallback_query`, marked with `from_ai` (whether the failed query was initiated by the
    /// AI agent rather than typed by the user; ignored when an open entry exists - it already
    /// carries the flag). The first recorded error wins; later calls for the same entry are ignored.
    void recordError(const String & fallback_query, const String & message, bool from_ai);

    /// Close the open entry.
    void finishQuery(double elapsed_seconds, bool cancelled);

    /// Close the open entry as it is, if there is one: for a query whose processing has ended
    /// without `finishQuery`, which is how a failed one ends. An entry left open would take the
    /// error of the next query that fails before it is started, and that query would be lost.
    void closeEntry();

    /// The sequence number of the latest entry ever opened, 0 when there was none. The numbers are
    /// not reused after `dropEntriesOfPreviousSession`, so an entry opened later is always newer.
    [[nodiscard]] UInt64 latestSeqno() const;

    /// Forget the entries of the previous session. Called when the client connects to the server
    /// again: the queries of the previous session, possibly on another server, are not the context
    /// of the new one. With `keep_open_entry` the open entry stays - the caller passes it when the
    /// query of that entry is being processed right now, so it is the connection of this very
    /// query that was established again, and the query runs on the new session. Otherwise the
    /// open entry is a leftover of a failed query of the previous session, and it is dropped
    /// like the finished ones.
    void dropEntriesOfPreviousSession(bool keep_open_entry);

    [[nodiscard]] bool empty() const { return entries.empty(); }

    /// The sequence number of the latest query the user typed, when that query has failed, and 0
    /// otherwise: when it succeeded or was cancelled, or when there is no query of the user (none
    /// was run, or they are forgotten - see `dropEntriesOfPreviousSession`). The queries the AI
    /// agent runs do not count: whatever the agent did after the query of the user has failed,
    /// that query is still the last one of the user. This is the query that `? fix` is about.
    [[nodiscard]] UInt64 failedLastUserQuerySeqno() const;

    /// Render the entries with seqno > since_seqno as text for the model.
    /// Entries initiated by the AI agent are skipped when `skip_ai_initiated` is set
    /// (the agent has already seen them as its own tool results).
    [[nodiscard]] String format(UInt64 since_seqno, bool skip_ai_initiated) const;

private:
    std::deque<Entry> entries;
    UInt64 next_seqno = 1;

    Entry * openEntry();
    static void formatEntry(const Entry & entry, WriteBuffer & out);
};

/// Format a whole block as tab-separated text with a `name:Type` header line, for feeding
/// query results to the model. The output is capped in rows and bytes; a truncation notice
/// is appended when the cap is hit.
String formatBlockAsTextForAI(const Block & block);

}
