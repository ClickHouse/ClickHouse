#pragma once

#include "config.h"

#if USE_BIGQUERY_STORAGE_API

#include <Core/Names.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/BigQuery/BigQueryClient.h>
#include <Storages/BigQuery/BigQueryConfiguration.h>
#include <Common/logger_useful.h>

#include <memory>

namespace DB
{

/// A read session of the BigQuery Storage Read API: a snapshot of a table, with the columns and the rows to
/// read chosen when it is created, which the server splits into streams that are read independently.
struct BigQueryReadSession
{
    /// "projects/{project}/locations/{location}/sessions/{session}"
    String name;
    /// The names of the streams. The server decides how many there are: at most as many as requested, and
    /// none if the table (or the selection) is empty.
    Strings streams;
    /// The schema of the record batches of every stream, as an encapsulated Arrow IPC `Schema` message.
    String arrow_schema;
    /// The estimates of the server, known before any row is read: the size of the data the session scans
    /// (what reading it to the end is billed for, not the size of the rows that pass the row restriction),
    /// and the number of rows in the table.
    Int64 estimated_total_bytes_scanned = 0;
    Int64 estimated_row_count = 0;
};

/// A client of the BigQuery Storage Read API (https://cloud.google.com/bigquery/docs/reference/storage),
/// which is a gRPC service: `CreateReadSession` and `ReadRows` of `google.cloud.bigquery.storage.v1.BigQueryRead`.
/// The rows are returned as Arrow record batches.
class BigQueryStorageReadClient
{
public:
    BigQueryStorageReadClient(
        const BigQueryConfiguration & configuration_, ContextPtr context_, std::shared_ptr<BigQueryTokenProvider> token_provider_);
    ~BigQueryStorageReadClient();

    /// Creates a session that reads `selected_fields` (top-level columns) of the rows that satisfy
    /// `row_restriction` (an SQL condition, empty for all rows), split into at most `max_stream_count` streams.
    [[nodiscard]] BigQueryReadSession createReadSession(const Names & selected_fields, const String & row_restriction, size_t max_stream_count) const;

    /// One stream of a session being read. The call is opened on the first `read` and reopened at the row the
    /// stream stopped at when the connection breaks, which is expected of long streams.
    class Stream
    {
    public:
        Stream(const BigQueryStorageReadClient & client_, String stream_name_);
        ~Stream();

        /// Reads the next Arrow record batch of the stream as an encapsulated Arrow IPC message.
        /// Returns false at the end of the stream, and when the stream is cancelled.
        bool read(String & record_batch);

        /// Aborts the call. Can be called from another thread while `read` is blocked.
        void cancel() noexcept;

    private:
        struct Impl;
        std::unique_ptr<Impl> impl;
    };

    [[nodiscard]] std::unique_ptr<Stream> readStream(const String & stream_name) const;

    /// The project the read sessions are created in and billed to.
    [[nodiscard]] const String & getParentProject() const { return parent_project; }

private:
    struct Channel;

    /// A channel of its own: a connection that is not shared with the other streams of the query.
    [[nodiscard]] std::shared_ptr<Channel> createChannel() const;

    BigQueryConfiguration configuration;
    ContextPtr context;
    std::shared_ptr<BigQueryTokenProvider> token_provider;
    String parent_project;
    /// "host:port" and whether the connection is encrypted, from `storage_api_url`.
    String target;
    bool use_tls = true;
    /// The CA certificates to verify the server with, in the PEM format: the ones the HTTPS clients of the server trust.
    String root_certificates;
    LoggerPtr log;
};

}

#endif
