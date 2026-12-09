#pragma once

#include "config.h"

#if USE_BIGQUERY_STORAGE_API

#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/BigQuery/BigQueryClient.h>
#include <Storages/BigQuery/BigQueryConfiguration.h>
#include <Storages/BigQuery/BigQuerySchema.h>
#include <Common/logger_useful.h>

namespace DB
{

/// Reads a BigQuery table through the Storage Read API (the setting `bigquery_use_storage_read_api`).
///
/// One read session is created for the query. It is told the columns the query reads (`selected_fields`)
/// and the part of the filter of the query that BigQuery evaluates the same way as ClickHouse does
/// (`row_restriction`), which the server uses to skip partitions and clustered blocks. The server splits
/// the session into streams, at most as many as the query has threads for, and they are read in parallel,
/// each as a sequence of Arrow record batches that the native Arrow reader decodes into columns.
class ReadFromBigQueryStorage final : public SourceStepWithFilter
{
public:
    ReadFromBigQueryStorage(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader output_header_,
        BigQueryConfiguration configuration_,
        std::shared_ptr<BigQueryTokenProvider> token_provider_,
        BigQueryFields fields_,
        size_t max_block_size_,
        size_t num_streams_,
        LoggerPtr log_);

    [[nodiscard]] String getName() const override { return "ReadFromBigQuery"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    /// The condition sent to BigQuery, or an empty string if no part of the filter is pushed down.
    [[nodiscard]] String getRowRestriction() const;

    const BigQueryConfiguration configuration;
    const std::shared_ptr<BigQueryTokenProvider> token_provider;
    /// The fields of the columns of the output header, in its order.
    const BigQueryFields fields;
    const size_t max_block_size;
    const size_t num_streams;
    const LoggerPtr log;
};

}

#endif
