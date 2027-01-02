#pragma once

#include <Common/PODArray.h>
#include "config.h"

#if USE_VORTEX

#include <Core/Block.h>
#include <Core/NamesAndTypes.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>
#include <Processors/Formats/Impl/Vortex/VortexFFIHelpers.h>
#include <Common/Logger.h>

#include <string>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
struct FormatFilterInfo;
class ExpressionActions;
}

namespace DB::Vortex
{

/// A part of the row policy or of PREWHERE that the scan does not apply exactly. ClickHouse evaluates it on the rows the
/// scan returns.
struct VortexFilterStep
{
    std::shared_ptr<const ExpressionActions> actions;
    String column_name;
    /// False if the step only computes columns and keeps every row.
    bool filter = true;
};

/// What one Vortex scan is asked to do: which columns to read and which rows to keep. Everything
/// the query pipeline pushes into the format ends up here, translated into the library's terms,
/// before `FFI_VortexScanOptions` is filled from it.
struct VortexScanPlan
{
    /// The top-level file fields to read, in header order. Empty means no column of the file is
    /// needed and only the row count matters.
    VectorWithMemoryTracking<std::string> column_names;

    /// The conjuncts the scan applies, or null. Those of the row policy and PREWHERE are exact. Those of WHERE and the
    /// threshold of `ORDER BY ... LIMIT` may keep more rows, ClickHouse applies them again.
    VortexExpressionPtr filter;

    // Row selection to read. If present, set to FilterInfo's rows_to_read.
    const PaddedPODArray<UInt64, 4096>* rows_to_read = nullptr;

    /// The filter compares the rows with the threshold of `ORDER BY ... LIMIT`.
    bool has_top_k_threshold = false;

    /// How much of the WHERE condition the filter carries, for logs and `ProfileEvents`.
    size_t filter_conjuncts_total = 0;
    size_t filter_conjuncts_pushed = 0;

    /// The row policy, `additional_table_filters`, then PREWHERE.
    VectorWithMemoryTracking<VortexFilterStep> filter_steps;
    /// The inputs of `filter_steps` that are not in the header. They are read and removed after the steps.
    NamesAndTypesList step_inputs;
    /// Conjuncts of the row policy and PREWHERE that the filter applies exactly.
    size_t exact_conjuncts = 0;
};

VortexScanPlan planVortexScan(
    const Block & header,
    const ArrowIPC::ArrowSchema & file_schema,
    const FormatFilterInfo * filter_info,
    const FormatSettings & format_settings,
    const LoggerPtr & log);

}

#endif
