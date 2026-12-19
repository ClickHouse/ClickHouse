#pragma once

#include "config.h"

#if USE_AVRO && USE_PARQUET

#include <Core/NamesAndTypes.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>

#include <optional>

namespace DB
{

/// The columns of the Avro schema `avro_schema` of a Hudi table, with the types that the Parquet reader infers from a
/// Parquet file that has this schema and no row group, under the format settings that the table reads its files with.
NamesAndTypesList getColumnsOfHudiAvroSchema(
    const String & avro_schema, const String & table_path, const std::optional<FormatSettings> & format_settings, const ContextPtr & context);

}

#endif
