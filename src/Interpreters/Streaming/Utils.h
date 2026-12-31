#pragma once

#include <Interpreters/Context_fwd.h>

#include <Parsers/IAST_fwd.h>

#include <Core/Names.h>
#include <Core/Streaming/Settings.h>

#include <DataTypes/DataTypePtr_fwd.h>

namespace DB
{

class ActionsDAG;
class Block;
class NamesAndTypesList;

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/// Whether a partition stayed inactive longer than the watermark idle timeout (never expires when the timeout is unset).
bool isIdleExpired(
    const std::chrono::steady_clock::time_point & now,
    const std::chrono::steady_clock::time_point & last_active,
    const TimeSettingsPtr & time_settings);

/// Resolves the watermark expression against the header columns and builds an executable DAG for it.
ActionsDAG buildWatermarkActionsDAG(
    const ASTPtr & watermark_expression,
    const Block & header,
    const ContextPtr & context);

/// Source columns the watermark expression depends on, derived from the analyzed expression (a raw AST walk would treat lambda-local names as storage columns).
Names collectWatermarkSourceColumns(
    const ASTPtr & watermark_expression,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context);

/// Whether a query reads a stream, directly or through a plain view. A view that reads a stream
/// hides the `STREAM` clause from the query that reads the view, so the definitions of referenced
/// views are followed transitively. `current_database` resolves unqualified view names.
bool queryReadsStream(const ASTPtr & ast, const ContextPtr & context, const String & current_database);

/// The type of the time attribute of a stream, null when the stream has none.
DataTypePtr tryGetTimeAttributeType(const StreamSettings & stream_settings, const StorageSnapshotPtr & storage_snapshot);

}
