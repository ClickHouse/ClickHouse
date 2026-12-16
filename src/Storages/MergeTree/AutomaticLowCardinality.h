#pragma once

#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/Serializations/SerializationInfo.h>

namespace DB
{

class ColumnsStatistics;
class MergeTreeData;
struct StorageInMemoryMetadata;

/// Automatic `LowCardinality` serialization: a `String`/`FixedString` column that has a cardinality
/// statistic (`uniq` or `uniq_v2`) with an estimate not exceeding @max_uniq_number_for_low_cardinality
/// is stored in dictionary-encoded form, while keeping its declared data type.
/// Returns the subset of @columns that qualifies. The feature is disabled when the threshold is zero.
/// The columns in @excluded_columns never qualify, see `getColumnsExcludedFromAutomaticLowCardinality`.
NameSet chooseColumnsForAutomaticLowCardinality(
    const NamesAndTypesList & columns,
    const ColumnsStatistics & statistics,
    UInt64 max_uniq_number_for_low_cardinality,
    const NameSet & excluded_columns);

/// The storage columns that must not be stored with automatic `LowCardinality` serialization, because
/// the server itself reads a subcolumn of them from the parts: a subcolumn used in the partition, sorting,
/// primary or sampling key (read by `FINAL` and by merges), in a skip index (read by `MATERIALIZE INDEX`), or
/// as a merging parameter of @data (the sign, version, `is_deleted` or summed columns, read by merges).
/// The substreams of the declared type of such a column do not exist in an encoded part.
NameSet getColumnsExcludedFromAutomaticLowCardinality(const StorageInMemoryMetadata & metadata, const MergeTreeData & data);

/// Appends the `LowCardinality` kind to the serialization infos of @column_names, creating the missing
/// entries. `SerializationInfoByName` creates entries only for columns eligible for sparse serialization,
/// and none at all when sparse serialization is disabled, while automatic `LowCardinality` does not depend
/// on sparse serialization, so the two settings are kept independent.
/// A column already chosen for sparse serialization is left alone: sparse is more efficient for it.
void appendAutomaticLowCardinalityKind(
    SerializationInfoByName & infos,
    const NamesAndTypesList & columns,
    const NameSet & column_names,
    const SerializationInfo::Settings & settings);

/// Removes the automatic `LowCardinality` kind inherited from the source parts of @columns and
/// re-derives the kind of each info from its accumulated data, so that sparse serialization can win
/// again. A merge or a rewrite calls it before `appendAutomaticLowCardinalityKind`, so that the kind of
/// the part being written is chosen from the current threshold and the current statistics instead of
/// being carried forward: lowering `max_uniq_number_for_low_cardinality` (including back to zero)
/// demotes an already encoded column on the next `OPTIMIZE FINAL` or `ALTER TABLE ... REWRITE PARTS`.
/// Only columns whose data is rewritten may be passed: a hardlinked column keeps its data files, hence
/// also its serialization.
void removeAutomaticLowCardinalityKind(
    SerializationInfoByName & infos,
    const NamesAndTypesList & columns);

}
