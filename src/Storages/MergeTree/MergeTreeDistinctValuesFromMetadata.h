#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Names.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

/// Estimates the numbers of distinct values of `column_names` in `parts` from the metadata of the parts, see the
/// setting `estimate_distinct_values_from_metadata`. Returns the columns with an estimate:
/// - the first column of the primary key, from the values of the marks of the primary key index that is in memory;
/// - `LowCardinality` columns, from the dictionaries of the largest parts, which costs a read of a part;
/// - physical columns of scalar types outside of the sorting key with general purpose codecs whose compressed size is
///   known in at least one part (compact parts do not keep the sizes of their columns), from the compressed size. A
///   column compressed by the default codec of the parts gets an estimate only when that codec is a general purpose
///   one in every wide part and the table does not select codecs adaptively (`enable_adaptive_codec_selection`).
///
/// The declared codec of a column is the current one, and a codec-only `ALTER` does not rewrite the parts. So every
/// wide part with the column also has to store it by general purpose codecs: on a local disk by every compressed
/// frame of its data files, as adaptive codec selection picks the codec per frame and a part does not record whether
/// it was written with it; the frame headers are read once for a part
/// (`IMergeTreeDataPart::isColumnStoredWithGeneralPurposeCodecs`). On a remote disk, where that would be requests per
/// file, a part of a replicated table has to be written with the current metadata version instead, and a part of
/// another table is taken as declared. No other data is read.
UnorderedMapWithMemoryTracking<String, UInt64> estimateDistinctValuesFromMetadata(
    const RangesInDataParts & parts, const StorageMetadataPtr & metadata, const Names & column_names);

}
