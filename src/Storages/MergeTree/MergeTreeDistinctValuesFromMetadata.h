#pragma once

#include <Core/Names.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

/// Estimates the effective numbers of distinct values of `column_names` in `parts` from the metadata of the parts, see
/// the setting `estimate_distinct_values_from_metadata`. Returns the columns with an estimate:
/// - the first column of the primary key (if it is not `Nullable`), from the values of the marks of the primary key
///   index, when the index of every part is in memory; the index is never read from disk;
/// - physical columns of scalar types outside of the sorting key with general purpose codecs whose compressed size is
///   known in at least one part, from the compressed size. A column compressed by the default codec of the parts gets
///   an estimate only when that codec is a general purpose one in every part with sizes. A table that selects codecs
///   adaptively (`enable_adaptive_codec_selection`) gets none by the compressed size: its blocks can be stored by
///   specialized codecs whatever codec is declared.
///
/// The estimate describes all rows of `parts`. The size of a column tells its number of distinct values only in a
/// Wide part on a local disk that stores the column by general purpose codecs. The declared codec of a column is the
/// current one, and a codec-only `ALTER` does not rewrite the parts, so the stored codec is taken from the header of
/// the first compressed frame of the data files of the column, read once for a part and only for the columns that
/// get an estimate by their sizes (`IMergeTreeDataPart::isColumnStoredWithGeneralPurposeCodecs`). No other data is
/// read. The rows of every other part count as a distinct value each (see `estimateDistinctValuesFromCompressedSize`):
/// of a Compact part, which does not keep the sizes of its columns; of a part without the column; of a part that
/// stores the column by another codec; and of a part on a remote disk, where reading the codec would be a request
/// per file. So a few such rows leave the estimate as it is, many of them make the column close to unique, and a
/// table that is on a remote disk as a whole gets no estimate.
UnorderedMapWithMemoryTracking<String, UInt64> estimateDistinctValuesFromMetadata(
    const DataPartsVector & parts, const StorageMetadataPtr & metadata, const Names & column_names);

}
