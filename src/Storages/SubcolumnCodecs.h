#pragma once

#include <DataTypes/Serializations/ISerialization.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

struct ColumnDescription;
class ColumnsDescription;
struct CodecValidationSettings;
class ICompressionCodec;
using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;

/// Validates the column codec and the subcolumn codecs of one column against its type and stores their
/// normalized forms. An ALIAS column has no codecs. A column has either a column codec or subcolumn codecs;
/// a declared subcolumn must exist, must not be inside another declared subcolumn, and must not be inside
/// a dynamic type (`JSON`, `Dynamic`, `Variant`).
void validateColumnCodecs(ColumnDescription & column, const CodecValidationSettings & validation_settings);

/// The same for every column that has a column codec or subcolumn codecs. Also checks that no column has the name
/// of a declared subcolumn.
void validateColumnCodecs(ColumnsDescription & columns, const CodecValidationSettings & validation_settings);

/// Codec declared for one stream of `column`: the codec of the declared subcolumn the stream belongs to,
/// otherwise the column codec, otherwise nullptr, which means the part default.
/// `substream_path` is the path of the stream from the column, as the serializations of the column and of its subcolumns
/// enumerate it.
ASTPtr getSubstreamCodecDescription(const ISerialization::SubstreamPath & substream_path, const ColumnDescription & column);

/// Whether a stream of `column` is compressed with a lossy codec (e.g. `SZ3`), so that the values read back
/// from a part differ from the values that were written to it.
bool hasLossyCodec(const ColumnDescription & column);

/// Whether the codecs of `column` encrypt any of its streams, each resolved as `MergeTree` writes it, with `Default` standing
/// for `current_default` (nullptr: the default codec). The streams of a `Dynamic` or `JSON` value get their data type only at
/// write time, so for them any alternative of a `FirstApplicable` counts. With `may_be_sparse`, the streams of a sparse
/// serialization of the column count too.
bool hasEncryptingCodec(const ColumnDescription & column, const CompressionCodecPtr & current_default, bool may_be_sparse);

/// Gives a column of a projection or a patch part (`part_column`) the codecs declared for the table column it stores,
/// adapted to the type of the part column. The writer of such a part keeps only their generic and encryption codecs.
/// `default_codec` is the default codec of the part, nullptr if unknown.
void setPartColumnCodecs(ColumnDescription & part_column, const ColumnDescription & table_column, const CompressionCodecPtr & default_codec);

/// The same for every column of `part_columns` that has a table column of the same name.
void setPartColumnCodecs(ColumnsDescription & part_columns, const ColumnsDescription & table_columns);

}
