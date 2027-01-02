#pragma once

#include <Formats/ColumnMapping.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadBuffer.h>
#include <Processors/Formats/InputFormatErrorsLogger.h>
#include <Core/Field.h>
#include <Core/Names.h>
#include <Common/PODArray.h>
#include <IO/WriteBuffer.h>
#include <base/types.h>
#include <Processors/ISource.h>
#include <Interpreters/Context_fwd.h>

#include <absl/functional/function_ref.h>

#include <functional>
#include <optional>


namespace DB
{

class BlockMissingValues;
struct SelectQueryInfo;
class ColumnMapper;
struct RelativePathWithMetadata;

using ColumnMappingPtr = std::shared_ptr<ColumnMapping>;
using ColumnMapperPtr = std::shared_ptr<ColumnMapper>;
using IColumnFilter = PaddedPODArray<UInt8>;

/// Most (all?) file formats have a natural order of rows within the file.
/// But our format readers and query pipeline may reorder or filter rows. This struct is used to
/// propagate the original row numbers, e.g. for _row_number virtual column or for iceberg
/// positional deletes.
///
/// Warning: we currently don't correctly update this info in most transforms. E.g. things like
/// LimitTransform and SortingTransform logically should remove this ChunkInfo, but don't; we don't
/// have a mechanism to systematically find all code sites that would need to do that or to detect
/// if one was missed. (FilterTransform can optionally update it, but only when explicitly told to
/// via `update_row_numbers_info`; by default it leaves it untouched like the others.)
/// So this is only used in a few specific situations, and the builder of query pipeline must be
/// careful to never put a step that uses this info after a step that breaks it.
///
/// If row numbers in a chunk are consecutive, this contains just the first row number.
/// If row numbers are not consecutive as a result of filtering, this additionally contains the mask
/// that was used for filtering, from which row numbers can be recovered.
struct ChunkInfoRowNumbers : public ChunkInfo
{
    explicit ChunkInfoRowNumbers(size_t row_num_offset_, std::optional<IColumnFilter> applied_filter_ = std::nullopt);

    [[nodiscard]] Ptr clone() const override;

    const size_t row_num_offset;
    /// If nullopt, row numbers are consecutive.
    /// If not empty, the number of '1' elements is equal to the number of rows in the chunk;
    /// row i in the chunk has row number:
    /// row_num_offset + {index of the i-th '1' element in applied_filter}.
    std::optional<IColumnFilter> applied_filter;
};

/// Indices of row groups (or stripes) in a file.
using RowGroupIndices = VectorWithMemoryTracking<size_t>;

/// Structure for storing information about buckets that IInputFormat needs to read.
struct FileBucketInfo
{
    FileBucketInfo() = default;
    FileBucketInfo(const FileBucketInfo &) = default;
    FileBucketInfo & operator=(const FileBucketInfo &) = default;

    virtual void serialize(WriteBuffer & buffer, size_t protocol_version) const = 0;
    virtual void deserialize(ReadBuffer & buffer, size_t protocol_version) = 0;
    [[nodiscard]] virtual String getIdentifier() const = 0;
    [[nodiscard]] virtual String getFormatName() const = 0;
    [[nodiscard]] virtual std::shared_ptr<FileBucketInfo> filterByMatchingRowGroups(const RowGroupIndices & matching_row_groups) const = 0;
    /// The rows of the bucket, if they are known without reading the file.
    [[nodiscard]] virtual std::optional<size_t> getNumRows() const { return std::nullopt; }

    virtual ~FileBucketInfo() = default;
};
using FileBucketInfoPtr = std::shared_ptr<FileBucketInfo>;

/// The rows of all buckets, if known.
std::optional<size_t> getNumRowsOfBuckets(const VectorWithMemoryTracking<FileBucketInfoPtr> & buckets);

/// Interface for splitting a file into buckets.
struct IBucketSplitter
{
    /// Splits a file into buckets using the given read buffer and format settings.
    /// Returns information about the resulting buckets (see the structure above for details).
    virtual VectorWithMemoryTracking<FileBucketInfoPtr> splitToBuckets(
        size_t bucket_size,
        ReadBuffer & buf,
        const RelativePathWithMetadata & object,
        const FormatSettings & format_settings_,
        const ContextPtr & context) = 0;

    /// Splits a file into at most `max_buckets` buckets of similar size, to be read in parallel by
    /// separate input formats within one query. Unlike `splitToBuckets`, the buckets may carry state
    /// that is not serialized, e.g. the parsed file metadata, so that their readers don't have to
    /// read it again. `object_with_metadata` identifies the version of the file for the format's
    /// metadata cache, as in `FormatFactory::getInputWithMetadata`. Returns less than two buckets if
    /// the file can't be split. The buckets are ordered from the largest.
    virtual VectorWithMemoryTracking<FileBucketInfoPtr> splitForParallelReading(
        size_t max_buckets,
        ReadBuffer & buf,
        const FormatSettings & format_settings_,
        const std::optional<RelativePathWithMetadata> & object_with_metadata,
        const ContextPtr & context) = 0;

    virtual VectorWithMemoryTracking<FileBucketInfoPtr> splitByByteRanges(size_t /*bucket_size*/, size_t /*file_size*/, const VectorWithMemoryTracking<UInt64> & /*split_offsets*/)
    {
        return {};
    }

    virtual ~IBucketSplitter() = default;
};
using BucketSplitter = std::shared_ptr<IBucketSplitter>;

/** Input format is a source, that reads data from ReadBuffer.
  */
class IInputFormat : public ISource
{
protected:

    /// Note: implementations should prefer to drain this ReadBuffer to the end if it's not seekable
    /// (unless it would cause too much extra IO). That's because `in` may be reading HTTP POST data
    /// from the socket, and if not all data is read then the connection can't be reused for later
    /// HTTP requests (keepalive).
    ReadBuffer * in [[maybe_unused]] = nullptr;
    bool need_utf_bom_detection = false;
    bool utf_replace_invalid_sequences = true;

public:
    void setNeedUTFBOMDetection(bool value, bool replace_invalid_sequences = true)
    {
        need_utf_bom_detection = value;
        utf_replace_invalid_sequences = replace_invalid_sequences;
    }
    bool getNeedUTFBOMDetection() const { return need_utf_bom_detection; }

    /// ReadBuffer can be nullptr for random-access formats.
    IInputFormat(SharedHeader header, ReadBuffer * in_);

    Chunk generate() override;

    void onFinish() override;

    /// All data reading from the read buffer must be performed by this method.
    virtual Chunk read() = 0;

    virtual void setBucketsToRead(const FileBucketInfoPtr & buckets_to_read);
    /// Prepares the format to read the next input. Called only for formats registered with
    /// `supports_reset_parser` (see `FormatFactory::registerInputFormat`), which must reset every
    /// per-input field; other formats are created anew for each input.
    virtual void resetParser();
    bool supportsResetParser() const { return supports_reset_parser; }
    void setSupportsResetParser(bool value) { supports_reset_parser = value; }

    virtual void setReadBuffer(ReadBuffer & in_);
    virtual void resetReadBuffer() { in = nullptr; resetOwnedBuffers(); }

    ReadBuffer & wrapReadBufferForBOMIfNeeded(ReadBuffer & in_);

protected:
    void setReadBufferWithoutBOMWrapping(ReadBuffer & in_) { in = &in_; }

public:

    virtual const BlockMissingValues * getMissingValues() const { return nullptr; }

    /// The values that the input did not have. Unlike `getMissingValues`, which marks the values that take the `DEFAULT` expression
    /// of their column, also when the format does not report them for that because `input_format_defaults_for_omitted_fields` is disabled.
    virtual const BlockMissingValues * getOmittedValues() const { return getMissingValues(); }

    /// Must be called from ParallelParsingInputFormat after readSuffix
    ColumnMappingPtr getColumnMapping() const { return column_mapping; }
    /// Must be called from ParallelParsingInputFormat before readPrefix
    void setColumnMapping(ColumnMappingPtr column_mapping_) { column_mapping = column_mapping_; }

    /// Set the number of rows that was already read in
    /// parallel parsing before creating this parser.
    virtual void setRowsReadBefore(size_t /*rows*/) {}

    /// Sets the serialization hints for the columns. It allows to create columns
    /// in custom serializations (e.g. Sparse) for parsing and avoid extra conversion.
    virtual void setSerializationHints(const SerializationInfoByName & /*hints*/) {}

    /// See ReadFromFormatInfo::map_columns_read_by_keys. A format may ignore it and read the whole maps.
    virtual void setMapColumnsReadByOneSide(const NameSet & /*by_keys*/, const NameSet & /*by_values*/) {}

    /// The approximate number of bytes per row that the caller adds to every chunk of this format after reading it, e.g. the
    /// constant columns that the schema transform of a data lake materializes. A format that bounds the size of its chunks
    /// by the memory limit counts them too. Must be called before the first read.
    virtual void setBytesPerRowAddedAfterReading(size_t /*bytes*/) {}

    /// `FormatFilterInfo::column_mapper`, for a format whose creator does not receive the `FormatFilterInfo`.
    virtual void setColumnMapper(const ColumnMapperPtr & /*column_mapper*/) {}

    /// Not by value: if the insertion throws, `buffer` must stay with the caller, since this format still reads it.
    template <typename Buffer>
    void addBuffer(std::unique_ptr<Buffer> && buffer) { owned_buffers.emplace_back(std::move(buffer)); }

    void setErrorsLogger(const InputFormatErrorsLoggerPtr & errors_logger_) { errors_logger = errors_logger_; }

    virtual size_t getApproxBytesReadForChunk() const { return 0; }

    /// Number of rows skipped because of `input_format_allow_errors_num` / `input_format_allow_errors_ratio`
    /// since the last `resetParser`.
    virtual size_t getNumSkippedRowsWithErrors() const { return 0; }

    /// The approximate number of rows that the format read to produce the last chunk, including the rows that it
    /// filtered out, e.g. by `PREWHERE`. 0 if the format does not count them: then the rows of the chunk count.
    virtual size_t getApproxRowsReadForChunk() const { return 0; }

    /// The approximate numbers of rows and bytes that the format read after its last chunk, but returned in no
    /// chunk, e.g. the last row groups of a Parquet file, if `PREWHERE` filtered out all their rows. They count as
    /// read once the format has returned all its chunks.
    virtual std::pair<size_t, size_t> getApproxRowsAndBytesReadAfterLastChunk() const { return {0, 0}; }

    /// The approximate number of rows that the format will read from its input, once it knows it, e.g. a Parquet file
    /// after its footer is read: the rows of the row groups left after pruning. `std::nullopt` if the format can't tell,
    /// doesn't know yet, or may still skip some of the rows: the total rows to read of the progress bar must not be too high,
    /// because `max_rows_to_read` and `max_estimated_execution_time` check it.
    virtual std::optional<size_t> getApproxTotalRowsToRead() const { return std::nullopt; }

    /// Query parameters make sense only for the Values format, where the data may contain expressions.
    virtual void setQueryParameters(const NameToNameMap & /*parameters*/) {}

    virtual void needOnlyCount() { need_only_count = true; }

    virtual void prefetch() {}

    virtual std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> getMatchedBuckets() const { return std::nullopt; }

    /// Set a callback that produces an additional explanation to attach to the message of a
    /// parse-error exception thrown while reading. It is used for INSERT queries to compare the
    /// structure of the data being inserted with the expected structure and report a mismatch.
    /// The callback receives the number of the row the parser had reached when the error was thrown
    /// (see getRowsReachedOnParseError), so the explanation can be derived from the data the parser
    /// actually read rather than from rows it never reached.
    /// The callback must return an empty string when there is nothing to report.
    /// A wrapper that reads through another input format without calling its own `generate` forwards
    /// the callback to the wrapped format, which is where the parse errors are thrown.
    virtual void setParseErrorDiagnosticProvider(std::function<String(std::optional<size_t>)> provider)
    {
        parse_error_diagnostic_provider = std::move(provider);
    }

    /// For the parse-error diagnostic above: the 1-based number of the input row the parser had
    /// reached when the error was thrown, counting the row whose parsing failed. Row-based formats
    /// override this, and `ParallelParsingInputFormat` propagates the value from the child parser
    /// whose unit failed (its segmenting thread reads ahead of the parsers, but the child parsers
    /// count rows globally); `nullopt` means the format cannot tell, in which case the diagnostic
    /// falls back to sampling the data without a row bound.
    [[nodiscard]] virtual std::optional<size_t> getRowsReachedOnParseError() const { return std::nullopt; }

    /// The number of header rows (skipped first lines, column names, column types) read by `readPrefix`.
    /// They are not counted as data rows by the parser, but the file segmentation engine of
    /// `ParallelParsingInputFormat` counts them in the row offsets of the later units.
    [[nodiscard]] virtual size_t getNumberOfHeaderRows() const { return 0; }

    /// How many of the rows passed to `setRowsReadBefore` were header rows rather than data rows
    /// (see getNumberOfHeaderRows). The row numbers reported in parse errors exclude them, so they
    /// match the numbers reported when the same data is parsed without `ParallelParsingInputFormat`.
    virtual void setHeaderRowsReadBefore(size_t /*rows*/) {}

    /// TopN dynamic filtering with `FormatTopKFilterInfo::track_row_group_best_values`: for a bucket skipped by
    /// the threshold, even after it returned some rows, the bound of its statistics; for another bucket which
    /// returned rows, the best value of the sort column among these rows, in the query's order. A bucket whose
    /// best value is beyond the final threshold holds no row of the result.
    virtual VectorWithMemoryTracking<std::pair<size_t, Field>> getTopKBestValuesOfBuckets() const { return {}; }

    /// Whether the format has applied TopN dynamic filtering (`FormatFilterInfo::top_k_filter`) to the
    /// rows it read. A format can decline it per file, e.g. when the file does not store the sort column.
    virtual bool isTopKFilterApplied() const { return false; }
    /// The format skipped row groups or pages of the file by a JOIN runtime filter (`FormatFilterInfo::join_runtime_filter_predicate`).
    [[nodiscard]] virtual bool isJoinRuntimeFilterApplied() const { return false; }
    /// Whether the rows returned for this file were built from statistics (`FormatFilterInfo::min_max_from_statistics`).
    virtual bool isMinMaxFromStatisticsApplied() const { return false; }
    /// Called after the file was read, if its version provably did not change during the read.
    virtual void cacheFilterColumnStatistics() {}

protected:
    ReadBuffer & getReadBuffer() const { chassert(in); return *in; }

    virtual Chunk getChunkForCount(size_t rows);

    ColumnMappingPtr column_mapping{};

    InputFormatErrorsLoggerPtr errors_logger;

    bool need_only_count = false;

private:
    void resetOwnedBuffers();

    VectorWithMemoryTracking<std::unique_ptr<ReadBuffer>> owned_buffers;

    bool supports_reset_parser = false;

    /// See setParseErrorDiagnosticProvider.
    std::function<String(std::optional<size_t>)> parse_error_diagnostic_provider;
};

using InputFormatPtr = std::shared_ptr<IInputFormat>;

/// Whether an exception thrown while reading the data of an `INSERT` is worth explaining with the
/// schema-mismatch diagnostic (see `IInputFormat::setParseErrorDiagnosticProvider`). Besides genuine
/// parse errors (`isParseError`) it covers `CANNOT_PARSE_TEXT`, which is thrown when a format that
/// decodes a typed source column (`Native`, `Arrow`, `Parquet`, `ORC`, ...) casts it into the
/// destination type, e.g. a source `String` into `UInt8`.
bool isInsertDataErrorWorthExplaining(int code);

class Exception;

/// If `e` is worth explaining (`isInsertDataErrorWorthExplaining`), compute the schema-mismatch
/// explanation with `make_description` and attach it to `e`. The explanation is best-effort: a
/// failure while it is computed or attached (e.g. exceeding the memory limit) is ignored, so the
/// original exception is preserved. Shared by every place that explains `INSERT` parse errors.
/// `make_description` is a non-owning `absl::FunctionRef`, so passing a lambda does not allocate
/// (unlike converting it to `std::function`), and nothing can throw before the guard is entered.
void tryAddInsertDataSchemaMismatchDescription(Exception & e, absl::FunctionRef<String()> make_description) noexcept;

}
