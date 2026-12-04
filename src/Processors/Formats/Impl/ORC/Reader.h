#pragma once

#include <Processors/Formats/Impl/ORC/ColumnReader.h>
#include <Processors/Formats/Impl/ORC/SearchArgument.h>
#include <Processors/Formats/Impl/ORC/Vector.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

/// The reader of the ORC files: https://orc.apache.org/specification/ORCv1/

namespace DB::ORC
{

/// Random access to the file.
class InputStream
{
public:
    virtual ~InputStream() = default;

    [[nodiscard]] virtual UInt64 getLength() const = 0;
    /// Reads exactly `length` bytes at `offset`. Must be thread-safe if `readAsync` is used.
    virtual void read(void * buf, UInt64 length, UInt64 offset) = 0;
    /// Reads in the background. The default implementation reads synchronously.
    virtual std::future<void> readAsync(void * buf, UInt64 length, UInt64 offset);
    [[nodiscard]] virtual const std::string & getName() const = 0;
};

struct ReaderOptions
{
    /// Two ranges are read with one request if the gap between them is at most this size...
    UInt64 hole_size_limit = 8192;
    /// ... and the combined range is at most this size.
    UInt64 range_size_limit = 32 * 1024 * 1024;
    /// Read the statistics of the stripes together with the footer, because they will be used. Otherwise they are
    /// read when they are used first.
    bool read_stripe_statistics = false;
};

using RowGroupFilter = std::function<bool(const std::function<const Proto::ColumnStatistics *(UInt64)> &)>;

struct RowReaderOptions
{
    /// The ids of the columns to read, with the same semantics as in the reference implementation
    /// (see `selectColumnsByTypeIds`). If not set, all columns are read.
    std::optional<VectorWithMemoryTracking<UInt64>> include_types;
    /// Read only the stripes that start in `[range_offset, range_offset + range_length)`.
    UInt64 range_offset = 0;
    UInt64 range_length = std::numeric_limits<UInt64>::max();
    /// For the dictionary-encoded string columns, fill `EncodedStringVectorBatch`.
    bool enable_lazy_decoding = false;
    /// The time zone to show the values of the TIMESTAMP (not TIMESTAMP_INSTANT) columns in.
    std::string timezone_name = "GMT";
    std::shared_ptr<SearchArgument> search_argument;
    /// Used only with `search_argument`, for the row groups it does not skip: gets the statistics of
    /// a column of the row group by the column id (nullptr if none) and returns false to skip it.
    RowGroupFilter row_group_filter;
};

class RowReader;

class Reader
{
public:
    Reader(std::unique_ptr<InputStream> stream_, const ReaderOptions & options_);
    ~Reader();

    [[nodiscard]] const Type & getType() const { return *schema; }
    [[nodiscard]] UInt64 getNumberOfRows() const { return footer.number_of_rows; }
    [[nodiscard]] UInt64 getNumberOfStripes() const { return footer.stripes.size(); }
    [[nodiscard]] const Proto::StripeInformation & getStripe(size_t index) const { return footer.stripes.at(index); }
    static UInt64 getStripeLength(const Proto::StripeInformation & stripe) { return stripe.index_length + stripe.data_length + stripe.footer_length; }
    /// The number of rows in the stripes before the stripe `index`.
    [[nodiscard]] UInt64 getStripeFirstRow(size_t index) const { return stripe_first_rows.at(index); }

    [[nodiscard]] const Proto::Footer & getFooter() const { return footer; }
    [[nodiscard]] const Proto::PostScript & getPostScript() const { return postscript; }
    [[nodiscard]] CompressionKind getCompression() const { return postscript.compression; }
    /// Whether the bloom filters of the file were written by a version of the C++ writer
    /// that hashed the integers incorrectly (ORC-1024), so they must not be used.
    [[nodiscard]] bool hasBadBloomFilters() const;
    [[nodiscard]] UInt64 getCompressionBlockSize() const { return postscript.compression_block_size; }

    /// The statistics of the whole file, one per column.
    [[nodiscard]] const VectorWithMemoryTracking<Proto::ColumnStatistics> & getStatistics() const { return footer.statistics; }
    /// The statistics of the stripes, read on the first call. Can be empty. Not thread-safe.
    const Proto::Metadata & getMetadata();
    /// The statistics of the columns of the stripe, empty if the file does not have them for every stripe. Only the
    /// statistics of this stripe are parsed. Not thread-safe.
    [[nodiscard]] VectorWithMemoryTracking<Proto::ColumnStatistics> getStripeStatistics(size_t stripe_index);

    /// Reads the stripe footer. Not thread-safe.
    Proto::StripeFooter readStripeFooter(size_t stripe_index);

    std::unique_ptr<RowReader> createRowReader(const RowReaderOptions & options);

    /// Starts reading the data of the selected columns of the stripes in the background.
    void preBuffer(const VectorWithMemoryTracking<UInt32> & stripes, const VectorWithMemoryTracking<UInt64> & include_types);
    /// Releases the prefetched data that ends before `boundary`.
    void releaseBuffer(UInt64 boundary);

    /// A piece of the file in memory.
    struct Slice
    {
        std::shared_ptr<const PODArray<char>> holder;
        std::string_view data;
    };

    /// Reads the ranges `(offset, length)` of the file, from the prefetched data if possible.
    /// The adjacent ranges are coalesced according to the options.
    VectorWithMemoryTracking<Slice> readRanges(const VectorWithMemoryTracking<std::pair<UInt64, UInt64>> & ranges);

    /// Decompresses a whole metadata stream (a footer, an index).
    [[nodiscard]] std::string decompress(std::string_view data, const std::string & name) const;

private:
    void readTail();
    /// Reads and decompresses the metadata section and finds the statistics of the stripes in it, on the first call.
    void loadMetadata();

    struct CachedRange
    {
        UInt64 offset;
        UInt64 length;
        std::shared_ptr<PODArray<char>> buffer;
        std::future<void> future;
        bool ready = false;
    };

    /// Returns the ranges of the streams of the selected columns in the stripe, and the stripe footer.
    [[nodiscard]] VectorWithMemoryTracking<std::pair<UInt64, UInt64>> getStripeRanges(size_t stripe_index, const Proto::StripeFooter & stripe_footer, const VectorWithMemoryTracking<bool> & selected) const;

    std::unique_ptr<InputStream> stream;
    ReaderOptions options;
    Proto::PostScript postscript;
    UInt64 postscript_length = 0;
    Proto::Footer footer;
    VectorWithMemoryTracking<UInt64> stripe_first_rows;
    /// The metadata section has the statistics of every column of every stripe, so it can be much larger than
    /// the footer. As in the reference implementation, it is read only when the statistics are used, and the
    /// statistics of a stripe are parsed only when it is read. The data is kept here: compressed, if it was read
    /// together with the footer, and decompressed after `loadMetadata`, until `getMetadata` parses it.
    std::string metadata_data;
    /// The offset and the size of the statistics of each stripe in the decompressed `metadata_data`.
    std::optional<VectorWithMemoryTracking<std::pair<size_t, size_t>>> stripe_statistics_ranges;
    std::optional<Proto::Metadata> metadata;
    std::unique_ptr<Type> schema;

    std::mutex cache_mutex;
    ListWithMemoryTracking<CachedRange> cache;
};

/// Reads the rows of the selected stripes and columns in batches.
class RowReader
{
public:
    RowReader(Reader & reader_, const RowReaderOptions & options_);
    ~RowReader();

    [[nodiscard]] std::unique_ptr<ColumnVectorBatch> createRowBatch() const;

    /// Fills the batch with the next rows, at most `max_rows`. Returns false at the end.
    bool next(ColumnVectorBatch & batch, size_t max_rows);

    /// The type of the file with only the selected columns. The batches have this structure.
    [[nodiscard]] const Type & getSelectedType() const { return *selected_type; }

    /// The row number in the file of the first row of the batch filled by the last successful `next`.
    [[nodiscard]] UInt64 getRowNumber() const { return batch_first_row; }

private:
    class StripeStreamsImpl;

    void startNextStripe();
    void loadStripeIndex();
    [[nodiscard]] UInt64 numberOfRowGroups() const;
    void pickRowGroups();
    void seekToRowGroup(size_t row_group);
    [[nodiscard]] UInt64 advanceToNextRowGroup(UInt64 current_row) const;
    [[nodiscard]] UInt64 computeBatchSize(UInt64 requested, UInt64 current_row) const;
    [[nodiscard]] bool evaluateStatistics(const VectorWithMemoryTracking<Proto::ColumnStatistics> & stats, bool timestamps_shifted) const;
    [[nodiscard]] bool areTimestampsShifted(const DateLUTImpl & writer_timezone) const;
    [[nodiscard]] const DateLUTImpl & getWriterTimezone(const Proto::StripeFooter & stripe_footer) const;

    Reader & reader;
    RowReaderOptions options;
    VectorWithMemoryTracking<bool> selected_columns;
    std::unique_ptr<Type> selected_type;
    const DateLUTImpl & reader_timezone;

    UInt64 current_stripe = 0;
    UInt64 last_stripe = 0;
    UInt64 rows_in_current_stripe = 0;
    UInt64 current_row_in_stripe = 0;
    UInt64 batch_first_row = 0;
    bool file_statistics_evaluated = false;
    bool file_statistics_result = true;
    bool current_timestamps_shifted = false;

    std::unique_ptr<StripeStreamsImpl> stripe_streams;
    std::unique_ptr<ColumnReader> column_reader;

    /// For the predicate pushdown, by the column id.
    UnorderedMapWithMemoryTracking<UInt64, Proto::RowIndex> row_indexes;
    UnorderedMapWithMemoryTracking<UInt64, VectorWithMemoryTracking<std::shared_ptr<BloomFilter>>> bloom_filters;
    /// For each row group of the current stripe: zero if it is skipped, otherwise the row (in the
    /// stripe) of the next skipped row group or the number of rows in the stripe.
    VectorWithMemoryTracking<UInt64> next_skipped_rows;
};

}
