#pragma once

#include <bit>

#include <Columns/ColumnsNumber.h>
#include <Common/PODArray.h>
#include <Processors/Formats/Impl/ArrowGeoTypes.h>
#include <Processors/Formats/Impl/Parquet/ReadCommon.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace DB
{
class IDataType;
class StringValueFilter;
class ITopKThresholdTracker;
}

namespace DB::Parquet
{

struct PageDecoderInfo;

/// Unpacks `count` values of `bit_width` bits each, stored back to back starting at bit
/// `bit_offset` of `in`, least significant bits first, as in Parquet's bit-packed encodings.
/// The values must lie within [`in`, `in_end`). The input does not have to be padded: the values
/// whose 9-byte loads would cross `in_end` are unpacked from a zero-padded copy of the tail.
/// Instantiated for `UInt32` and `UInt64`.
template <typename T>
void unpackBits(const UInt8 * in, const UInt8 * in_end, size_t bit_offset, size_t bit_width, T * out, size_t count);

/// TopN dynamic filtering of a `String` sort column whose empty value the filter rejects: a value beyond the threshold
/// of the top-K heap never reaches the result (the threshold only moves towards it), so it is decoded as an empty string
/// without copying its data, and the filter drops the row. Shared by all readers of the column within one query.
struct TopKStringBound
{
    std::shared_ptr<const ITopKThresholdTracker> tracker;
    bool ascending = true;

    /// The threshold as seen by one reader; refreshed when the tracker publishes a new one.
    struct Snapshot
    {
        /// `ITopKThresholdTracker::getVersion` at which `value` was taken; 0 if no threshold was taken yet.
        UInt64 version = 0;
        String value;
    };

    /// Updates `snapshot` if the tracker has a newer threshold. Returns whether `snapshot` holds a threshold.
    bool refresh(Snapshot & snapshot) const;

    /// Whether the value is beyond the threshold of `snapshot`. A value equal to the threshold is not:
    /// it may still enter the heap on the other sort columns. Bytewise, like `ColumnString::compareAt`.
    bool isBeyond(const Snapshot & snapshot, const char * data, size_t size) const
    {
        int cmp = std::string_view(data, size).compare(snapshot.value);
        return ascending ? cmp > 0 : cmp < 0;
    }
};

struct Dictionary
{
    enum class Mode
    {
        Uninitialized,

        /// `data` is just an array of values, value_size bytes each.
        FixedSize,
        /// `data` contains strings with 4-byte length prefixes, `offsets` points to the end of each string.
        StringPlain,
        /// `col` has the values. Use col->index to extract requested values.
        /// This is slow because IColumn::index creates a new column, but we want to append to an
        /// existing one, so we end up copying values twice.
        /// Maybe we should refactor IColumn::index to append to a column; then we can remove FixedSize mode.
        Column,
    };

    Mode mode = Mode::Uninitialized;
    size_t value_size = 0; // if fixed_size
    PaddedPODArray<UInt32> offsets; // if !fixed_size
    size_t count = 0;

    /// If not empty, `string_value_filter_mask[i]` says whether the i-th dictionary entry matches
    /// the string filter from PREWHERE; `index` materializes empty strings for non-matching entries.
    /// Filled by `buildStringValueFilterMask`, only for `StringPlain` mode.
    PaddedPODArray<UInt8> string_value_filter_mask;
    /// The filter the mask was built from (shared by all readers of the column within the query).
    /// `index` reports its statistics to it and stops applying the mask when the filter disables
    /// itself, same as the non-dictionary decoding paths.
    const StringValueFilter * string_value_filter = nullptr;
    /// Rows decided by `string_value_filter_mask` and not yet reported to `string_value_filter`.
    /// A report per RLE run would cost more than reading the run, so the rows are reported in
    /// batches, see `accountStringValueFilterRows`.
    size_t string_value_filter_rows_checked = 0;
    size_t string_value_filter_rows_replaced = 0;
    size_t string_value_filter_bytes_skipped = 0;

    /// Points into `col`, or `decompressed_buf`, or into Prefetcher's memory (kept alive by dictionary_page_prefetch).
    std::span<const char> data;

    PaddedPODArray<char> decompressed_buf;
    ColumnPtr col;

    /// `TopKStringBound` per entry, only in `StringPlain` mode: `index` materializes the excluded entries as empty strings.
    struct TopKMask
    {
        /// Owned by the reader's column info, which outlives the dictionary.
        const TopKStringBound * bound = nullptr;
        /// `count` entries; `mask[i]` is 0 if the i-th entry is beyond the threshold of `version`.
        PaddedPODArray<UInt8> mask;
        /// `ITopKThresholdTracker::getVersion` of the threshold the mask was built from; 0 if not built yet.
        UInt64 version = 0;
        /// Values decoded through the dictionary since `mask` was last built.
        size_t values_since_build = 0;
        /// Values gathered through the current `mask`, and how many of them it replaced.
        size_t values_with_mask = 0;
        size_t replaced_with_mask = 0;
    };
    std::unique_ptr<TopKMask> top_k;

    /// The per-entry mask `index` applies: `string_value_filter_mask` or `top_k`, never both.
    enum class EntryMask : UInt8
    {
        None,
        StringValueFilter,
        TopK,
    };
    EntryMask entry_mask = EntryMask::None;

    /// Allocates the mask (nothing excluded), see `decodedFootprintUpperBound`. Only in `StringPlain` mode.
    void initTopKMask(const TopKStringBound & bound);
    /// Called before `num_values` values are gathered through the top-K mask. Rebuilds it for a newer threshold once `count`
    /// values were decoded since the last build. Once it replaced none of `count` values, the rest of the chunk goes without it.
    void refreshTopKMask(const TopKStringBound & bound, size_t num_values);

    void reset();
    [[nodiscard]] bool isInitialized() const;
    [[nodiscard]] double getAverageValueSize() const;
    /// Memory owned by the decoded dictionary (the decompression buffer, string offsets, and the
    /// decoded `col`), excluding `data` which only points into one of those or into prefetcher memory.
    [[nodiscard]] size_t allocatedBytes() const;
    /// `use_string_value_filter` = false gathers the raw values even when a `string_value_filter_mask`
    /// was built, and does not report the observed selectivity to the shared `StringValueFilter`.
    /// It is used by the dictionary materialization done for row-group pruning, which visits every
    /// distinct value exactly once: letting it feed `updateStats` would make the adaptive disable be
    /// driven by the dictionary's value mix instead of the row frequencies the scan actually sees.
    void index(const ColumnUInt32 & indexes_col, IColumn & out, bool use_string_value_filter = true);
    /// Append the values at the given dictionary indexes to `out`. Same as `index`, from a plain
    /// array; `index` delegates here. The indexes must be within bounds.
    void appendIndexes(const UInt32 * indexes, size_t n, IColumn & out, bool use_string_value_filter = true);
    /// Append the value at dictionary index `idx` to `out`, `n` times. Used by the fused
    /// decode-and-index path (`PageDecoder::decodeAndIndex`) to turn an RLE run of a repeated
    /// index into a bulk fill, instead of expanding the run into explicit indexes and gathering
    /// them one by one.
    /// The whole run references a single dictionary entry, so a `string_value_filter_mask` is
    /// consulted once for the entire run, and the run is accounted in the filter statistics as a
    /// whole - the adaptive disable covers repeated runs exactly as it covers explicit indexes.
    void appendRepeated(size_t idx, size_t n, IColumn & out);
    /// Adds rows to the pending statistics and reports them to `string_value_filter` every
    /// `StringValueFilter::MAX_VALUES_BETWEEN_STATS_UPDATES` rows.
    void accountStringValueFilterRows(size_t checked, size_t replaced, size_t bytes_skipped);
    /// Reports the pending statistics. Called once per decoded column subchunk: a subchunk read
    /// through a filter calls `index` / `decodeAndIndex` once per passing row range.
    void flushStringValueFilterStats();
    void decode(parq::Encoding::type encoding, const PageDecoderInfo & info, size_t num_values, std::span<const char> data_, const IDataType & raw_decoded_type);
    /// Checks every dictionary entry against the filter, see `string_value_filter_mask`.
    /// `num_rows` is the number of rows expected to consult the mask, or 0 to credit every entry with a single row.
    /// Does not build the mask if the filter disables itself meanwhile.
    void buildStringValueFilterMask(const StringValueFilter & filter, size_t num_rows);

    /// Upper bound on `allocatedBytes()` after `decode()` with the given arguments, computed from the
    /// page header *before* decoding anything. Lets a memory-bounded caller (the dictionary-filter
    /// pruning path in `Reader::decodeDictionaryPage`) reject an oversized dictionary before `decode()`
    /// transiently materializes it, so the pruning path never overshoots its budget even momentarily.
    /// `page_payload_size` is the size of the payload `decode()` will see, i.e. the size of the `data_`
    /// span: the *decompressed* page size for a compressed column chunk, the on-disk page size for an
    /// `UNCOMPRESSED` one. It must never be the compressed size of a compressed page: those bytes live
    /// in the prefetch buffer and are accounted separately by the caller, so charging them here would
    /// double-count them. `codec` is the column chunk's compression codec, which decides whether the
    /// payload is materialized in `decompressed_buf` at all (see `Reader::decodeDictionaryPageImpl`).
    /// `builds_entry_mask` says whether `buildStringValueFilterMask` or `initTopKMask` will be called after
    /// `decode()`, allocating a per-entry mask on top (only in `StringPlain` mode; never both).
    /// Must be kept in sync with `decode()`, `buildStringValueFilterMask()` and `initTopKMask()`.
    static size_t decodedFootprintUpperBound(
        parq::CompressionCodec::type codec, parq::Encoding::type encoding, const PageDecoderInfo & info,
        size_t num_values, size_t page_payload_size, const IDataType & raw_decoded_type, bool builds_entry_mask);
};

struct PageDecoder
{
    virtual void skip(size_t num_values) = 0;
    /// Value `i` passes `filter` if `filter[filter_offset + i]` is nonzero (not necessarily 1).
    virtual void decode(size_t num_values, IColumn & col, const UInt8 * filter, size_t filter_offset) = 0;

    /// Fused decode-and-gather for dictionary-encoded data pages: append the *dictionary values*
    /// at the decoded indexes directly to `out`, without materializing the indexes as a column.
    /// An RLE run of a repeated index becomes a single dictionary lookup and a bulk fill, and
    /// bit-packed indexes are gathered from a small stack buffer, saving a full write + read pass
    /// over an indexes column (most values in typical files sit in RLE runs). Returns false if
    /// this decoder (or this dictionary mode) does not support the fusion; the caller then falls
    /// back to `decode` into an indexes column + `Dictionary::index`.
    virtual bool decodeAndIndex(size_t /*num_values*/, Dictionary & /*dictionary*/, IColumn & /*out*/) { return false; }

    explicit PageDecoder(std::span<const char> data_) : data(data_.data()), end(data_.data() + data_.size()) {}
    virtual ~PageDecoder() = default;

    const char * data = nullptr;
    const char * end = nullptr;

    void requireRemainingBytes(size_t n) const
    {
        if (size_t(end - data) < n)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of page data");
    }
};

void memcpyIntoColumn(const char * data, size_t num_values, size_t value_size, IColumn & col);

struct FixedSizeConverter
{
    /// Encoded value size in bytes. E.g. 4 for INT32, or string length for FIXED_LEN_BYTE_ARRAY.
    size_t input_size = 0;

    /// If true, we can just memcpy into IColumn::insertRawUninitialized instead of calling
    /// convertColumn.
    [[nodiscard]] virtual bool isTrivial() const { return false; }

    /// Whether `convertColumn` may throw on a value.
    [[nodiscard]] virtual bool canThrow() const { return !isTrivial(); }

    virtual void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const
    {
        chassert(isTrivial());
        memcpyIntoColumn(data.data(), num_values, input_size, col);
    }

    /// Decodes min/max value from parquet Statistics or ColumnIndex.
    /// Called separately for min (with is_max=false) and max (is_max=true).
    /// Returns std::nullopt if the value can't be decoded; the caller then keeps the corresponding
    /// range bound at +-infinity. Returns a Null Field if reading a chunk that holds the value throws;
    /// then none of the chunk's statistics may be used.
    /// Called only if PageDecoderInfo::allow_stats is true, which SchemaConverter sets only after
    /// carefully checking that min/max stats are usable in this situation (either no type
    /// conversion is needed, or the Field is converted afterwards -
    /// see PageDecoderInfo::cast_stats_to_output_type).
    [[nodiscard]] virtual std::optional<Field> convertField(std::span<const char> /*data*/, bool /*is_max*/) const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FixedSizeConverter subclass doesn't support decoding Field");
    }

    /// True if convertField can return a Null Field, so a chunk is bounded only if both its min and max are known.
    [[nodiscard]] virtual bool statsNeedBothBounds() const { return false; }

    /// True if the stored min is greater than the stored max in the column's sort order.
    [[nodiscard]] virtual bool statsInverted(std::span<const char> /*min*/, std::span<const char> /*max*/) const { return false; }

    virtual ~FixedSizeConverter() = default;
};

struct StringConverter
{
    /// If true, the output is ColumnString, and no special conversion is needed.
    [[nodiscard]] virtual bool isTrivial() const { return false; }

    /// i-th string is range [offsets[static_cast<ssize_t>(i) - 1], offsets[i]-separator_bytes) in `chars`.
    /// `offsets[-1]` must be valid and is not necessarily 0.
    /// Does no range checks, the caller must ensure that `offsets` are valid and `chars` are long enough:
    /// they contain all the strings, but not necessarily the separator after the last one.
    /// The memory after `chars` is not necessarily readable.
    virtual void convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn &) const = 0;
    [[nodiscard]] virtual std::optional<Field> convertField(std::span<const char> /*data*/, bool /*is_max*/) const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "StringConverter subclass doesn't support decoding Field");
    }

    virtual ~StringConverter() = default;
};

/// We choose PageDecoder implementation in two steps:
///  1. during schema conversion we create PageDecoderInfo (this should be in schema conversion
///     because that's where column type and data type are decided, and they should match the
///     decoder type);
///  2. after reading page header, the Encoding becomes known, and we create a PageDecoder.
struct PageDecoderInfo
{
    parq::Type::type physical_type{};

    /// Postprocessing of decoded values. Exactly one of these is set, depending on physical_type.
    std::shared_ptr<FixedSizeConverter> fixed_size_converter;
    std::shared_ptr<StringConverter> string_converter;

    /// True if we can parse and use min/max from parquet Statistics.
    /// False if type hint requires a nontrivial cast that's either not monotonic or not supported.
    ///
    /// E.g. if the parquet file has column `x String`, but we read it as `file(..., 'x Int64')`, we
    /// silently auto-cast data from String to Int64 (by parsing number as text); but we can't do the
    /// same for min/max stats because String min/max is not the same as Int64 min/max (e.g. "10" < "9").
    /// So we have a small allowlist of type conversions (dispatched in SchemaConverter).
    bool allow_stats = false;

    /// True if we can use the bloom filter and the dictionary page to skip row groups.
    bool allow_hash_filters = false;

    /// If true, we need to call tryConvertFieldToType on the output of
    /// FixedSizeConverter/StringConverter's convertField.
    /// The conversion is from type PrimitiveColumnInfo::decoded_type to the column's type in the
    /// output block (the type that KeyCondition compares the Field against), as provided to
    /// decodeField.
    /// E.g. if the file has timestamps in ms, but the requested type is DateTime64(6), IntConverter
    /// will output Decimal64 Field with scale 3, then tryConvertFieldToType will rescale it to scale 6.
    ///
    /// SchemaConverter sets this only for type pairs where tryConvertFieldToType was audited to
    /// behave exactly like the castColumn that is later applied to the data: monotonic, with the
    /// same rounding (so the converted min/max still bound the converted values), and returning
    /// Null on overflow (then we leave the bound at infinity) rather than clamping or wrapping.
    /// E.g. this wouldn't be correct for Time64 output type: its cast wraps values around by day,
    /// non-monotonically, while tryConvertFieldToType just rescales.
    bool cast_stats_to_output_type = false;

    /// True if we can decompress the whole page directly into IColumn's memory.
    bool canReadDirectlyIntoColumn(parq::Encoding::type, size_t /*num_values*/, IColumn &, std::span<char> & out) const;

    /// [data, end) must be padded, i.e. have at least PADDING_FOR_SIMD bytes of readable memory
    /// before `data` and after `end`.
    /// `num_values` is the number of values in the page (including nulls), an upper bound of the number of encoded values.
    /// If `string_value_filter` is not nullptr, string values that do not match it may be decoded
    /// as empty strings (used for substring search conditions pushed down from PREWHERE).
    /// If `top_k_bound` is not nullptr, string values beyond its threshold may be decoded as empty strings.
    std::unique_ptr<PageDecoder> makeDecoder(
        parq::Encoding::type, std::span<const char> data, size_t num_values, const StringValueFilter * string_value_filter = nullptr,
        const TopKStringBound * top_k_bound = nullptr) const;

    /// Decode a min/max value from Statistics.
    /// If not supported, allow_stats is false, or the value doesn't survive the conversion to
    /// `final_output_type` (see cast_stats_to_output_type), leaves `out` unchanged.
    /// Returns false if none of the chunk's statistics may be used (see FixedSizeConverter::convertField).
    bool decodeField(std::span<const char> data, bool is_max, const IDataType & decoded_type, const IDataType & final_output_type, Field & out) const;

    /// Checked before decodeField, which can leave an out-of-range bound at infinity and so hide the inversion.
    [[nodiscard]] bool statsInverted(std::span<const char> min, std::span<const char> max) const;
};


/// Little-endian numbers: INT32, INT64, FLOAT, DOUBLE, or a wide integer in a FIXED_LEN_BYTE_ARRAY.
struct NumberConverter : public FixedSizeConverter
{
    [[nodiscard]] bool isTrivial() const override { return std::endian::native == std::endian::little || input_size == 1; }
    [[nodiscard]] bool canThrow() const override { return false; }

    void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const override;
};

/// Input physical type: BOOLEAN, INT32, or INT64.
/// input_size in {1, 4, 8}.
/// Output column type: [U]Int{8,16,32,64}.
/// Output Field type: [U]Int64, IPv4, or Decimal{32,64}.
struct IntConverter : public NumberConverter
{
    bool input_signed = true;

    /// Cast to an integer of this size (in bytes). If nullopt, leave input_size.
    /// Only allowed if input_size is 4.
    std::optional<size_t> output_size;

    /// The output type is `Bool`: a nonzero value is read as 1, and so is a nonzero statistic.
    bool output_bool = false;

    /// These determine the type of Field produced by convertField (when parsing min/max stats).
    /// No effect on convertColumn - it just copies bytes and doesn't care what they mean.
    std::optional<UInt32> field_decimal_scale; // Decimal{32,64}(scale)
    bool field_ipv4 = false; // IPv4
    bool field_timestamp_from_millis = false; // convert DateTime64(3) to DateTime
    bool field_datetime = false; // DateTime; the cast saturates values above UINT32_MAX
    bool field_signed = true; // Int64, otherwise UInt64
    /// If not Ignore, it's a date column and we should range-check it.
    FormatSettings::DateTimeOverflowBehavior date_overflow_behavior = FormatSettings::DateTimeOverflowBehavior::Ignore;
    /// Only used when date_overflow_behavior is not Ignore: the requested output type is Date rather
    /// than Date32, so range-check against the narrower [0, DATE_LUT_MAX_DAY_NUM] window. The final
    /// cast of the decoded Int32 column to Date narrows to UInt16 without checks, so an unchecked
    /// extended Date32 value would wrap into an unrelated in-range Date.
    bool date_target_is_date = false;
    /// Same idea for a DateTime output type: the final context-less cast ignores
    /// `date_time_overflow_behavior` and wraps day numbers whose midnight does not fit into
    /// DateTime, so range-check against the [0, MAX_DATETIME_DAY_NUM] window of ToDateTimeImpl.
    bool date_target_is_datetime = false;
    /// Same idea for a DateTime64 output type, except that its window is scale-dependent: the cast clamps whole
    /// seconds the target scale cannot represent, and a scale-9 DateTime64 stops at 2262-04-11, far below the
    /// Date32 upper bound. Holds the day range of the requested DateTime64 type, when the output is one.
    std::optional<std::pair<Int32, Int32>> date_target_datetime64_day_range;

    /// The allowed day-number window of the requested output type, and its name for error messages.
    [[nodiscard]] std::pair<Int32, Int32> dateTargetDayRange() const;
    [[nodiscard]] String dateTargetTypeName() const;

    [[nodiscard]] bool isTrivial() const override
    {
        return NumberConverter::isTrivial() && !output_size.has_value()
            && date_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Ignore;
    }
    [[nodiscard]] bool canThrow() const override { return date_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw; }

    void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const override;
    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
    [[nodiscard]] bool statsInverted(std::span<const char> min, std::span<const char> max) const override;

    [[nodiscard]] bool statsNeedBothBounds() const override
    {
        return date_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw;
    }

private:
    /// The stored value, sign-extended to 64 bits if `input_signed`.
    [[nodiscard]] UInt64 loadValue(std::span<const char> data) const;
};

/// Input physical type: FLOAT or DOUBLE.
/// Output column type: Float{32,64}.
/// Output Field type: Float{32,64}.
template <typename T>
struct FloatConverter : public NumberConverter
{
    FloatConverter() { input_size = sizeof(T); }

    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
};

extern template struct FloatConverter<float>;
extern template struct FloatConverter<double>;

/// FIXED_LEN_BYTE_ARRAY[2] as float16 (not to be confused with bfloat16) -> Float32.
struct Float16Converter : public FixedSizeConverter
{
    Float16Converter() { input_size = 2; }

    void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const override;
};

/// FIXED_LEN_BYTE_ARRAY -> any fixed-size type
struct FixedStringConverter : public FixedSizeConverter
{
    [[nodiscard]] bool isTrivial() const override { return true; }

    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
};

struct UUIDConverter : public FixedSizeConverter
{
    UUIDConverter() { input_size = 16; }

    void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const override;
};

struct TrivialStringConverter : public StringConverter
{
    [[nodiscard]] bool isTrivial() const override { return true; }

    void convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn & col) const override;
    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
};

/// A thing that byteswaps and sign-extends integers up to 64 bytes long.
/// It's a struct (instead of a function) to allow precalculating some values if input size is fixed.
/// (I didn't test whether this precalculation actually improves performance.)
template <typename T>
struct BigEndianHelper
{
    size_t value_offset = 0;
    T value_mask = 0;
    T sign_mask = 0;
    T sign_extension_mask = 0;

    explicit BigEndianHelper(size_t input_size);

    /// Mask off extra bytes, reverse bytes, sign-extend.
    void fixupValue(T & x) const;

    /// Reads `sizeof(T)` bytes from `data`, which is more than the value. The caller checks that they are readable.
    T convertPaddedValue(const char * data) const;
    [[nodiscard]] T convertUnpaddedValue(std::span<const char> data) const;
};

extern template struct BigEndianHelper<Int32>;
extern template struct BigEndianHelper<Int64>;
extern template struct BigEndianHelper<Int128>;
extern template struct BigEndianHelper<Int256>;
extern template struct BigEndianHelper<Int512>;

/// Input physical type: FIXED_LEN_BYTE_ARRAY.
/// Output column type: Decimal<T>, where T = Int{32,64,128,256,512}.
/// Output Field type: Decimal<T>.
template <typename T>
struct BigEndianDecimalFixedSizeConverter : public FixedSizeConverter
{
    /// (Input and output scale must match, we don't do scale conversion here.)
    UInt32 scale = 0;

    BigEndianHelper<T> helper;

    /// If input_size < sizeof(T), it means only the *last* (least-significant) input_size bytes of
    /// each value are encoded. The remaining most-significant bytes should be filled by sign-extension.
    BigEndianDecimalFixedSizeConverter(size_t input_size_, UInt32 scale_) : scale(scale_), helper(input_size_)
    {
        input_size = input_size_;
    }

    void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const override;
    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
};

extern template struct BigEndianDecimalFixedSizeConverter<Int32>;
extern template struct BigEndianDecimalFixedSizeConverter<Int64>;
extern template struct BigEndianDecimalFixedSizeConverter<Int128>;
extern template struct BigEndianDecimalFixedSizeConverter<Int256>;
extern template struct BigEndianDecimalFixedSizeConverter<Int512>;

/// Input physical type: a `DECIMAL`-annotated `FIXED_LEN_BYTE_ARRAY`.
/// Output column and `Field` type: `T`, where `T` is `Int128`, `UInt128`, `Int256`, `UInt256`, `Int512`, or `UInt512`.
/// Values are range-checked instead of truncating leading sign-extension bytes.
template <typename T>
struct BigEndianDecimalWideIntegerConverter : public FixedSizeConverter
{
    explicit BigEndianDecimalWideIntegerConverter(size_t input_size_)
    {
        chassert(input_size_ > 0);
        input_size = input_size_;
    }

    void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const override;
    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
};

extern template struct BigEndianDecimalWideIntegerConverter<Int128>;
extern template struct BigEndianDecimalWideIntegerConverter<UInt128>;
extern template struct BigEndianDecimalWideIntegerConverter<Int256>;
extern template struct BigEndianDecimalWideIntegerConverter<UInt256>;
extern template struct BigEndianDecimalWideIntegerConverter<Int512>;
extern template struct BigEndianDecimalWideIntegerConverter<UInt512>;

/// Input physical type: a `DECIMAL`-annotated `BYTE_ARRAY`.
/// Output column and `Field` type: `T`, where `T` is `Int128`, `UInt128`, `Int256`, `UInt256`, `Int512`, or `UInt512`.
/// Values are range-checked instead of truncating leading sign-extension bytes.
template <typename T>
struct BigEndianDecimalWideIntegerStringConverter : public StringConverter
{
    void convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn & col) const override;
    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
};

extern template struct BigEndianDecimalWideIntegerStringConverter<Int128>;
extern template struct BigEndianDecimalWideIntegerStringConverter<UInt128>;
extern template struct BigEndianDecimalWideIntegerStringConverter<Int256>;
extern template struct BigEndianDecimalWideIntegerStringConverter<UInt256>;
extern template struct BigEndianDecimalWideIntegerStringConverter<Int512>;
extern template struct BigEndianDecimalWideIntegerStringConverter<UInt512>;

/// Input physical type: BYTE_ARRAY.
/// Output column type: Decimal<T>, where T = Int{32,64,128,256,512}.
/// Output Field type: Decimal<T>.
template <typename T>
struct BigEndianDecimalStringConverter : public StringConverter
{
    UInt32 scale = 0;

    explicit BigEndianDecimalStringConverter(UInt32 scale_) : scale(scale_) {}

    void convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn & col) const override;
    [[nodiscard]] std::optional<Field> convertField(std::span<const char> data, bool /*is_max*/) const override;
};

extern template struct BigEndianDecimalStringConverter<Int32>;
extern template struct BigEndianDecimalStringConverter<Int64>;
extern template struct BigEndianDecimalStringConverter<Int128>;
extern template struct BigEndianDecimalStringConverter<Int256>;
extern template struct BigEndianDecimalStringConverter<Int512>;

struct Int96Converter : public FixedSizeConverter
{
    /// Output is `DateTime64(scale)` ticks, rounded toward zero, or down if `round_down`. A value outside the range
    /// that type holds is clamped to it with Saturate, otherwise throws.
    FormatSettings::DateTimeOverflowBehavior overflow_behavior = FormatSettings::DateTimeOverflowBehavior::Ignore;
    UInt32 scale = 9;
    bool round_down = false;

    Int96Converter();

    void convertColumn(std::span<const char> data, size_t num_values, IColumn & col) const override;
};

struct GeoConverter : public StringConverter
{
    GeoColumnMetadata geo_metadata;
    bool precise_float_parsing = true;

    GeoConverter(const GeoColumnMetadata & geo_metadata_, bool precise_float_parsing_)
        : geo_metadata(geo_metadata_), precise_float_parsing(precise_float_parsing_) {}

    void convertColumn(std::span<const char> chars, const UInt64 * offsets, size_t separator_bytes, size_t num_values, IColumn & col) const override;
};


/// If out_num_zeros is not null, the number of zero levels is added to it, counted as part of the
/// decoding.
void decodeRepOrDefLevels(parq::Encoding::type encoding, UInt8 max, size_t num_values, std::span<const char> data, PaddedPODArray<UInt8> & out, size_t * out_num_zeros = nullptr);

std::unique_ptr<PageDecoder> makeDictionaryIndicesDecoder(parq::Encoding::type encoding, size_t dictionary_size, std::span<const char> data);

}
