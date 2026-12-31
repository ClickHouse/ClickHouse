#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/castColumn.h>
#include <Common/BinStringDecodeHelper.h>
#include <Common/BitHelpers.h>
#include <base/types.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
}

/*
 * hex(x) - Returns hexadecimal representation; capital letters; there are no prefixes 0x or suffixes h.
 *          For numbers, returns a variable-length string - hex in the "human" (big endian) format, with the leading zeros being cut,
 *          but only by whole bytes. For dates and datetimes - the same as for numbers.
 *          For example, hex(257) = '0101'.
 *
 * unhex(string) - Returns a string, hex of which is equal to `string` with regard of case and discarding one leading zero.
 *                 If such a string does not exist, could return arbitrary implementation specific value.
 *
 * bin(x) - Returns binary representation.
 *
 * unbin(x) - Returns a string, opposite to `bin`.
 *
 */

struct HexImpl
{
    static constexpr auto name = "hex";
    static constexpr size_t word_size = 2;

    template <typename T>
    static void executeOneUIntOrInt(T x, char *& out, bool skip_leading_zero = true)
    {
        bool was_nonzero = false;
        for (int offset = (sizeof(T) - 1) * 8; offset >= 0; offset -= 8)
        {
            UInt8 byte = static_cast<UInt8>(x >> offset);

            /// Skip leading zeros
            if (byte == 0 && !was_nonzero && offset && skip_leading_zero)
                continue;

            was_nonzero = true;
            writeHexByteUppercase(byte, out);
            out += word_size;
        }
    }

    /// Per-value path: a tiny inline loop, because the values are short and the runtime dispatch of `hexString`
    /// would cost more than the encoding itself. Whole columns are encoded with `hexString` at once instead.
    static void executeOneString(const UInt8 * pos, const UInt8 * end, char *& out, bool reverse_order = false)
    {
        if (!reverse_order)
        {
            while (pos < end)
            {
                writeHexByteUppercase(*pos, out);
                ++pos;
                out += word_size;
            }
        }
        else
        {
            const auto * start_pos = pos;
            pos = end - 1;
            while (pos >= start_pos)
            {
                writeHexByteUppercase(*pos, out);
                --pos;
                out += word_size;
            }
        }
    }

    template <typename T>
    static void executeFloatAndDecimal(const T & in_vec, ColumnPtr & col_res, const size_t type_size_in_bytes)
    {
        const size_t hex_length = type_size_in_bytes * word_size;
        auto col_str = ColumnString::create();

        ColumnString::Chars & out_vec = col_str->getChars();
        ColumnString::Offsets & out_offsets = col_str->getOffsets();

        size_t size = in_vec.size();
        out_offsets.resize(size);
        out_vec.resize(size * hex_length);

        if constexpr (std::endian::native == std::endian::little)
        {
            /// The values are stored contiguously in the memory order that we want to print,
            /// so the entire buffer is encoded at once instead of dispatching per row.
            constexpr bool lower_case = false;
            hexString<lower_case>(out_vec.data(), reinterpret_cast<const UInt8 *>(in_vec.data()), size * type_size_in_bytes);
            for (size_t i = 0; i < size; ++i)
                out_offsets[i] = (i + 1) * hex_length;
        }
        else
        {
            size_t pos = 0;
            char * out = reinterpret_cast<char *>(out_vec.data());
            for (size_t i = 0; i < size; ++i)
            {
                const UInt8 * in_pos = reinterpret_cast<const UInt8 *>(&in_vec[i]);
                executeOneString(in_pos, in_pos + type_size_in_bytes, out, /* reverse_order = */ true);

                pos += hex_length;
                out_offsets[i] = pos;
            }
        }
        col_res = std::move(col_str);
    }
};

struct UnhexImpl
{
    static constexpr auto name = "unhex";
    static constexpr size_t word_size = 2;

    static void decode(const char * pos, const char * end, char *& out)
    {
        hexStringDecode2(pos, end, out);
    }
};

struct BinImpl
{
    static constexpr auto name = "bin";
    static constexpr size_t word_size = 8;

    template <typename T>
    static void executeOneUIntOrInt(T x, char *& out, bool skip_leading_zero = true)
    {
        bool was_nonzero = false;
        for (int offset = (sizeof(T) - 1) * 8; offset >= 0; offset -= 8)
        {
            UInt8 byte = static_cast<UInt8>(x >> offset);

            /// Skip leading zeros
            if (byte == 0 && !was_nonzero && offset && skip_leading_zero)
                continue;

            was_nonzero = true;
            writeBinByte(byte, out);
            out += word_size;
        }
    }

    template <typename T>
    static void executeFloatAndDecimal(const T & in_vec, ColumnPtr & col_res, const size_t type_size_in_bytes)
    {
        const size_t hex_length = type_size_in_bytes * word_size;
        auto col_str = ColumnString::create();

        ColumnString::Chars & out_vec = col_str->getChars();
        ColumnString::Offsets & out_offsets = col_str->getOffsets();

        size_t size = in_vec.size();
        out_offsets.resize(size);
        out_vec.resize(size * hex_length);

        size_t pos = 0;
        char * out = reinterpret_cast<char *>(out_vec.data());
        for (size_t i = 0; i < size; ++i)
        {
            const UInt8 * in_pos = reinterpret_cast<const UInt8 *>(&in_vec[i]);

            bool reverse_order = (std::endian::native == std::endian::big);
            executeOneString(in_pos, in_pos + type_size_in_bytes, out, reverse_order);

            pos += hex_length;
            out_offsets[i] = pos;
        }
        col_res = std::move(col_str);
    }

    static void executeOneString(const UInt8 * pos, const UInt8 * end, char *& out, bool reverse_order = false)
    {
        if (!reverse_order)
        {
            while (pos < end)
            {
                writeBinByte(*pos, out);
                ++pos;
                out += word_size;
            }
        }
        else
        {
            const auto * start_pos = pos;
            pos = end - 1;
            while (pos >= start_pos)
            {
                writeBinByte(*pos, out);
                --pos;
                out += word_size;
            }
        }
    }
};

struct UnbinImpl
{
    static constexpr auto name = "unbin";
    static constexpr size_t word_size = 8;

    static void decode(const char * pos, const char * end, char *& out) { binStringDecode(pos, end, out, word_size); }
};

/// Encode number or string to string with binary or hexadecimal representation
template <typename Impl>
class EncodeToBinaryRepresentation final : public IFunction
{
public:
    static constexpr auto name = Impl::name;
    static constexpr size_t word_size = Impl::word_size;

    static FunctionPtr create(ContextPtr) { return std::make_shared<EncodeToBinaryRepresentation>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName &) const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        /// Mirrors the set of types the legacy `getReturnTypeImpl` accepted on
        /// master. Date / DateTime / DateTime64 columns are dispatched through
        /// `tryExecuteUIntOrInt` (Date = `ColumnVector<UInt16>`, DateTime =
        /// `ColumnVector<UInt32>`, DateTime64 = `ColumnDecimal<DateTime64>`,
        /// printed as its underlying `Int64`).
        return "(Number) -> String"
               " OR (StringOrFixedString) -> String"
               " OR (DateOrDateTime) -> String"
               " OR (UUID) -> String"
               " OR (UUID2) -> String"
               " OR (IPv4) -> String"
               " OR (IPv6) -> String"
               " OR (AggregateFunction) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        const IColumn * column = arguments[0].column.get();
        ColumnPtr res_column;

        WhichDataType which(column->getDataType());
        if (which.isAggregateFunction())
        {
            const ColumnPtr to_string = castColumn(arguments[0], make_intrusive<DataTypeString>());
            const auto * str_column = checkAndGetColumn<ColumnString>(to_string.get());
            tryExecuteString(str_column, res_column);
            return res_column;
        }

        if (tryExecuteUIntOrInt<UInt8>(column, res_column) ||
            tryExecuteUIntOrInt<UInt16>(column, res_column) ||
            tryExecuteUIntOrInt<UInt32>(column, res_column) ||
            tryExecuteUIntOrInt<UInt64>(column, res_column) ||
            tryExecuteUIntOrInt<UInt128>(column, res_column) ||
            tryExecuteUIntOrInt<UInt256>(column, res_column) ||
            tryExecuteUIntOrInt<UInt512>(column, res_column) ||
            tryExecuteUIntOrInt<Int8>(column, res_column) ||
            tryExecuteUIntOrInt<Int16>(column, res_column) ||
            tryExecuteUIntOrInt<Int32>(column, res_column) ||
            tryExecuteUIntOrInt<Int64>(column, res_column) ||
            tryExecuteUIntOrInt<Int128>(column, res_column) ||
            tryExecuteUIntOrInt<Int256>(column, res_column) ||
            tryExecuteUIntOrInt<Int512>(column, res_column) ||
            tryExecuteString(column, res_column) ||
            tryExecuteFixedString(column, res_column) ||
            tryExecuteFloat<BFloat16>(column, res_column) ||
            tryExecuteFloat<Float32>(column, res_column) ||
            tryExecuteFloat<Float64>(column, res_column) ||
            tryExecuteDecimal<Decimal32>(column, res_column) ||
            tryExecuteDecimal<Decimal64>(column, res_column) ||
            tryExecuteDecimal<Decimal128>(column, res_column) ||
            tryExecuteDecimal<Decimal256>(column, res_column) ||
            tryExecuteDecimal<Decimal512>(column, res_column) ||
            tryExecuteUIntOrInt<DateTime64>(column, res_column) ||
            tryExecuteUUID(column, res_column, isUUID2(arguments[0].type)) ||
            tryExecuteIPv4(column, res_column) ||
            tryExecuteIPv6(column, res_column))
            return res_column;

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}",
                        arguments[0].column->getName(), getName());
    }

    template <typename T>
    bool tryExecuteUIntOrInt(const IColumn * col, ColumnPtr & col_res) const
    {
        const ColumnVectorOrDecimal<T> * col_vec = checkAndGetColumn<ColumnVectorOrDecimal<T>>(col);

        static constexpr size_t MAX_LENGTH = sizeof(T) * word_size;

        if (col_vec)
        {
            auto col_str = ColumnString::create();
            ColumnString::Chars & out_vec = col_str->getChars();
            ColumnString::Offsets & out_offsets = col_str->getOffsets();

            typename ColumnVectorOrDecimal<T>::ContainerView in_vec = col_vec->getData();

            size_t size = in_vec.size();
            out_offsets.resize(size);
            out_vec.resize(size * word_size + MAX_LENGTH);

            size_t pos = 0;
            for (size_t i = 0; i < size; ++i)
            {
                /// Manual exponential growth, so as not to rely on the linear amortized work time of `resize` (no one guarantees it).
                if (pos + MAX_LENGTH > out_vec.size())
                    out_vec.resize(out_vec.size() * word_size + MAX_LENGTH);

                char * begin = reinterpret_cast<char *>(&out_vec[pos]);
                char * end = begin;
                Impl::template executeOneUIntOrInt<NativeType<T>>(in_vec[i], end);

                pos += end - begin;
                out_offsets[i] = pos;
            }
            out_vec.resize(pos);

            col_res = std::move(col_str);
            return true;
        }

        return false;
    }

    bool tryExecuteString(const IColumn * col, ColumnPtr & col_res) const
    {
        const ColumnString * col_str_in = checkAndGetColumn<ColumnString>(col);

        if (col_str_in)
        {
            auto col_str = ColumnString::create();
            ColumnString::Chars & out_vec = col_str->getChars();
            ColumnString::Offsets & out_offsets = col_str->getOffsets();

            ColumnString::CharsView in_vec = col_str_in->getChars();
            ColumnString::OffsetsView in_offsets = col_str_in->getOffsets();

            size_t size = in_offsets.size();

            out_offsets.resize(size);
            /// reserve `word_size` bytes for each input byte
            out_vec.resize(in_vec.size() * word_size);

            if constexpr (word_size == 2)
            {
                /// Hex is a pure byte-to-2-byte mapping, so we can encode the entire
                /// contiguous buffer at once instead of dispatching per row.
                constexpr bool lower_case = false;
                hexString<lower_case>(out_vec.data(), in_vec.data(), in_vec.size());
                for (size_t i = 0; i < size; ++i)
                    out_offsets[i] = in_offsets[i] * word_size;
            }
            else
            {
                char * begin = reinterpret_cast<char *>(out_vec.data());
                char * pos = begin;
                size_t prev_offset = 0;

                for (size_t i = 0; i < size; ++i)
                {
                    size_t new_offset = in_offsets[i];
                    Impl::executeOneString(&in_vec[prev_offset], &in_vec[new_offset], pos);
                    out_offsets[i] = pos - begin;
                    prev_offset = new_offset;
                }
            }

            if (!out_offsets.empty() && out_offsets.back() != out_vec.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column size mismatch (internal logical error)");

            col_res = std::move(col_str);
            return true;
        }

        return false;
    }

    template <typename T>
    bool tryExecuteDecimal(const IColumn * col, ColumnPtr & col_res) const
    {
        const ColumnDecimal<T> * col_dec = checkAndGetColumn<ColumnDecimal<T>>(col);
        if (col_dec)
        {
            typename ColumnDecimal<T>::ContainerView in_vec = col_dec->getData();
            Impl::executeFloatAndDecimal(in_vec, col_res, sizeof(T));
            return true;
        }

        return false;
    }

    static bool tryExecuteFixedString(const IColumn * col, ColumnPtr & col_res)
    {
        const ColumnFixedString * col_fstr_in = checkAndGetColumn<ColumnFixedString>(col);

        if (col_fstr_in)
        {
            auto col_str = ColumnString::create();
            ColumnString::Chars & out_vec = col_str->getChars();
            ColumnString::Offsets & out_offsets = col_str->getOffsets();

            ColumnString::CharsView in_vec = col_fstr_in->getChars();

            size_t size = col_fstr_in->size();

            out_offsets.resize(size);
            out_vec.resize(in_vec.size() * word_size);

            size_t n = col_fstr_in->getN();
            size_t hex_length = n * word_size;

            if constexpr (word_size == 2)
            {
                constexpr bool lower_case = false;
                hexString<lower_case>(out_vec.data(), in_vec.data(), in_vec.size());
                for (size_t i = 0; i < size; ++i)
                    out_offsets[i] = (i + 1) * hex_length;
            }
            else
            {
                char * begin = reinterpret_cast<char *>(out_vec.data());
                char * pos = begin;
                size_t prev_offset = 0;

                for (size_t i = 0; i < size; ++i)
                {
                    size_t new_offset = prev_offset + n;
                    Impl::executeOneString(&in_vec[prev_offset], &in_vec[new_offset], pos);
                    out_offsets[i] = pos - begin;
                    prev_offset = new_offset;
                }
            }

            if (!out_offsets.empty() && out_offsets.back() != out_vec.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column size mismatch (internal logical error)");

            col_res = std::move(col_str);
            return true;
        }

        return false;
    }

    template <typename T>
    bool tryExecuteFloat(const IColumn * col, ColumnPtr & col_res) const
    {
        const ColumnVector<T> * col_vec = checkAndGetColumn<ColumnVector<T>>(col);
        if (col_vec)
        {
            typename ColumnVector<T>::ContainerView in_vec = col_vec->getData();
            Impl::executeFloatAndDecimal(in_vec, col_res, sizeof(T));
            return true;
        }

        return false;
    }

    bool tryExecuteUUID(const IColumn * col, ColumnPtr & col_res, bool is_uuid2) const
    {
        const ColumnUUID * col_vec = checkAndGetColumn<ColumnUUID>(col);

        static constexpr size_t MAX_LENGTH = sizeof(UUID) * word_size;

        if (col_vec)
        {
            auto col_str = ColumnString::create();
            ColumnString::Chars & out_vec = col_str->getChars();
            ColumnString::Offsets & out_offsets = col_str->getOffsets();

            typename ColumnUUID::ContainerView in_vec = col_vec->getData();
            const UUID* uuid = in_vec.data();

            size_t size = in_vec.size();
            out_offsets.resize(size);
            out_vec.resize(size * word_size + MAX_LENGTH);

            size_t pos = 0;
            for (size_t i = 0; i < size; ++i)
            {
                /// Manual exponential growth, so as not to rely on the linear amortized work time of `resize` (no one guarantees it).
                if (pos + MAX_LENGTH > out_vec.size())
                    out_vec.resize(out_vec.size() * word_size + MAX_LENGTH);

                char * begin = reinterpret_cast<char *>(&out_vec[pos]);
                char * end = begin;

                // use executeOnUInt instead of using executeOneString
                // because the latter one outputs the string in the memory order
                // `UUID2` stores the value in the big-endian layout; convert to the logical `UUID` layout so the
                // canonical (first-half then second-half) byte order is emitted.
                const UUID u = is_uuid2 ? UUIDHelpers::swapHalves(uuid[i]) : uuid[i];
                Impl::executeOneUIntOrInt(UUIDHelpers::getHighBytes(u), end, false);
                Impl::executeOneUIntOrInt(UUIDHelpers::getLowBytes(u), end, false);

                pos += end - begin;
                out_offsets[i] = pos;
            }
            out_vec.resize(pos);

            col_res = std::move(col_str);
            return true;
        }

        return false;
    }

    bool tryExecuteIPv6(const IColumn * col, ColumnPtr & col_res) const
    {
        const ColumnIPv6 * col_vec = checkAndGetColumn<ColumnIPv6>(col);

        static constexpr size_t MAX_LENGTH = sizeof(IPv6) * word_size;

        if (!col_vec)
            return false;

        auto col_str = ColumnString::create();
        ColumnString::Chars & out_vec = col_str->getChars();
        ColumnString::Offsets & out_offsets = col_str->getOffsets();

        typename ColumnIPv6::ContainerView in_vec = col_vec->getData();
        const IPv6* ip = in_vec.data();

        size_t size = in_vec.size();
        out_offsets.resize(size);

        if constexpr (word_size == 2)
        {
            /// Every address is printed as its 16 bytes in memory order, and the addresses are stored contiguously,
            /// so the entire buffer is encoded at once instead of dispatching per row.
            static_assert(sizeof(IPv6) == 16);
            out_vec.resize(size * MAX_LENGTH);
            constexpr bool lower_case = false;
            hexString<lower_case>(out_vec.data(), reinterpret_cast<const UInt8 *>(ip), size * sizeof(IPv6));
            for (size_t i = 0; i < size; ++i)
                out_offsets[i] = (i + 1) * MAX_LENGTH;
        }
        else
        {
            out_vec.resize(size * word_size + MAX_LENGTH);

            size_t pos = 0;
            for (size_t i = 0; i < size; ++i)
            {
                /// Manual exponential growth, so as not to rely on the linear amortized work time of `resize` (no one guarantees it).
                if (pos + MAX_LENGTH > out_vec.size())
                    out_vec.resize(out_vec.size() * word_size + MAX_LENGTH);

                char * begin = reinterpret_cast<char *>(&out_vec[pos]);
                char * end = begin;

                Impl::executeOneString(reinterpret_cast<const UInt8 *>(&ip[i].toUnderType().items[0]), reinterpret_cast<const UInt8 *>(&ip[i].toUnderType().items[2]), end);

                pos += end - begin;
                out_offsets[i] = pos;
            }
            out_vec.resize(pos);
        }

        col_res = std::move(col_str);
        return true;
    }

    bool tryExecuteIPv4(const IColumn * col, ColumnPtr & col_res) const
    {
        const ColumnIPv4 * col_vec = checkAndGetColumn<ColumnIPv4>(col);

        static constexpr size_t MAX_LENGTH = sizeof(IPv4) * word_size;

        if (!col_vec)
            return false;

        auto col_str = ColumnString::create();
        ColumnString::Chars & out_vec = col_str->getChars();
        ColumnString::Offsets & out_offsets = col_str->getOffsets();

        typename ColumnIPv4::ContainerView in_vec = col_vec->getData();
        const IPv4* ip = in_vec.data();

        size_t size = in_vec.size();
        out_offsets.resize(size);
        out_vec.resize(size * word_size + MAX_LENGTH);

        size_t pos = 0;
        for (size_t i = 0; i < size; ++i)
        {
            /// Manual exponential growth, so as not to rely on the linear amortized work time of `resize` (no one guarantees it).
            if (pos + MAX_LENGTH > out_vec.size())
                out_vec.resize(out_vec.size() * word_size + MAX_LENGTH);

            char * begin = reinterpret_cast<char *>(&out_vec[pos]);
            char * end = begin;

            Impl::executeOneUIntOrInt(ip[i].toUnderType(), end);

            pos += end - begin;
            out_offsets[i] = pos;
        }
        out_vec.resize(pos);

        col_res = std::move(col_str);
        return true;
    }
};

/// Decode number or string from string with binary or hexadecimal representation
template <typename Impl>
class DecodeFromBinaryRepresentation final : public IFunction
{
public:
    static constexpr auto name = Impl::name;
    static constexpr size_t word_size = Impl::word_size;
    static FunctionPtr create(ContextPtr) { return std::make_shared<DecodeFromBinaryRepresentation>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    /// Not injective: decoding is deliberately tolerant. It is case-insensitive, and an incomplete leading
    /// group is padded, so `unhex('0a')`, `unhex('0A')` and `unhex('a')` all decode to the same byte.
    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName &) const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getSignatureString() const override { return "(StringOrFixedString) -> String"; }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const ColumnPtr & column = arguments[0].column;

        if (const ColumnString * col = checkAndGetColumn<ColumnString>(column.get()))
        {
            auto col_res = ColumnString::create();

            ColumnString::Chars & out_vec = col_res->getChars();
            ColumnString::Offsets & out_offsets = col_res->getOffsets();

            ColumnString::CharsView in_vec = col->getChars();
            ColumnString::OffsetsView in_offsets = col->getOffsets();

            out_offsets.resize(input_rows_count);

            size_t max_out_len = 0;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const size_t len = in_offsets[i] - in_offsets[static_cast<ssize_t>(i) - 1];
                max_out_len += (len + word_size - 1) / word_size;
            }
            out_vec.resize(max_out_len);

            if constexpr (word_size == 2)
            {
                DB::decodeHexStrings(reinterpret_cast<uint8_t *>(out_vec.data()), reinterpret_cast<const uint8_t *>(in_vec.data()), in_offsets.data(), out_offsets.data(), input_rows_count);
                out_vec.resize(input_rows_count > 0 ? out_offsets.back() : 0);
            }
            else
            {
                char * begin = reinterpret_cast<char *>(out_vec.data());
                char * pos = begin;
                size_t prev_offset = 0;

                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    size_t new_offset = in_offsets[i];
                    Impl::decode(reinterpret_cast<const char *>(&in_vec[prev_offset]), reinterpret_cast<const char *>(&in_vec[new_offset]), pos);
                    out_offsets[i] = pos - begin;
                    prev_offset = new_offset;
                }

                chassert(
                    static_cast<size_t>(pos - begin) <= out_vec.size(),
                    fmt::format("too small amount of memory was preallocated: needed {}, but have only {}", pos - begin, out_vec.size()));
                out_vec.resize(pos - begin);
            }

            return col_res;
        }
        if (const ColumnFixedString * col_fix_string = checkAndGetColumn<ColumnFixedString>(column.get()))
        {
            auto col_res = ColumnString::create();

            ColumnString::Chars & out_vec = col_res->getChars();
            ColumnString::Offsets & out_offsets = col_res->getOffsets();

            ColumnString::CharsView in_vec = col_fix_string->getChars();
            const size_t n = col_fix_string->getN();

            out_offsets.resize(input_rows_count);
            out_vec.resize((n + word_size - 1) / word_size * input_rows_count);

            if constexpr (word_size == 2)
            {
                if (n % 2 == 0)
                {
                    size_t decoded_len = n / 2;
                    DB::decodeHexString(reinterpret_cast<uint8_t *>(out_vec.data()), reinterpret_cast<const uint8_t *>(in_vec.data()), decoded_len * input_rows_count);
                    for (size_t i = 0; i < input_rows_count; ++i)
                        out_offsets[i] = (i + 1) * decoded_len;
                    out_vec.resize(decoded_len * input_rows_count);
                }
                else
                {
                    /// Odd width: every row has an incomplete leading group, so decode row by row,
                    /// but still with a single arch dispatch for the whole column.
                    PaddedPODArray<UInt64> in_offsets(input_rows_count);
                    for (size_t i = 0; i < input_rows_count; ++i)
                        in_offsets[i] = (i + 1) * n;
                    DB::decodeHexStrings(reinterpret_cast<uint8_t *>(out_vec.data()), reinterpret_cast<const uint8_t *>(in_vec.data()), in_offsets.data(), out_offsets.data(), input_rows_count);
                    out_vec.resize(input_rows_count > 0 ? out_offsets.back() : 0);
                }
            }
            else
            {
                char * begin = reinterpret_cast<char *>(out_vec.data());
                char * pos = begin;
                size_t prev_offset = 0;

                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    size_t new_offset = prev_offset + n;
                    Impl::decode(
                        reinterpret_cast<const char *>(&in_vec[prev_offset]), reinterpret_cast<const char *>(&in_vec[new_offset]), pos);
                    out_offsets[i] = pos - begin;
                    prev_offset = new_offset;
                }

                chassert(
                    static_cast<size_t>(pos - begin) <= out_vec.size(),
                    fmt::format("too small amount of memory was preallocated: needed {}, but have only {}", pos - begin, out_vec.size()));
                out_vec.resize(pos - begin);
            }

            return col_res;
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", arguments[0].column->getName(), getName());
    }
};


REGISTER_FUNCTION(BinaryRepr)
{
    FunctionDocumentation::Description hex_description = R"(
Returns a string containing the argument's hexadecimal representation according
to the following logic for different types:

| Type                       | Description                                                                                                                                                                                                                                                                            |
|----------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `(U)Int*`                  | Prints hex digits ("nibbles") from the most significant to least significant (big-endian or "human-readable" order). It starts with the most significant non-zero byte (leading zero bytes are omitted) but always prints both digits of every byte even if the leading digit is zero. |
| `Date` and `DateTime`      | Formatted as corresponding integers (the number of days since epoch for Date and the value of unix timestamp for DateTime).                                                                                                                                                            |
| `DateTime64`               | Formatted as the underlying `Int64` (the number of ticks since epoch at the scale of the type), in the same way as `(U)Int*`.                                                                                                                                                          |
| `String` and `FixedString` | All bytes are simply encoded as two hexadecimal numbers. Zero bytes are not omitted.                                                                                                                                                                                                   |
| `Float*` and `Decimal`     | Encoded as their representation in memory. ClickHouse represents the values internally always as little endian, therefore they are encoded as such. Zero leading/trailing bytes are not omitted.                                                                                                                   |
| `UUID`                     | Encoded as big-endian order string.                                                                                                                                                                                                                                                    |

The function uses uppercase letters `A-F` and not using any prefixes (like `0x`) or suffixes (like `h`).
    )";
    FunctionDocumentation::Syntax hex_syntax = "hex(arg)";
    FunctionDocumentation::Arguments hex_arguments = {{"arg", "A value to convert to hexadecimal.", {"String", "(U)Int*", "Float*", "Decimal", "Date", "DateTime", "DateTime64"}}};
    FunctionDocumentation::ReturnedValue hex_returned_value = {"Returns a string with the hexadecimal representation of the argument.", {"String"}};
    FunctionDocumentation::Examples hex_examples =
    {
        {
            "Simple integer",
            "SELECT hex(1)",
            "01"
        },
        {
            "Float32 numbers",
            "SELECT hex(toFloat32(number)) AS hex_presentation FROM numbers(15, 2)",
            R"(
┌─hex_presentation─┐
│ 00007041         │
│ 00008041         │
└──────────────────┘
            )"
        },
        {
            "Float64 numbers",
            "SELECT hex(toFloat64(number)) AS hex_presentation FROM numbers(15, 2)",
            R"(
┌─hex_presentation─┐
│ 0000000000002E40 │
│ 0000000000003040 │
└──────────────────┘
            )"
        },
        {
            "UUID conversion",
            "SELECT lower(hex(toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'))) AS uuid_hex",
            R"(
┌─uuid_hex─────────────────────────┐
│ 61f0c4045cb311e7907ba6006ad3dba0 │
└──────────────────────────────────┘
            )"
        }
    };
    FunctionDocumentation::IntroducedIn hex_introduced_in = {1, 1};
    FunctionDocumentation::Category hex_category = FunctionDocumentation::Category::Encoding;
    FunctionDocumentation hex_documentation = {hex_description, hex_syntax, hex_arguments, {}, hex_returned_value, hex_examples, hex_introduced_in, hex_category};

    FunctionDocumentation::Description unhex_description = R"(
Performs the opposite operation of [`hex`](#hex). It interprets each pair of hexadecimal digits (in the argument) as a number and converts
it to the byte represented by the number. The returned value is a binary string (BLOB).

If you want to convert the result to a number, you can use the `reverse` and `reinterpretAs<Type>` functions.

<Note>
`clickhouse-client` interprets strings as UTF-8.
This may cause that values returned by `hex` to be displayed surprisingly.
</Note>

Supports both uppercase and lowercase letters `A-F`.
The number of hexadecimal digits does not have to be even.
If it is odd, the last digit is interpreted as the least significant half of the `00-0F` byte.
If the argument string contains anything other than hexadecimal digits, some implementation-defined result is returned (an exception isn't thrown).
For a numeric argument the inverse of hex(N) is not performed by unhex().
)";
    FunctionDocumentation::Syntax unhex_syntax = "unhex(arg)";
    FunctionDocumentation::Arguments unhex_arguments = {{"arg", "A string containing any number of hexadecimal digits.", {"String", "FixedString"}}};
    FunctionDocumentation::ReturnedValue unhex_returned_value = {"Returns a binary string (BLOB).", {"String"}};
    FunctionDocumentation::Examples unhex_examples =
    {
        {
            "Basic usage",
            "SELECT unhex('303132'), UNHEX('4D7953514C')",
            R"(
┌─unhex('303132')─┬─UNHEX('4D7953514C')─┐
│ 012             │ MySQL               │
└─────────────────┴─────────────────────┘
            )"
        },
        {
            "Convert to number",
            "SELECT reinterpretAsUInt64(reverse(unhex('FFF'))) AS num",
            R"(
┌──num─┐
│ 4095 │
└──────┘
            )"
        }
    };
    FunctionDocumentation::IntroducedIn unhex_introduced_in = {1, 1};
    FunctionDocumentation::Category unhex_category = FunctionDocumentation::Category::Encoding;
    FunctionDocumentation unhex_documentation = {unhex_description, unhex_syntax, unhex_arguments, {}, unhex_returned_value, unhex_examples, unhex_introduced_in, unhex_category};

    FunctionDocumentation::Description bin_description = R"(
Returns a string containing the argument's binary representation according
to the following logic for different types:

| Type                       | Description                                                                                                                                                                                                                                                           |
|----------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `(U)Int*`                  | Prints bin digits from the most significant to least significant (big-endian or "human-readable" order). It starts with the most significant non-zero byte (leading zero bytes are omitted) but always prints eight digits of every byte if the leading digit is zero.|
| `Date` and `DateTime`      | Formatted as corresponding integers (the number of days since epoch for Date and the value of unix timestamp for DateTime).                                                                                                                                           |
| `DateTime64`               | Formatted as the underlying `Int64` (the number of ticks since epoch at the scale of the type), in the same way as `(U)Int*`.                                                                                                                                         |
| `String` and `FixedString` | All bytes are simply encoded as eight binary numbers. Zero bytes are not omitted.                                                                                                                                                                                     |
| `Float*` and `Decimal`     | Encoded as their representation in memory. As we support little-endian architecture, they are encoded in little-endian. Zero leading/trailing bytes are not omitted.                                                                                                  |
| `UUID`                     | Encoded as big-endian order string.                                                                                                                                                                                                                                   |
    )";
    FunctionDocumentation::Syntax bin_syntax = "bin(arg)";
    FunctionDocumentation::Arguments bin_arguments = {{"arg", "A value to convert to binary.", {"String", "FixedString", "(U)Int*", "Float*", "Decimal", "Date", "DateTime", "DateTime64"}}};
    FunctionDocumentation::ReturnedValue bin_returned_value = {"Returns a string with the binary representation of the argument.", {"String"}};
    FunctionDocumentation::Examples bin_examples =
    {
        {
            "Simple integer",
            "SELECT bin(14)",
            R"(
┌─bin(14)──┐
│ 00001110 │
└──────────┘
            )"
        },
        {
            "Float32 numbers",
            "SELECT bin(toFloat32(number)) AS bin_presentation FROM numbers(15, 2)",
            R"(
┌─bin_presentation─────────────────┐
│ 00000000000000000111000001000001 │
│ 00000000000000001000000001000001 │
└──────────────────────────────────┘
            )"
        },
        {
            "Float64 numbers",
            "SELECT bin(toFloat64(number)) AS bin_presentation FROM numbers(15, 2)",
            R"(
┌─bin_presentation─────────────────────────────────────────────────┐
│ 0000000000000000000000000000000000000000000000000010111001000000 │
│ 0000000000000000000000000000000000000000000000000011000001000000 │
└──────────────────────────────────────────────────────────────────┘
            )"
        },
        {
            "UUID conversion",
            "SELECT bin(toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')) AS bin_uuid",
            R"(
┌─bin_uuid─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ 01100001111100001100010000000100010111001011001100010001111001111001000001111011101001100000000001101010110100111101101110100000 │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
            )"
        }
    };
    FunctionDocumentation::IntroducedIn bin_introduced_in = {21, 8};
    FunctionDocumentation::Category bin_category = FunctionDocumentation::Category::Encoding;
    FunctionDocumentation bin_documentation = {bin_description, bin_syntax, bin_arguments, {}, bin_returned_value, bin_examples, bin_introduced_in, bin_category};

    FunctionDocumentation::Description unbin_description = R"(
Interprets each pair of binary digits (in the argument) as a number and converts it to the byte represented by the number. The functions performs the opposite operation to bin.

For a numeric argument `unbin()` does not return the inverse of `bin()`. If you want to convert the result to a number, you can use the reverse and `reinterpretAs<Type>` functions.

<Note>
If `unbin` is invoked from within the `clickhouse-client`, binary strings are displayed using UTF-8.
</Note>

Supports binary digits `0` and `1`. The number of binary digits does not have to be multiples of eight. If the argument string contains anything other than binary digits,
the result is undefined (no exception is thrown).
    )";
    FunctionDocumentation::Syntax unbin_syntax = "unbin(arg)";
    FunctionDocumentation::Arguments unbin_arguments = {{"arg", "A string containing any number of binary digits.", {"String"}}};
    FunctionDocumentation::ReturnedValue unbin_returned_value = {"Returns a binary string (BLOB).", {"String"}};
    FunctionDocumentation::Examples unbin_examples =
    {
        {
            "Basic usage",
            "SELECT UNBIN('001100000011000100110010'), UNBIN('0100110101111001010100110101000101001100')",
            R"(
┌─UNBIN('001100000011000100110010')─┬─UNBIN('0100110101111001010100110101000101001100')─┐
│ 012                               │ MySQL                                             │
└───────────────────────────────────┴───────────────────────────────────────────────────┘
            )"
        },
        {
            "Convert to number",
            "SELECT reinterpretAsUInt64(reverse(unbin('1110'))) AS num",
            R"(
┌─num─┐
│  14 │
└─────┘
            )"
        }
    };
    FunctionDocumentation::IntroducedIn unbin_introduced_in = {21, 8};
    FunctionDocumentation::Category unbin_category = FunctionDocumentation::Category::Encoding;
    FunctionDocumentation unbin_documentation = {unbin_description, unbin_syntax, unbin_arguments, {}, unbin_returned_value, unbin_examples, unbin_introduced_in, unbin_category};

    factory.registerFunction<EncodeToBinaryRepresentation<HexImpl>>(hex_documentation, FunctionFactory::Case::Insensitive);
    factory.registerFunction<DecodeFromBinaryRepresentation<UnhexImpl>>(unhex_documentation, FunctionFactory::Case::Insensitive);
    factory.registerFunction<EncodeToBinaryRepresentation<BinImpl>>(bin_documentation, FunctionFactory::Case::Insensitive);
    factory.registerFunction<DecodeFromBinaryRepresentation<UnbinImpl>>(unbin_documentation, FunctionFactory::Case::Insensitive);
    factory.registerAlias("to_hex", "hex", FunctionFactory::Case::Insensitive);
    factory.registerAlias("from_hex", "unhex", FunctionFactory::Case::Insensitive);
}

}
