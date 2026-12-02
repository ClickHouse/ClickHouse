#include "config.h"

#if USE_SSL

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsAES.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Common/PODArray.h>
#include <Common/formatIPv6.h>

#include <base/unaligned.h>

#include <openssl/evp.h>

#include <algorithm>
#include <cstring>
#include <memory>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_ipcrypt;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int OPENSSL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// All `ipcrypt` transforms work on 16-byte blocks: an IP address is one AES block.
constexpr size_t ipcrypt_block_size = 16;
constexpr size_t ipcrypt_key_bytes = 16;
constexpr size_t ipcrypt_pfx_key_bytes = 32;

static_assert(sizeof(IPv6) == ipcrypt_block_size);

/// AES-128 applied to independent 16-byte blocks (ECB without padding), with the key schedule expanded once.
class AES128Blocks
{
public:
    AES128Blocks(const EVP_CIPHER * cipher, const uint8_t * key, bool encrypt)
        : ctx(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free)
    {
        if (!ctx)
            OpenSSLDetails::onError("EVP_CIPHER_CTX_new");
        if (EVP_CipherInit_ex(ctx.get(), cipher, nullptr, key, nullptr, encrypt ? 1 : 0) != 1)
            OpenSSLDetails::onError("EVP_CipherInit_ex");
        if (EVP_CIPHER_CTX_set_padding(ctx.get(), 0) != 1)
            OpenSSLDetails::onError("EVP_CIPHER_CTX_set_padding");
    }

    /// Transforms `num_blocks` blocks from `in` to `out`. `in` and `out` may be equal, but must not overlap otherwise.
    void apply(const uint8_t * in, uint8_t * out, size_t num_blocks)
    {
        /// `EVP_CipherUpdate` takes an `int` length.
        static constexpr size_t max_blocks_per_call = 4096;
        while (num_blocks > 0)
        {
            const size_t blocks = std::min(num_blocks, max_blocks_per_call);
            const int in_len = static_cast<int>(blocks * ipcrypt_block_size);
            int out_len = 0;
            if (EVP_CipherUpdate(ctx.get(), out, &out_len, in, in_len) != 1)
                OpenSSLDetails::onError("EVP_CipherUpdate");
            /// Without padding, ECB holds back no data and writes exactly the input length.
            if (out_len != in_len)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_CipherUpdate wrote {} bytes instead of {}", out_len, in_len);
            in += in_len;
            out += in_len;
            num_blocks -= blocks;
        }
    }

private:
    std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)> ctx;
};

/// `ipcrypt-deterministic`: the 16-byte address is a single AES-128 block.
class DeterministicTransform
{
public:
    DeterministicTransform(const EVP_CIPHER * cipher, const uint8_t * key, bool encrypt)
        : aes(cipher, key, encrypt)
    {
    }

    void apply(const uint8_t * in, uint8_t * out, size_t num_blocks) { aes.apply(in, out, num_blocks); }

private:
    AES128Blocks aes;
};

/// `ipcrypt-pfx`: the 32-byte key is split into two AES-128 keys `K1` and `K2`. The address is processed bit by bit,
/// from the most significant bit. Bit `i` of the result is bit `i` of the input XORed with the least significant bit
/// of `AES(K1, P) ^ AES(K2, P)`, where the padded prefix `P` is a marker followed by the original (plaintext) bits
/// before bit `i`. An IPv4-mapped address is processed from bit 96 only, with a padded prefix that starts from the
/// `::ffff:0:0/96` prefix, so the result is again IPv4-mapped. Decryption uses the same encryption of the padded
/// prefix, with the original bit known only after it is decrypted.
///
/// Bits of one address are processed in sequence, but different addresses are independent, so a batch of addresses
/// is processed together, one bit position at a time, with two `EVP_CipherUpdate` calls per bit position.
template <bool encrypt>
class PrefixPreservingTransform
{
public:
    PrefixPreservingTransform(const EVP_CIPHER * cipher, const uint8_t * key)
        : k1(cipher, key, true)
        , k2(cipher, key + ipcrypt_key_bytes, true)
    {
    }

    void apply(const uint8_t * in, uint8_t * out, size_t num_blocks)
    {
        for (size_t batch_start = 0; batch_start < num_blocks; batch_start += batch_size)
            applyBatch(in + batch_start * ipcrypt_block_size, out + batch_start * ipcrypt_block_size,
                std::min(batch_size, num_blocks - batch_start));
    }

private:
    static constexpr size_t batch_size = 64;
    static constexpr unsigned ipv4_mapped_first_bit = 96;

    /// 128-bit values are kept as their most and least significant 64-bit halves.
    struct Row
    {
        /// The input bits not processed yet, starting from the most significant one.
        UInt64 input_hi;
        UInt64 input_lo;
        /// The padded prefix: a marker bit followed by the original bits processed so far.
        UInt64 prefix_hi;
        UInt64 prefix_lo;
        /// The bits of the result produced so far, appended from the right.
        UInt64 result_hi;
        UInt64 result_lo;
        size_t index;
    };

    static void shiftLeftAndAppend(UInt64 & hi, UInt64 & lo, UInt64 bit)
    {
        hi = (hi << 1) | (lo >> 63);
        lo = (lo << 1) | bit;
    }

    void applyBatch(const uint8_t * in, uint8_t * out, size_t num_rows)
    {
        /// Rows that are not IPv4-mapped go first: they take part in all 128 steps,
        /// and the IPv4-mapped rows at the end join them for the last 32 steps.
        size_t num_ipv6_rows = 0;
        size_t num_ipv4_rows = 0;
        for (size_t i = 0; i < num_rows; ++i)
        {
            const uint8_t * src = in + i * ipcrypt_block_size;
            const UInt64 hi = unalignedLoadBigEndian<UInt64>(src);
            const UInt64 lo = unalignedLoadBigEndian<UInt64>(src + 8);
            if (hi == 0 && (lo >> 32) == 0xFFFF)
            {
                /// Only the 32 bits of the IPv4 address are processed. The `::ffff:0:0/96` prefix is already in the result
                /// and in the padded prefix, which is a marker bit followed by these 96 bits (80 zero bits and 16 one bits).
                rows[num_rows - 1 - num_ipv4_rows] = Row{
                    .input_hi = lo << 32, .input_lo = 0,
                    .prefix_hi = UInt64(1) << 32, .prefix_lo = 0xFFFF,
                    .result_hi = 0, .result_lo = 0xFFFF,
                    .index = i};
                ++num_ipv4_rows;
            }
            else
            {
                /// All 128 bits; the padded prefix for no processed bits is a single marker bit.
                rows[num_ipv6_rows] = Row{
                    .input_hi = hi, .input_lo = lo,
                    .prefix_hi = 0, .prefix_lo = 1,
                    .result_hi = 0, .result_lo = 0,
                    .index = i};
                ++num_ipv6_rows;
            }
        }

        for (unsigned processed_bits = 0; processed_bits < 128; ++processed_bits)
        {
            const size_t num_active_rows = processed_bits < ipv4_mapped_first_bit ? num_ipv6_rows : num_rows;
            if (num_active_rows == 0)
                continue;

            for (size_t i = 0; i < num_active_rows; ++i)
            {
                unalignedStoreBigEndian<UInt64>(prefixes + i * ipcrypt_block_size, rows[i].prefix_hi);
                unalignedStoreBigEndian<UInt64>(prefixes + i * ipcrypt_block_size + 8, rows[i].prefix_lo);
            }
            k1.apply(prefixes, encrypted_with_k1, num_active_rows);
            k2.apply(prefixes, encrypted_with_k2, num_active_rows);

            for (size_t i = 0; i < num_active_rows; ++i)
            {
                Row & row = rows[i];
                const size_t last_byte = i * ipcrypt_block_size + ipcrypt_block_size - 1;
                const UInt64 cipher_bit = (encrypted_with_k1[last_byte] ^ encrypted_with_k2[last_byte]) & 1;
                const UInt64 input_bit = row.input_hi >> 63;
                const UInt64 result_bit = input_bit ^ cipher_bit;
                shiftLeftAndAppend(row.input_hi, row.input_lo, 0);
                shiftLeftAndAppend(row.result_hi, row.result_lo, result_bit);
                shiftLeftAndAppend(row.prefix_hi, row.prefix_lo, encrypt ? input_bit : result_bit);
            }
        }

        /// The whole batch is read before it is written, so `in` and `out` may be equal.
        for (size_t i = 0; i < num_rows; ++i)
        {
            uint8_t * dst = out + rows[i].index * ipcrypt_block_size;
            unalignedStoreBigEndian<UInt64>(dst, rows[i].result_hi);
            unalignedStoreBigEndian<UInt64>(dst + 8, rows[i].result_lo);
        }
    }

    AES128Blocks k1;
    AES128Blocks k2;

    Row rows[batch_size]{};
    uint8_t prefixes[batch_size * ipcrypt_block_size]{};
    uint8_t encrypted_with_k1[batch_size * ipcrypt_block_size]{};
    uint8_t encrypted_with_k2[batch_size * ipcrypt_block_size]{};
};

}

enum class IPCryptMode
{
    Encrypt,
    Decrypt,
    PrefixEncrypt,
    PrefixDecrypt,
};

template <IPCryptMode mode>
class FunctionIPCrypt : public IFunction
{
public:
    static constexpr auto name
        = mode == IPCryptMode::Encrypt       ? "ipcryptEncrypt"
        : mode == IPCryptMode::Decrypt       ? "ipcryptDecrypt"
        : mode == IPCryptMode::PrefixEncrypt ? "ipcryptPrefixEncrypt"
                                             : "ipcryptPrefixDecrypt";

    static constexpr bool is_prefix_preserving = (mode == IPCryptMode::PrefixEncrypt || mode == IPCryptMode::PrefixDecrypt);
    static constexpr bool is_encrypt = (mode == IPCryptMode::Encrypt || mode == IPCryptMode::PrefixEncrypt);
    static constexpr size_t required_key_bytes = is_prefix_preserving ? ipcrypt_pfx_key_bytes : ipcrypt_key_bytes;

    using Transform = std::conditional_t<is_prefix_preserving, PrefixPreservingTransform<is_encrypt>, DeterministicTransform>;

    static FunctionPtr create(ContextPtr context)
    {
        if (!context->getSettingsRef()[Setting::enable_ipcrypt])
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "IP address encryption function '{}' is experimental. "
                "Set `enable_ipcrypt` setting to enable it",
                name);
        return std::make_shared<FunctionIPCrypt>();
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    /// Skip values no row uses (unused `LowCardinality` dictionary entries, values behind a NULL). Parsing them may throw.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto & ip_type = arguments[0];
        if (!isIPv4(ip_type) && !isIPv6(ip_type) && !isString(ip_type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument 1 of function {} must be IPv4, IPv6, or String, got {}",
                getName(), ip_type->getName());

        const auto & key_type = arguments[1];
        if (!isString(key_type) && !isFixedString(key_type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument 2 of function {} must be String or FixedString (encryption key), got {}",
                getName(), key_type->getName());

        /// Prefix-preserving modes preserve IP address class; deterministic modes return IPv6 for typed inputs, String for String input.
        if constexpr (is_prefix_preserving)
        {
            if (isIPv4(ip_type))
                return std::make_shared<DataTypeIPv4>();
            if (isIPv6(ip_type))
                return std::make_shared<DataTypeIPv6>();
            return std::make_shared<DataTypeString>();
        }
        else
        {
            if (isString(ip_type))
                return std::make_shared<DataTypeString>();
            return std::make_shared<DataTypeIPv6>();
        }
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        /// Extract constant key
        const auto & key_col = arguments[1];
        String key_str;
        if (const auto * key_const = checkAndGetColumnConst<ColumnString>(key_col.column.get()))
            key_str = key_const->getValue<String>();
        else if (const auto * key_fixed_const = checkAndGetColumnConst<ColumnFixedString>(key_col.column.get()))
            key_str = key_fixed_const->getValue<String>();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Key argument of function {} must be a constant string", getName());

        /// Parse and validate key
        uint8_t key_bytes[required_key_bytes];
        parseKey(key_str, key_bytes);

        const auto cipher = OpenSSLDetails::fetchCipher("aes-128-ecb");
        if (!cipher)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot fetch cipher aes-128-ecb");

        if constexpr (is_prefix_preserving)
        {
            /// `K1` and `K2` must differ, otherwise every bit of the address is XORed with zero.
            if (memcmp(key_bytes, key_bytes + ipcrypt_key_bytes, ipcrypt_key_bytes) == 0)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Invalid prefix-preserving key for function {}: the two 16-byte key halves must not be identical",
                    getName());
            /// The transform holds its batch buffers, so it is allocated on the heap rather than on the stack.
            auto transform = std::make_unique<Transform>(cipher.get(), key_bytes);
            return processRows(arguments, *transform, input_rows_count);
        }
        else
        {
            Transform transform(cipher.get(), key_bytes, is_encrypt);
            return processRows(arguments, transform, input_rows_count);
        }
    }

private:
    void parseKey(const String & key_str, uint8_t * key_bytes) const
    {
        constexpr size_t hex_len = required_key_bytes * 2;

        if (key_str.size() == required_key_bytes)
        {
            memcpy(key_bytes, key_str.data(), required_key_bytes);
        }
        else if (key_str.size() == hex_len)
        {
            /// Lowercase hex digits only, as in the reference implementation.
            auto hex_digit = [&](char c) -> uint8_t
            {
                if (c >= '0' && c <= '9')
                    return static_cast<uint8_t>(c - '0');
                if (c >= 'a' && c <= 'f')
                    return static_cast<uint8_t>(c - 'a' + 10);
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Invalid hex key for function {}. Expected {} hex characters.",
                    getName(), hex_len);
            };
            for (size_t i = 0; i < required_key_bytes; ++i)
                key_bytes[i] = static_cast<uint8_t>((hex_digit(key_str[2 * i]) << 4) | hex_digit(key_str[2 * i + 1]));
        }
        else
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Invalid key length for function {}. Expected {} raw bytes or {} hex characters, got {} bytes.",
                getName(), required_key_bytes, hex_len, key_str.size());
        }
    }

    [[nodiscard]] ColumnPtr processRows(const ColumnsWithTypeAndName & arguments, Transform & transform, size_t input_rows_count) const
    {
        const auto & ip_col = arguments[0];

        if (const auto * col_ipv4 = checkAndGetColumn<ColumnIPv4>(ip_col.column.get()))
            return processIPv4(col_ipv4->getData(), transform, input_rows_count);
        if (const auto * col_ipv6 = checkAndGetColumn<ColumnIPv6>(ip_col.column.get()))
            return processIPv6(col_ipv6->getData(), transform, input_rows_count);
        if (const auto * col_str = checkAndGetColumn<ColumnString>(ip_col.column.get()))
            return processString(*col_str, transform, input_rows_count);

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal column {} of argument 1 of function {}",
            ip_col.column->getName(), getName());
    }

    /// All `ipcrypt` transforms work on 16-byte addresses. An IPv4 address is represented as an IPv4-mapped
    /// IPv6 address `::ffff:a.b.c.d` (the first 10 bytes are zero, the next 2 bytes are `0xFF`, the last 4 bytes
    /// are the IPv4 address in network byte order), as specified by the `ipcrypt` specification.
    static void ipv4ToIPv4MappedIPv6(UInt32 ipv4_host, uint8_t buf[16])
    {
        memset(buf, 0, 10);
        buf[10] = 0xFF;
        buf[11] = 0xFF;
        buf[12] = static_cast<uint8_t>(ipv4_host >> 24);
        buf[13] = static_cast<uint8_t>(ipv4_host >> 16);
        buf[14] = static_cast<uint8_t>(ipv4_host >> 8);
        buf[15] = static_cast<uint8_t>(ipv4_host);
    }

    static bool isIPv4Mapped(const uint8_t buf[16])
    {
        static const uint8_t ipv4_mapped_prefix[12] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF};
        return memcmp(buf, ipv4_mapped_prefix, 12) == 0;
    }

    /// The inverse of `ipv4ToIPv4MappedIPv6`: takes the IPv4 address from the last 4 bytes of an IPv4-mapped IPv6 address.
    /// This is not a folding of the 16 bytes into 4: the bytes go to disjoint bit positions of the result,
    /// so `|` only assembles them in host byte order, and no information is lost. The caller must check
    /// `isIPv4Mapped` first: the first 12 bytes are dropped, and for an IPv4-mapped address they are the constant prefix.
    static UInt32 ipv4MappedIPv6ToIPv4(const uint8_t buf[16])
    {
        return (static_cast<UInt32>(buf[12]) << 24)
             | (static_cast<UInt32>(buf[13]) << 16)
             | (static_cast<UInt32>(buf[14]) << 8)
             |  static_cast<UInt32>(buf[15]);
    }

    /// Parse a string to a 16-byte IPv6 address (IPv4 text becomes an IPv4-mapped address).
    static void parseStringToIPv6(const char * src, size_t str_len, uint8_t buf[16])
    {
        const char * pos = src;
        const char * end = src + str_len;
        /// The whole string must be consumed, as in `toIPv4` / `toIPv6`: reject trailing garbage like `1.2.3.4junk`.
        if (!parseIPv6orIPv4(pos, [&]() { return pos >= end; }, reinterpret_cast<unsigned char *>(buf)) || pos != end)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot parse IP address from string '{}'",
                std::string_view(src, str_len));
    }

    static ColumnPtr processIPv6(const PaddedPODArray<IPv6> & vec_in, Transform & transform, size_t count)
    {
        auto col_res = ColumnIPv6::create(count);
        auto & vec_res = col_res->getData();
        transform.apply(reinterpret_cast<const uint8_t *>(vec_in.data()), reinterpret_cast<uint8_t *>(vec_res.data()), count);
        return col_res;
    }

    [[nodiscard]] ColumnPtr processIPv4(const PaddedPODArray<IPv4> & vec_in, Transform & transform, size_t count) const
    {
        if constexpr (is_prefix_preserving)
        {
            /// `ipcrypt-pfx` encrypts an IPv4-mapped address bit by bit starting from bit 96, so the `::ffff:0:0/96`
            /// prefix is kept, and the encrypted address is again IPv4-mapped. Its last 4 bytes are the encrypted IPv4
            /// address, and nothing is lost by returning `IPv4`: the specification defines `ipcrypt-pfx` of an IPv4 address
            /// as an IPv4 address, and this is what the reference implementation returns for IPv4 text input.
            PaddedPODArray<uint8_t> blocks(count * ipcrypt_block_size);
            for (size_t i = 0; i < count; ++i)
                ipv4ToIPv4MappedIPv6(vec_in[i].toUnderType(), &blocks[i * ipcrypt_block_size]);
            transform.apply(blocks.data(), blocks.data(), count);

            auto col_res = ColumnIPv4::create(count);
            auto & vec_res = col_res->getData();
            for (size_t i = 0; i < count; ++i)
            {
                const uint8_t * buf = &blocks[i * ipcrypt_block_size];
                if (!isIPv4Mapped(buf))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Prefix-preserving transform on IPv4-mapped address produced non-IPv4-mapped result in function {}",
                        getName());

                vec_res[i] = IPv4(ipv4MappedIPv6ToIPv4(buf));
            }
            return col_res;
        }
        else
        {
            /// The deterministic `ipcrypt` encrypts all 16 bytes, so the result is an arbitrary IPv6 address,
            /// and it is returned as `IPv6` as is: it cannot be folded to an `IPv4` without losing information.
            auto col_res = ColumnIPv6::create(count);
            auto * res = reinterpret_cast<uint8_t *>(col_res->getData().data());
            for (size_t i = 0; i < count; ++i)
                ipv4ToIPv4MappedIPv6(vec_in[i].toUnderType(), res + i * ipcrypt_block_size);
            transform.apply(res, res, count);
            return col_res;
        }
    }

    [[nodiscard]] ColumnPtr processString(const ColumnString & col_str, Transform & transform, size_t count) const
    {
        const auto & chars = col_str.getChars();
        const auto & offsets = col_str.getOffsets();

        PaddedPODArray<uint8_t> input_blocks(count * ipcrypt_block_size, 0);
        size_t prev_offset = 0;
        for (size_t i = 0; i < count; ++i)
        {
            const char * src = reinterpret_cast<const char *>(&chars[prev_offset]);
            size_t raw_len = offsets[i] - prev_offset;
            size_t str_len = (raw_len > 0 && chars[offsets[i] - 1] == 0) ? raw_len - 1 : raw_len;
            parseStringToIPv6(src, str_len, &input_blocks[i * ipcrypt_block_size]);
            prev_offset = offsets[i];
        }

        PaddedPODArray<uint8_t> output_blocks(count * ipcrypt_block_size);
        transform.apply(input_blocks.data(), output_blocks.data(), count);

        auto col_res = ColumnString::create();
        for (size_t i = 0; i < count; ++i)
        {
            const uint8_t * buf = &output_blocks[i * ipcrypt_block_size];

            if constexpr (is_prefix_preserving)
            {
                if (isIPv4Mapped(&input_blocks[i * ipcrypt_block_size]) && !isIPv4Mapped(buf))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Prefix-preserving transform on IPv4-mapped address produced non-IPv4-mapped result in function {}",
                        getName());
            }

            char tmp[IPV6_MAX_TEXT_LENGTH + 1];
            char * p = tmp;

            /// Like `ipcrypt_ip16_to_str` of the reference implementation: an IPv4-mapped result is written as IPv4 text.
            if (isIPv4Mapped(buf))
            {
                UInt32 ipv4_host = ipv4MappedIPv6ToIPv4(buf);
                formatIPv4(reinterpret_cast<const unsigned char *>(&ipv4_host), p);
            }
            else
            {
                formatIPv6(buf, p);
            }

            col_res->insertData(tmp, p - tmp);
        }
        return col_res;
    }
};

static void findIPCryptSecretArguments(FunctionSecretArgumentsFinder & finder)
{
    /// The function takes no named arguments, but the query is formatted for logging before it is rejected,
    /// and a malformed `key = '...'` argument can be written at any position, outside the span hidden below:
    /// ipcryptEncrypt(key = 'key', 'ip') -> ipcryptEncrypt(key = '[HIDDEN]', '[HIDDEN]')
    finder.findSecretNamedArgument("key");

    if (finder.function->arguments->size() < 2)
        return;

    /// We hide the key argument and any following for the case of using extra arguments by mistake:
    /// ipcryptEncrypt('ip', 'key') -> ipcryptEncrypt('ip', '[HIDDEN]')
    finder.result.start = 1;
    finder.result.count = finder.function->arguments->size() - 1;
}

REGISTER_FUNCTION(IPCrypt)
{
    FunctionDocumentation::IntroducedIn introduced_in = {26, 10};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::IPAddress;

    /// ipcryptEncrypt
    {
        FunctionDocumentation::Description description = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Warning>
This function is experimental and may change in unpredictable backwards-incompatible ways in future releases.
Set `enable_ipcrypt = 1` to enable it.
</Warning>

Encrypts an IP address using a 16-byte key with deterministic format-preserving encryption.
IPv4/IPv6 input returns IPv6, String input returns String (an IPv4-mapped result is written as IPv4 text, as in the reference implementation).
)";
        FunctionDocumentation::Arguments arguments = {
            {"ip", "IP address to encrypt.", {"IPv4", "IPv6", "String"}},
            {"key", "16-byte encryption key (raw bytes or 32 hex characters). Must be constant.", {"String", "FixedString"}},
        };
        FunctionDocumentation::ReturnedValue returned_value
            = {"Encrypted IP address. IPv4/IPv6 input returns IPv6, String input returns String.", {"IPv6", "String"}};
        FunctionDocumentation::Examples examples = {
            {"Encrypt an IPv4 address",
             "SET enable_ipcrypt = 1;\nSELECT ipcryptEncrypt(toIPv4('192.168.1.1'), unhex('00112233445566778899aabbccddeeff'))",
             "c629:37a3:24f9:e1c3:705e:a51b:a160:f609"},
        };
        factory.registerFunction<FunctionIPCrypt<IPCryptMode::Encrypt>>(
            {description, "ipcryptEncrypt(ip, key)", arguments, {}, returned_value, examples, introduced_in, category},
            FunctionFactory::Case::Sensitive,
            SecretArgumentsSpec{.custom = findIPCryptSecretArguments});
    }

    /// ipcryptDecrypt
    {
        FunctionDocumentation::Description description = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Warning>
This function is experimental and may change in unpredictable backwards-incompatible ways in future releases.
Set `enable_ipcrypt = 1` to enable it.
</Warning>

Decrypts an IP address previously encrypted with `ipcryptEncrypt` using the same key.
IPv4/IPv6 input returns IPv6, String input returns String (an IPv4-mapped result is written as IPv4 text, as in the reference implementation).
)";
        FunctionDocumentation::Arguments arguments = {
            {"encrypted_ip", "Encrypted IP address to decrypt.", {"IPv4", "IPv6", "String"}},
            {"key", "16-byte encryption key (raw bytes or 32 hex characters). Must be constant.", {"String", "FixedString"}},
        };
        FunctionDocumentation::ReturnedValue returned_value
            = {"Decrypted IP address. IPv4/IPv6 input returns IPv6, String input returns String.", {"IPv6", "String"}};
        FunctionDocumentation::Examples examples = {
            {"Round-trip encrypt then decrypt",
             "SET enable_ipcrypt = 1;\nSELECT ipcryptDecrypt(ipcryptEncrypt(toIPv4('192.168.1.1'), unhex('00112233445566778899aabbccddeeff')), unhex('00112233445566778899aabbccddeeff'))",
             "::ffff:192.168.1.1"},
        };
        factory.registerFunction<FunctionIPCrypt<IPCryptMode::Decrypt>>(
            {description, "ipcryptDecrypt(encrypted_ip, key)", arguments, {}, returned_value, examples, introduced_in, category},
            FunctionFactory::Case::Sensitive,
            SecretArgumentsSpec{.custom = findIPCryptSecretArguments});
    }

    /// ipcryptPrefixEncrypt
    {
        FunctionDocumentation::Description description = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Warning>
This function is experimental and may change in unpredictable backwards-incompatible ways in future releases.
Set `enable_ipcrypt = 1` to enable it.
</Warning>

Encrypts an IP address using prefix-preserving encryption with a 32-byte key.
Addresses sharing a network prefix will have encrypted addresses that also share a prefix.
The return type preserves the input class: IPv4 stays IPv4, IPv6 stays IPv6.
)";
        FunctionDocumentation::Arguments arguments = {
            {"ip", "IP address to encrypt.", {"IPv4", "IPv6", "String"}},
            {"key", "32-byte encryption key (raw bytes or 64 hex characters). Must be constant.", {"String", "FixedString"}},
        };
        FunctionDocumentation::ReturnedValue returned_value
            = {"Encrypted IP address. IPv4 input returns IPv4, IPv6 returns IPv6, String returns String.", {"IPv4", "IPv6", "String"}};
        FunctionDocumentation::Examples examples = {
            {"Prefix-preserving encryption of IPv4",
             "SET enable_ipcrypt = 1;\nSELECT ipcryptPrefixEncrypt(toIPv4('192.168.1.1'), unhex('00112233445566778899aabbccddeeffffeeddccbbaa99887766554433221100'))",
             "43.223.59.191"},
        };
        factory.registerFunction<FunctionIPCrypt<IPCryptMode::PrefixEncrypt>>(
            {description, "ipcryptPrefixEncrypt(ip, key)", arguments, {}, returned_value, examples, introduced_in, category},
            FunctionFactory::Case::Sensitive,
            SecretArgumentsSpec{.custom = findIPCryptSecretArguments});
    }

    /// ipcryptPrefixDecrypt
    {
        FunctionDocumentation::Description description = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Warning>
This function is experimental and may change in unpredictable backwards-incompatible ways in future releases.
Set `enable_ipcrypt = 1` to enable it.
</Warning>

Decrypts an IP address previously encrypted with `ipcryptPrefixEncrypt` using the same key.
The return type preserves the input class: IPv4 stays IPv4, IPv6 stays IPv6.
)";
        FunctionDocumentation::Arguments arguments = {
            {"encrypted_ip", "Encrypted IP address to decrypt.", {"IPv4", "IPv6", "String"}},
            {"key", "32-byte encryption key (raw bytes or 64 hex characters). Must be constant.", {"String", "FixedString"}},
        };
        FunctionDocumentation::ReturnedValue returned_value
            = {"Decrypted IP address. IPv4 input returns IPv4, IPv6 returns IPv6, String returns String.", {"IPv4", "IPv6", "String"}};
        FunctionDocumentation::Examples examples = {
            {"Round-trip prefix-preserving encrypt then decrypt",
             "SET enable_ipcrypt = 1;\nSELECT ipcryptPrefixDecrypt(ipcryptPrefixEncrypt(toIPv4('192.168.1.1'), unhex('00112233445566778899aabbccddeeffffeeddccbbaa99887766554433221100')), unhex('00112233445566778899aabbccddeeffffeeddccbbaa99887766554433221100'))",
             "192.168.1.1"},
        };
        factory.registerFunction<FunctionIPCrypt<IPCryptMode::PrefixDecrypt>>(
            {description, "ipcryptPrefixDecrypt(encrypted_ip, key)", arguments, {}, returned_value, examples, introduced_in, category},
            FunctionFactory::Case::Sensitive,
            SecretArgumentsSpec{.custom = findIPCryptSecretArguments});
    }
}

}

#endif
