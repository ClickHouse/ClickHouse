#pragma once

#include <city.h>
#include <farmhash.h>
#include <metrohash.h>
#include <MurmurHash2.h>
#include <MurmurHash3.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
#include <xxhash.h>

#include <Common/OpenSSLHelpers.h>
#include <Common/SipHash.h>
#include <Common/SipHashStrings.h>
#include <Common/wyhash.h>
#include <Common/typeid_cast.h>
#include <Common/safe_cast.h>
#include <Common/HashTable/Hash.h>

#include <openssl/evp.h>

#include <bit>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/castTypeToEither.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferFromVector.h>
#include <Common/TargetSpecific.h>
#include <base/IPv4andIPv6.h>
#include <base/range.h>
#include <base/bit_cast.h>
#include <base/unaligned.h>

#include <algorithm>
#include <memory>
#include <DataTypes/Serializations/ISerialization.h>

/// Hash functions are built on wrapping arithmetic: multiplications by large odd constants,
/// additions of the length and of the block words. Switch off the check for unsigned integer
/// overflow for the whole file instead of annotating every single implementation.
#pragma clang attribute push (__attribute__((__no_sanitize__("unsigned-integer-overflow"))), apply_to = function)

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int ILLEGAL_COLUMN;
    extern const int OPENSSL_ERROR;
}

namespace impl
{
    struct SipHashKey
    {
        UInt64 key0 = 0;
        UInt64 key1 = 0;
    };

    struct SipHashKeyColumns
    {
        ColumnPtr key0;
        ColumnPtr key1;
        bool is_const = false;

        [[nodiscard]] size_t size() const
        {
            chassert(key0 && key1);
            chassert(key0->size() == key1->size());
            return key0->size();
        }

        [[nodiscard]] SipHashKey getKey(size_t i) const
        {
            if (is_const)
                i = 0;
            const auto & key0data = assert_cast<const ColumnUInt64 &>(*key0).getData();
            const auto & key1data = assert_cast<const ColumnUInt64 &>(*key1).getData();
            chassert(key0->size() > i);
            return {key0data[i], key1data[i]};
        }

        /// Replicate key columns so that each array element gets the key of its parent row.
        [[nodiscard]] SipHashKeyColumns replicateForArray(ColumnArray::OffsetsView offsets) const
        {
            if (is_const)
                return *this;
            return {.key0 = key0->replicate(offsets), .key1 = key1->replicate(offsets), .is_const = false};
        }
    };

    static SipHashKeyColumns parseSipHashKeyColumns(const ColumnWithTypeAndName & key)
    {
        const auto * col_key = key.column.get();

        bool is_const = false;
        const ColumnTuple * col_key_tuple = nullptr;
        if (isColumnConst(*col_key))
        {
            is_const = true;
            col_key_tuple = checkAndGetColumnConstData<ColumnTuple>(col_key);
        }
        else
        {
            is_const = false;
            col_key_tuple = checkAndGetColumn<ColumnTuple>(col_key);
        }

        if (!col_key_tuple || col_key_tuple->tupleSize() != 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The key must be of type Tuple(UInt64, UInt64)");

        SipHashKeyColumns result{.key0 = col_key_tuple->getColumnPtr(0), .key1 = col_key_tuple->getColumnPtr(1), .is_const = is_const};

        chassert(result.key0);
        chassert(result.key1);

        if (!checkColumn<ColumnUInt64>(*result.key0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 1st element of the key tuple is not of type UInt64");
        if (!checkColumn<ColumnUInt64>(*result.key1))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 2nd element of the key tuple is not of type UInt64");

        if (result.size() == 1)
            result.is_const = true;

        return result;
    }
}

/** Hashing functions.
  *
  * halfMD5: String -> UInt64
  *
  * A faster cryptographic hash function:
  * sipHash64: String -> UInt64
  *
  * Fast non-cryptographic hash function for strings:
  * cityHash64: String -> UInt64
  *
  * A non-cryptographic hashes from a tuple of values of any types (uses respective function for strings and intHash64 for numbers):
  * cityHash64: any* -> UInt64
  * sipHash64: any* -> UInt64
  * halfMD5: any* -> UInt64
  *
  * Fast non-cryptographic hash function from any integer:
  * intHash32: number -> UInt32
  * intHash64: number -> UInt64
  *
  */


struct IntHash32Impl
{
    using ReturnType = UInt32;

    static UInt32 apply(UInt64 x)
    {
        /// seed is taken from /dev/urandom. It allows you to avoid undesirable dependencies with hashes in different data structures.
        return intHash32<0x75D9543DE018BF45ULL>(x);
    }
};

struct IntHash64Impl
{
    using ReturnType = UInt64;

    static UInt64 apply(UInt64 x)
    {
        return intHash64(x ^ 0x4CF2D2BAAE6DA887ULL);
    }
};

template<typename T, typename HashFunction>
T combineHashesFunc(T t1, T t2)
{
    transformEndianness<std::endian::little>(t1);
    transformEndianness<std::endian::little>(t2);
    const T hashes[] {t1, t2};
    return HashFunction::apply(reinterpret_cast<const char *>(hashes), sizeof(hashes));
}


struct SipHash64Impl
{
    static constexpr auto name = "sipHash64";
    using ReturnType = UInt64;

    static UInt64 apply(const char * begin, size_t size) { return sipHash64(begin, size); }
    static UInt64 combineHashes(UInt64 h1, UInt64 h2) { return combineHashesFunc<UInt64, SipHash64Impl>(h1, h2); }
    static void applyPaddedStrings(const char * chars, const UInt64 * offsets, size_t num_rows, UInt64 * hashes)
    {
        sipHash64PaddedStrings(chars, offsets, num_rows, hashes);
    }
    static void applyPaddedFixedStrings(const char * chars, size_t n, size_t num_rows, UInt64 * hashes)
    {
        sipHash64PaddedFixedStrings(chars, n, num_rows, hashes);
    }
    static void applyCombine(UInt64 * hashes, const UInt64 * rhs, size_t num_rows) { sipHash64Combine(hashes, rhs, num_rows); }
    static void applyCombineWith(UInt64 * hashes, UInt64 rhs, size_t num_rows) { sipHash64CombineWith(hashes, rhs, num_rows); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct SipHash64KeyedImpl
{
    static constexpr auto name = "sipHash64Keyed";
    using ReturnType = UInt64;
    using Key = impl::SipHashKey;
    using KeyColumns = impl::SipHashKeyColumns;

    static KeyColumns parseKeyColumns(const ColumnWithTypeAndName & key) { return impl::parseSipHashKeyColumns(key); }
    static Key getKey(const KeyColumns & key, size_t i) { return key.getKey(i); }

    static UInt64 applyKeyed(const Key & key, const char * begin, size_t size) { return sipHash64Keyed(key.key0, key.key1, begin, size); }

    static UInt64 combineHashesKeyed(const Key & key, UInt64 h1, UInt64 h2)
    {
        transformEndianness<std::endian::little>(h1);
        transformEndianness<std::endian::little>(h2);
        const UInt64 hashes[]{h1, h2};
        return applyKeyed(key, reinterpret_cast<const char *>(hashes), sizeof(hashes));
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct HalfMD5Impl
{
    static constexpr auto name = "halfMD5";
    using ReturnType = UInt64;

    /// SHARED_ACROSS_DSO covers the thread-local context below. This is a per-row hash, so the
    /// definition stays in the header to keep it inlinable rather than moving to a .cpp.
    SHARED_ACROSS_DSO static UInt64 apply(const char * begin, size_t size)
    {
        union // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        {
            unsigned char char_data[16];
            uint64_t uint64_data;
        } buf;

        using EVP_MD_CTX_ptr = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;

        /// A context is initialized with the MD5 digest once, then only copied on each call
        /// (the same approach as in FunctionsStringHashFixedString.cpp). Copying an already
        /// initialized context with `EVP_MD_CTX_copy_ex` is faster than re-initializing with
        /// `EVP_md5` every time: in OpenSSL 3.x the latter re-fetches the digest from the
        /// provider method store under a read lock, and with this function called once per row
        /// all hashing threads serialize on it (with musl's `pthread_rwlock` on aarch64 this
        /// doubled `cryptographic_hashes` times in CI, `__pthread_rwlock_tryrdlock` dominating
        /// the profile).
        static const EVP_MD_CTX_ptr ctx_template = []
        {
            EVP_MD_CTX_ptr new_ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
            if (!new_ctx)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_new failed: {}", getOpenSSLErrors());
            if (EVP_DigestInit_ex(new_ctx.get(), EVP_md5(), nullptr) != 1)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestInit_ex failed: {}", getOpenSSLErrors());
            return new_ctx;
        }();

        thread_local EVP_MD_CTX_ptr ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);

        if (!ctx)
        {
            ctx.reset(EVP_MD_CTX_new());
            if (!ctx)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_new failed: {}", getOpenSSLErrors());
        }

        if (EVP_MD_CTX_copy_ex(ctx.get(), ctx_template.get()) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_copy_ex failed: {}", getOpenSSLErrors());

        if (EVP_DigestUpdate(ctx.get(), begin, size) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestUpdate failed: {}", getOpenSSLErrors());

        if (EVP_DigestFinal_ex(ctx.get(), buf.char_data, nullptr) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestFinal_ex failed: {}", getOpenSSLErrors());

        /// Compatibility with existing code. Cast is necessary for old poco AND macos where UInt64 != uint64_t
        transformEndianness<std::endian::big>(buf.uint64_data);
        return buf.uint64_data;
    }

    static UInt64 combineHashes(UInt64 h1, UInt64 h2)
    {
        return combineHashesFunc<UInt64, HalfMD5Impl>(h1, h2);
    }

    /// If true, it will use intHash32 or intHash64 to hash POD types. This behaviour is intended for better performance of some functions.
    /// Otherwise it will hash bytes in memory as a string using corresponding hash function.

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct SipHash128Impl
{
    static constexpr auto name = "sipHash128";

    using ReturnType = UInt128;

    static UInt128 combineHashes(UInt128 h1, UInt128 h2) { return combineHashesFunc<UInt128, SipHash128Impl>(h1, h2); }
    static UInt128 apply(const char * data, const size_t size) { return sipHash128(data, size); }
    static UInt128 applyPadded(const char * data, const size_t size) { return sipHash128Padded(data, size); }
    static void applyPaddedStrings(const char * chars, const UInt64 * offsets, size_t num_rows, UInt128 * hashes)
    {
        sipHash128PaddedStrings(chars, offsets, num_rows, hashes);
    }
    static void applyPaddedFixedStrings(const char * chars, size_t n, size_t num_rows, UInt128 * hashes)
    {
        sipHash128PaddedFixedStrings(chars, n, num_rows, hashes);
    }
    static void applyCombine(UInt128 * hashes, const UInt128 * rhs, size_t num_rows) { sipHash128Combine(hashes, rhs, num_rows); }
    static void applyCombineWith(UInt128 * hashes, UInt128 rhs, size_t num_rows) { sipHash128CombineWith(hashes, rhs, num_rows); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct SipHash128KeyedImpl
{
    static constexpr auto name = "sipHash128Keyed";
    using ReturnType = UInt128;
    using Key = impl::SipHashKey;
    using KeyColumns = impl::SipHashKeyColumns;

    static KeyColumns parseKeyColumns(const ColumnWithTypeAndName & key) { return impl::parseSipHashKeyColumns(key); }
    static Key getKey(const KeyColumns & key, size_t i) { return key.getKey(i); }

    static UInt128 applyKeyed(const Key & key, const char * begin, size_t size) { return sipHash128Keyed(key.key0, key.key1, begin, size); }

    static UInt128 combineHashesKeyed(const Key & key, UInt128 h1, UInt128 h2)
    {
        transformEndianness<std::endian::little>(h1);
        transformEndianness<std::endian::little>(h2);
        const UInt128 hashes[]{h1, h2};
        return applyKeyed(key, reinterpret_cast<const char *>(hashes), sizeof(hashes));
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct SipHash128ReferenceImpl
{
    static constexpr auto name = "sipHash128Reference";

    using ReturnType = UInt128;

    static UInt128 combineHashes(UInt128 h1, UInt128 h2) { return combineHashesFunc<UInt128, SipHash128ReferenceImpl>(h1, h2); }

    static UInt128 apply(const char * data, const size_t size) { return sipHash128Reference(data, size); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct SipHash128ReferenceKeyedImpl
{
    static constexpr auto name = "sipHash128ReferenceKeyed";
    using ReturnType = UInt128;
    using Key = impl::SipHashKey;
    using KeyColumns = impl::SipHashKeyColumns;

    static KeyColumns parseKeyColumns(const ColumnWithTypeAndName & key) { return impl::parseSipHashKeyColumns(key); }
    static Key getKey(const KeyColumns & key, size_t i) { return key.getKey(i); }

    static UInt128 applyKeyed(const Key & key, const char * begin, size_t size)
    {
        return sipHash128ReferenceKeyed(key.key0, key.key1, begin, size);
    }

    static UInt128 combineHashesKeyed(const Key & key, UInt128 h1, UInt128 h2)
    {
        if constexpr (std::endian::native == std::endian::big)
        {
            UInt128 tmp;
            reverseMemcpy(&tmp, &h1, sizeof(UInt128));
            h1 = tmp;
            reverseMemcpy(&tmp, &h2, sizeof(UInt128));
            h2 = tmp;
        }
        UInt128 hashes[] = {h1, h2};
        return applyKeyed(key, reinterpret_cast<const char *>(hashes), 2 * sizeof(UInt128));
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

/** Why we need MurmurHash2?
  * MurmurHash2 is an outdated hash function, superseded by MurmurHash3 and subsequently by CityHash, xxHash, HighwayHash.
  * Usually there is no reason to use MurmurHash.
  * It is needed for the cases when you already have MurmurHash in some applications and you want to reproduce it
  * in ClickHouse as is. For example, it is needed to reproduce the behaviour
  * for NGINX a/b testing module: https://nginx.org/en/docs/http/ngx_http_split_clients_module.html
  */
struct MurmurHash2Impl32
{
    static constexpr auto name = "murmurHash2_32";

    using ReturnType = UInt32;

    static UInt32 apply(const char * data, const size_t size)
    {
        return MurmurHash2(data, size, 0);
    }

    static UInt32 combineHashes(UInt32 h1, UInt32 h2)
    {
        return IntHash32Impl::apply(h1) ^ h2;
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct MurmurHash2Impl64
{
    static constexpr auto name = "murmurHash2_64";
    using ReturnType = UInt64;

    static UInt64 apply(const char * data, const size_t size)
    {
        return MurmurHash64A(data, size, 0);
    }

#if defined(__aarch64__)
    /// AArch64 only: on x86-64 this is not faster than the inlined `MurmurHash64A` on every CPU.
    static UInt64 applyPadded(const char * data, const size_t size)
    {
        return murmurHash64APadded(data, size, 0);
    }

    /// The same as `MurmurHash64A`, for data that is followed by at least 7 readable bytes, such as a value of a padded
    /// column: the last partial block is read with one load and a mask.
    static UInt64 murmurHash64APadded(const char * data, const size_t size, const UInt64 seed)
    {
        constexpr UInt64 m = 0xc6a4a7935bd1e995ULL;
        constexpr int r = 47;

        UInt64 h = seed ^ (size * m);

        const char * end = data + (size & ~static_cast<size_t>(7));
        for (; data != end; data += 8)
        {
            UInt64 k = unalignedLoadLittleEndian<UInt64>(data);
            k *= m;
            k ^= k >> r;
            k *= m;
            h ^= k;
            h *= m;
        }

        if (const size_t remaining = size & 7)
        {
            h ^= unalignedLoadLittleEndian<UInt64>(data) & ((1ULL << (remaining * 8)) - 1);
            h *= m;
        }

        h ^= h >> r;
        h *= m;
        h ^= h >> r;
        return h;
    }
#endif

    static UInt64 combineHashes(UInt64 h1, UInt64 h2)
    {
        return IntHash64Impl::apply(h1) ^ h2;
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

/// To be compatible with gcc: https://github.com/gcc-mirror/gcc/blob/41d6b10e96a1de98e90a7c0378437c3255814b16/libstdc%2B%2B-v3/include/bits/functional_hash.h#L191
struct GccMurmurHashImpl
{
    static constexpr auto name = "gccMurmurHash";
    using ReturnType = UInt64;

    static UInt64 apply(const char * data, const size_t size)
    {
        return MurmurHash64A(data, size, 0xc70f6907UL);
    }

#if defined(__aarch64__)
    static UInt64 applyPadded(const char * data, const size_t size)
    {
        return MurmurHash2Impl64::murmurHash64APadded(data, size, 0xc70f6907UL);
    }
#endif

    static UInt64 combineHashes(UInt64 h1, UInt64 h2)
    {
        return IntHash64Impl::apply(h1) ^ h2;
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

/// To be compatible with Default Partitioner in Kafka:
///     murmur2: https://github.com/apache/kafka/blob/461c5cfe056db0951d9b74f5adc45973670404d7/clients/src/main/java/org/apache/kafka/common/utils/Utils.java#L480
///     Default Partitioner: https://github.com/apache/kafka/blob/139f7709bd3f5926901a21e55043388728ccca78/clients/src/main/java/org/apache/kafka/clients/producer/internals/BuiltInPartitioner.java#L328
struct KafkaMurmurHashImpl
{
    static constexpr auto name = "kafkaMurmurHash";

    using ReturnType = UInt32;

    static UInt32 apply(const char * data, const size_t size)
    {
        return MurmurHash2(data, size, 0x9747b28cU) & 0x7fffffff;
    }

    static UInt32 combineHashes(UInt32 h1, UInt32 h2)
    {
        return IntHash32Impl::apply(h1) ^ h2;
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct MurmurHash3Impl32
{
    static constexpr auto name = "murmurHash3_32";
    using ReturnType = UInt32;

    static UInt32 apply(const char * data, const size_t size)
    {
        union // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        {
            UInt32 h;
            char bytes[sizeof(h)];
        };
        MurmurHash3_x86_32(data, size, 0, bytes);
        return h;
    }

    static UInt32 combineHashes(UInt32 h1, UInt32 h2)
    {
        return IntHash32Impl::apply(h1) ^ h2;
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct MurmurHash3Impl64
{
    static constexpr auto name = "murmurHash3_64";
    using ReturnType = UInt64;

    static UInt64 apply(const char * data, const size_t size)
    {
        union // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        {
            UInt64 h[2];
            char bytes[16];
        };
        MurmurHash3_x64_128(data, size, 0, bytes);
        return h[0] ^ h[1];
    }

    static UInt64 applyPadded(const char * data, const size_t size)
    {
        const auto [h1, h2] = murmurHash3_x64_128Padded(data, size, 0);
        return h1 ^ h2;
    }

    /// The same as `MurmurHash3_x64_128`, for data that is followed by at least 7 readable bytes, such as a value of a
    /// padded column (`PaddedPODArray`). Returns the two 64-bit halves of the hash, the low one first.
    static std::pair<UInt64, UInt64> murmurHash3_x64_128Padded(const char * data, const size_t size, const UInt32 seed)
    {
        constexpr UInt64 c1 = 0x87c37b91114253d5ULL;
        constexpr UInt64 c2 = 0x4cf5ad432745937fULL;

        UInt64 h1 = seed;
        UInt64 h2 = seed;

        const char * end = data + (size & ~static_cast<size_t>(15));
        for (; data != end; data += 16)
        {
            UInt64 k1 = unalignedLoadLittleEndian<UInt64>(data);
            UInt64 k2 = unalignedLoadLittleEndian<UInt64>(data + 8);

            k1 *= c1;
            k1 = std::rotl(k1, 31);
            k1 *= c2;
            h1 ^= k1;
            h1 = std::rotl(h1, 27);
            h1 += h2;
            h1 = h1 * 5 + 0x52dce729;

            k2 *= c2;
            k2 = std::rotl(k2, 33);
            k2 *= c1;
            h2 ^= k2;
            h2 = std::rotl(h2, 31);
            h2 += h1;
            h2 = h2 * 5 + 0x38495ab5;
        }

        if (const size_t remaining = size & 15)
        {
            /// Bytes 9-15 of the block, if any: the load reads at most 7 bytes past the end.
            if (remaining > 8)
            {
                UInt64 k2 = unalignedLoadLittleEndian<UInt64>(data + 8) & (~0ULL >> ((16 - remaining) * 8));
                k2 *= c2;
                k2 = std::rotl(k2, 33);
                k2 *= c1;
                h2 ^= k2;
            }

            UInt64 k1 = unalignedLoadLittleEndian<UInt64>(data) & (~0ULL >> ((8 - std::min<size_t>(remaining, 8)) * 8));
            k1 *= c1;
            k1 = std::rotl(k1, 31);
            k1 *= c2;
            h1 ^= k1;
        }

        h1 ^= size;
        h2 ^= size;
        h1 += h2;
        h2 += h1;
        h1 = intHash64(h1); /// The finalization mix `fmix64` of MurmurHash3.
        h2 = intHash64(h2);
        h1 += h2;
        h2 += h1;
        return {h1, h2};
    }

    static UInt64 combineHashes(UInt64 h1, UInt64 h2) { return IntHash64Impl::apply(h1) ^ h2; }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct MurmurHash3Impl128
{
    static constexpr auto name = "murmurHash3_128";

    using ReturnType = UInt128;

    static UInt128 apply(const char * data, const size_t size)
    {
        char bytes[16];
        MurmurHash3_x64_128(data, size, 0, bytes);
        return *reinterpret_cast<UInt128 *>(bytes);
    }

    static UInt128 applyPadded(const char * data, const size_t size)
    {
        const auto [h1, h2] = MurmurHash3Impl64::murmurHash3_x64_128Padded(data, size, 0);
        UInt128 res;
        res.items[UInt128::_impl::little(0)] = h1;
        res.items[UInt128::_impl::little(1)] = h2;
        return res;
    }

    static UInt128 combineHashes(UInt128 h1, UInt128 h2) { return combineHashesFunc<UInt128, MurmurHash3Impl128>(h1, h2); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

/// Care should be taken to do all calculation in unsigned integers (to avoid undefined behaviour on overflow)
///  but obtain the same result as it is done in signed integers with two's complement arithmetic.
struct JavaHashImpl
{
    static constexpr auto name = "javaHash";
    using ReturnType = Int32;

    static ReturnType apply(int64_t x)
    {
        return static_cast<ReturnType>(
            static_cast<uint32_t>(x) ^ static_cast<uint32_t>(static_cast<uint64_t>(x) >> 32));
    }

    template <class T>
    requires std::same_as<T, int8_t> || std::same_as<T, int16_t> || std::same_as<T, int32_t>
    static ReturnType apply(T x)
    {
        return x;
    }

    template <class T>
    requires(!std::same_as<T, int8_t> && !std::same_as<T, int16_t> && !std::same_as<T, int32_t>)
    static ReturnType apply(T x)
    {
        if (std::is_unsigned_v<T>)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsigned types are not supported");
        const size_t size = sizeof(T);
        const char * data = reinterpret_cast<const char *>(&x);
        return apply(data, size);
    }

    static ReturnType apply(const char * data, const size_t size)
    {
        UInt32 h = 0;
        for (size_t i = 0; i < size; ++i)
            h = 31 * h + static_cast<UInt32>(static_cast<Int8>(data[i]));
        return static_cast<Int32>(h);
    }

    static ReturnType combineHashes(Int32, Int32)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Java hash is not combinable for multiple arguments");
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct JavaHashUTF16LEImpl
{
    static constexpr auto name = "javaHashUTF16LE";
    using ReturnType = Int32;

    static Int32 apply(const char * raw_data, const size_t raw_size)
    {
        char * data = const_cast<char *>(raw_data);
        size_t size = raw_size;

        // Remove Byte-order-mark(0xFFFE) for UTF-16LE
        if (size >= 2 && data[0] == '\xFF' && data[1] == '\xFE')
        {
            data += 2;
            size -= 2;
        }

        if (size % 2 != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Arguments for javaHashUTF16LE must be in the form of UTF-16");

        UInt32 h = 0;
        for (size_t i = 0; i < size; i += 2)
            h = 31 * h + static_cast<UInt16>(static_cast<UInt8>(data[i]) | static_cast<UInt8>(data[i + 1]) << 8);

        return static_cast<Int32>(h);
    }

    static Int32 combineHashes(Int32, Int32)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Java hash is not combinable for multiple arguments");
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

/// This is just JavaHash with zeroed out sign bit.
/// This function is used in Hive for versions before 3.0,
///  after 3.0, Hive uses murmur-hash3.
struct HiveHashImpl
{
    static constexpr auto name = "hiveHash";
    using ReturnType = Int32;

    static Int32 apply(const char * data, const size_t size)
    {
        return static_cast<Int32>(0x7FFFFFFF & static_cast<UInt32>(JavaHashImpl::apply(data, size)));
    }

    static Int32 combineHashes(Int32, Int32)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Hive hash is not combinable for multiple arguments");
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct ImplCityHash64
{
    static constexpr auto name = "cityHash64";
    using ReturnType = UInt64;
    using uint128_t = CityHash_v1_0_2::uint128;

    static auto combineHashes(UInt64 h1, UInt64 h2) { return CityHash_v1_0_2::Hash128to64(uint128_t(h1, h2)); }
    static auto apply(const char * s, const size_t len) { return CityHash_v1_0_2::CityHash64(s, len); }
    /// Values of `UUID`, `IPv6`, `(U)Int128` and `Decimal` of up to 16 bytes are hashed inline, see `CityHash64UpTo16`.
    /// Integers of up to 8 bytes are hashed with `intHash64` (`use_int_hash_for_pods`).
    template <size_t size>
    requires (size <= 16)
    static auto applyFixedSize(const char * s) { return CityHash_v1_0_2::CityHash64UpTo16<size>(s); }
    static constexpr bool use_int_hash_for_pods = true;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

// see farmhash.h for definition of NAMESPACE_FOR_HASH_FUNCTIONS
struct ImplFarmFingerprint64
{
    static constexpr auto name = "farmFingerprint64";
    using ReturnType = UInt64;
    using uint128_t = NAMESPACE_FOR_HASH_FUNCTIONS::uint128_t;

    static auto combineHashes(UInt64 h1, UInt64 h2) { return NAMESPACE_FOR_HASH_FUNCTIONS::Fingerprint(uint128_t(h1, h2)); }
    static auto apply(const char * s, const size_t len) { return NAMESPACE_FOR_HASH_FUNCTIONS::Fingerprint64(s, len); }
    static constexpr bool use_int_hash_for_pods = true;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

// see farmhash.h for definition of NAMESPACE_FOR_HASH_FUNCTIONS
struct ImplFarmHash64
{
    static constexpr auto name = "farmHash64";
    using ReturnType = UInt64;
    using uint128_t = NAMESPACE_FOR_HASH_FUNCTIONS::uint128_t;

    static auto combineHashes(UInt64 h1, UInt64 h2) { return NAMESPACE_FOR_HASH_FUNCTIONS::Hash128to64(uint128_t(h1, h2)); }
    static auto apply(const char * s, const size_t len) { return NAMESPACE_FOR_HASH_FUNCTIONS::Hash64(s, len); }
    static constexpr bool use_int_hash_for_pods = true;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct ImplMetroHash64
{
    static constexpr auto name = "metroHash64";
    using ReturnType = UInt64;
    using uint128_t = CityHash_v1_0_2::uint128;

    static auto combineHashes(UInt64 h1, UInt64 h2) { return CityHash_v1_0_2::Hash128to64(uint128_t(h1, h2)); }
    static auto apply(const char * s, const size_t len)
    {
        union // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        {
            UInt64 u64;
            uint8_t u8[sizeof(u64)];
        };

        metrohash64_1(reinterpret_cast<const uint8_t *>(s), len, 0, u8);

        return u64;
    }

    static constexpr bool use_int_hash_for_pods = true;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct ImplXxHash32
{
    static constexpr auto name = "xxHash32";
    using ReturnType = UInt32;

    static auto apply(const char * s, const size_t len) { return XXH_INLINE_XXH32(s, len, 0); }
    /**
      *  With current implementation with more than 1 arguments it will give the results
      *  non-reproducible from outside of CH.
      *
      *  Proper way of combining several input is to use streaming mode of hash function
      *  https://github.com/Cyan4973/xxHash/issues/114#issuecomment-334908566
      *
      *  In common case doable by init_state / update_state / finalize_state
      */
    static auto combineHashes(UInt32 h1, UInt32 h2) { return IntHash32Impl::apply(h1) ^ h2; }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

/// `XXH64` with the 32-byte stripe loop kept scalar: in the AVX-512 clone, clang vectorizes it with `vpmullq`, which is slower,
/// because the guard of `XXH64_round` checks `__AVX512F__`, which a target attribute does not define.
ALWAYS_INLINE inline UInt64 xxHash64WithScalarStripes(const char * s, size_t len, UInt64 seed)
{
    const auto * p = reinterpret_cast<const xxh_u8 *>(s);
    UInt64 h = seed + XXH_PRIME64_5;
    if (len >= 32)
    {
        UInt64 acc[4];
        XXH64_initAccs(acc, seed);
        const auto * limit = p + len - 31;
        do
        {
            for (auto & a : acc)
            {
                a = XXH64_round(a, XXH_readLE64(p));
                __asm__("" : "+r"(a)); /// Blocks SLP vectorization of the 4 lanes; `#pragma clang loop vectorize(disable)` does not stop it.
                p += 8;
            }
        } while (p < limit);
        h = XXH64_mergeAccs(acc);
    }
    return XXH64_finalize(h + len, p, len, XXH_unaligned);
}

struct ImplXxHash64
{
    static constexpr auto name = "xxHash64";
    using ReturnType = UInt64;
    using uint128_t = CityHash_v1_0_2::uint128;

    static auto apply(const char * s, const size_t len) { return XXH_INLINE_XXH64(s, len, 0); }
    static ALWAYS_INLINE UInt64 applyPadded(const char * s, const size_t len) { return xxHash64WithScalarStripes(s, len, 0); }

    /*
       With current implementation with more than 1 arguments it will give the results
       non-reproducible from outside of CH. (see comment on ImplXxHash32).
     */
    static auto combineHashes(UInt64 h1, UInt64 h2) { return CityHash_v1_0_2::Hash128to64(uint128_t(h1, h2)); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

/// https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.xxhash64.html
struct ImplXxHash64Spark
{
    static constexpr auto name = "xxHash64Spark";
    using ReturnType = Int64;

    /// Some restrictions apply:
    /// (1) While the Spark equivalent function supports >1 argument, only a single argument was verified
    ///     to return the same result in ClickHouse and Spark.
    /// (2) Only String and NULL arguments were verified to return the same result in ClickHouse and Spark.
    /// (3) NULL arguments must return a custom hash value
    static constexpr size_t number_of_arguments = 1; /// (1)
    static constexpr bool use_default_implementation_for_nulls = false;
    static constexpr bool check_all_arguments_are_strings = true; /// (2)
    static constexpr Int64 custom_null_hash = 42; /// (3)

    static auto apply(const char * s, const size_t len) { return XXH_INLINE_XXH64(s, len, 42); }
    static ALWAYS_INLINE UInt64 applyPadded(const char * s, const size_t len) { return xxHash64WithScalarStripes(s, len, 42); }

    static Int64 combineHashes(UInt64 /*h1*/, UInt64 /*h2*/)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} cannot be called with more than one argument", name);
    }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct ImplXXH3
{
    static constexpr auto name = "xxh3";
    using ReturnType = UInt64;
    using uint128_t = CityHash_v1_0_2::uint128;

    static auto apply(const char * s, const size_t len) { return XXH_INLINE_XXH3_64bits(s, len); }
    /// `XXH3_64bits` is not always inlined: call its always inlined body, with the same arguments.
    static ALWAYS_INLINE UInt64 applyPadded(const char * s, const size_t len)
    {
        return XXH3_64bits_internal(s, len, 0, XXH3_kSecret, sizeof(XXH3_kSecret), XXH3_hashLong_64b_default);
    }

    /*
       With current implementation with more than 1 arguments it will give the results
       non-reproducible from outside of CH. (see comment on ImplXxHash32).
     */
    static auto combineHashes(UInt64 h1, UInt64 h2) { return CityHash_v1_0_2::Hash128to64(uint128_t(h1, h2)); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct ImplXXH3_128
{
    static constexpr auto name = "xxh3_128";
    using ReturnType = UInt128;

    static UInt128 apply(const char * s, const size_t len)
    {
        auto hash = XXH_INLINE_XXH3_128bits(s, len);
        return {hash.low64, hash.high64};
    }

    /*
       With current implementation with more than 1 arguments it will give the results
       non-reproducible from outside of CH. (see comment on ImplXxHash32).
     */
    static UInt128 combineHashes(UInt128 h1, UInt128 h2) { return combineHashesFunc<UInt128, ImplXXH3_128>(h1, h2); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = true;
};

DECLARE_X86_64_MULTITARGET_CODE(

template <typename Impl, typename Name>
class FunctionIntHash : public IFunction
{
public:
    static constexpr auto name = Name::name;

private:
    using ToType = typename Impl::ReturnType;

    template <typename FromType>
    ColumnPtr executeType(const ColumnsWithTypeAndName & arguments) const
    {
        using ColVecType = ColumnVectorOrDecimal<FromType>;

        if (const ColVecType * col_from = checkAndGetColumn<ColVecType>(arguments[0].column.get()))
        {
            auto col_to = ColumnVector<ToType>::create();

            typename ColVecType::ContainerView vec_from = col_from->getData();
            typename ColumnVector<ToType>::Container & vec_to = col_to->getData();

            size_t size = vec_from.size();
            vec_to.resize(size);
            for (size_t i = 0; i < size; ++i)
                vec_to[i] = Impl::apply(vec_from[i]);

            return col_to;
        }

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                arguments[0].column->getName(), Name::name);
    }

public:
    String getName() const override
    {
        return name;
    }

    size_t getNumberOfArguments() const override { return 1; }

    String getSignatureString() const override
    {
        return "(NumberRepresentable) -> " + DataTypeNumber<typename Impl::ReturnType>{}.getName();
    }

    DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeNumber<typename Impl::ReturnType>>();
    }

    bool useDefaultImplementationForConstants() const override { return true; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// Disable default Variant implementation for compatibility.
    /// Hash values must remain stable, so we don't want the Variant adaptor to change hash computation.
    bool useDefaultImplementationForVariant() const override { return false; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        const IDataType * from_type = arguments[0].type.get();
        WhichDataType which(from_type);

        if (which.isUInt8())
            return executeType<UInt8>(arguments);
        if (which.isUInt16())
            return executeType<UInt16>(arguments);
        if (which.isUInt32())
            return executeType<UInt32>(arguments);
        if (which.isUInt64())
            return executeType<UInt64>(arguments);
        if (which.isInt8())
            return executeType<Int8>(arguments);
        if (which.isInt16())
            return executeType<Int16>(arguments);
        if (which.isInt32())
            return executeType<Int32>(arguments);
        if (which.isInt64())
            return executeType<Int64>(arguments);
        if (which.isDate())
            return executeType<UInt16>(arguments);
        if (which.isDate32())
            return executeType<Int32>(arguments);
        if (which.isDateTime())
            return executeType<UInt32>(arguments);
        if (which.isDecimal32())
            return executeType<Decimal32>(arguments);
        if (which.isDecimal64())
            return executeType<Decimal64>(arguments);
        if (which.isIPv4())
            return executeType<IPv4>(arguments);

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}",
            arguments[0].type->getName(), getName());
    }
};

) // DECLARE_X86_64_MULTITARGET_CODE

/// The implementation is picked once, from what the CPU supports. Everything except execution comes from
/// the default implementation, which this class derives from.
template <typename Impl, typename Name>
class FunctionIntHash : public TargetSpecific::Default::FunctionIntHash<Impl, Name>
{
public:
    explicit FunctionIntHash([[maybe_unused]] ContextPtr context)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            impl = std::make_unique<TargetSpecific::x86_64_v4::FunctionIntHash<Impl, Name>>();
            return;
        }
#endif
#if USE_X86_64_MULTITARGET_CODE && !defined(__AVX2__)
        /// Only reached from the translation units pinned to `-march=x86-64-v2` in
        /// `src/Functions/CMakeLists.txt` (`FunctionsHashingMisc.cpp`), where `Default` inherits v2
        /// codegen and this per-function body is the only AVX2 one. Everywhere else `Default` is
        /// already built for the AVX2 baseline, so there is nothing to choose between.
        if (isArchSupported(TargetArch::x86_64_v3))
        {
            impl = std::make_unique<TargetSpecific::x86_64_v3::FunctionIntHash<Impl, Name>>();
            return;
        }
#endif
        impl = std::make_unique<TargetSpecific::Default::FunctionIntHash<Impl, Name>>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return impl->executeImpl(arguments, result_type, input_rows_count);
    }

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionIntHash>(context);
    }

private:
    std::unique_ptr<IFunction> impl;
};

DECLARE_X86_64_MULTITARGET_CODE(

template <typename Impl, bool Keyed, typename KeyType, typename KeyColumnsType>
class FunctionAnyHash : public IFunction
{
public:
    static constexpr auto name = Impl::name;
    static constexpr UInt128 NULL_HASH = UInt128({0xc58ad2da03d9a871ul, 0x5715f196cbea7a40ul});

    /// Keep default implementation of `useDefaultImplementationForNulls` for compatibility unless an implementation opts
    /// out via `Impl::use_default_implementation_for_nulls`.
    /// E.g. `someHash(NULL)` is `NULL`, but `someHash(tuple(NULL))` is not `NULL`.

private:
    using ToType = typename Impl::ReturnType;

    /// The functions read only the bytes of a value of a number, a decimal, a `UUID`, an `IPv4` or an `IPv6`. So the code
    /// that hashes a column of such values is compiled for the size of the value, not for its type: the same code hashes
    /// the columns of `Int32`, `UInt32`, `Float32`, `IPv4` and `Decimal32`. The structures below tell how a value is hashed.

    /// The bytes of the value. On big-endian they are hashed in the little-endian order, so `reverse_bytes` is set there
    /// for every type but `IPv6`.
    ///
    /// With `in_register` the value, which is of up to 8 bytes, is read as an integer first, and the function hashes
    /// the bytes of this integer. A function that is inlined here then takes the parts of the value out of the register:
    /// `xxh3` reads the two halves of an 8-byte value, which is one load and a rotation this way, and two loads and
    /// a shift if it reads them from the column.
    template <size_t size, bool reverse_bytes, bool in_register>
    struct ValueBytesHash
    {
        static constexpr size_t value_size = size;

        static ALWAYS_INLINE ToType apply(const KeyType & key, const char * pos)
        {
            if constexpr (in_register)
            {
                static_assert(size == 1 || size == 2 || size == 4 || size == 8);
                using Value = std::conditional_t<size == 1, UInt8,
                    std::conditional_t<size == 2, UInt16, std::conditional_t<size == 4, UInt32, UInt64>>>;

                Value value = 0;
                memcpy(&value, pos, sizeof(value));
                if constexpr (reverse_bytes)
                    value = std::byteswap(value);
                return applyFixedSize<size>(key, reinterpret_cast<const char *>(&value));
            }
            else if constexpr (reverse_bytes)
            {
                char reversed[size];
                std::reverse_copy(pos, pos + size, reversed);
                return applyBytes(key, reversed);
            }
            else
                return applyBytes(key, pos);
        }

    private:
        /// `applyFixedSize`, which is inlined by force for a value of more than 8 bytes: see the comment there.
        static ALWAYS_INLINE ToType applyBytes(const KeyType & key, const char * bytes)
        {
            if constexpr (size > 8)
                [[clang::always_inline]] return applyFixedSize<size>(key, bytes);
            else
                return applyFixedSize<size>(key, bytes);
        }
    };

    /// `intHash64` of the value extended with zeros to 64 bits, as `bit_cast<UInt64>` does: for the integers and
    /// the floats of up to 8 bytes in the functions with `use_int_hash_for_pods`.
    template <size_t size>
    struct ValueIntHash
    {
        static constexpr size_t value_size = size;

        static ALWAYS_INLINE ToType apply(const KeyType &, const char * pos)
        {
            static_assert(std::is_same_v<ToType, UInt64>);
            static_assert(size <= sizeof(UInt64));

            UInt64 value = 0;
            if constexpr (std::endian::native == std::endian::little)
                memcpy(&value, pos, size);
            else
                memcpy(reinterpret_cast<char *>(&value) + sizeof(value) - size, pos, size);
            return IntHash64Impl::apply(value);
        }
    };

    /// `javaHash` is the only function that depends on the type: a signed integer of up to 32 bits is its own hash,
    /// and the unsigned integers are not supported.
    template <typename FromType>
    struct ValueJavaHash
    {
        static constexpr size_t value_size = sizeof(FromType);

        static ALWAYS_INLINE ToType apply(const KeyType &, const char * pos)
        {
            FromType value{};
            memcpy(&value, pos, sizeof(value));
            return JavaHashImpl::apply(value);
        }
    };

    /// Whether it is a column of values of this size that are stored one after another, such as a `ColumnVector`
    /// or a `ColumnDecimal`.
    static bool hasValuesOfSize(const IColumn & column, size_t value_size)
    {
        return dynamic_cast<const ColumnFixedSizeHelper *>(&column) && column.sizeOfValueIfFixed() == value_size;
    }

    /// The loop of `executeFixedSizeType` over the values of a full column. The hashes are in another column, which
    /// `__restrict` tells to the compiler: it knew that while the values were read through a pointer to their type,
    /// and it interleaves the iterations of the loops of the cheap functions only when it knows.
    template <typename ValueHash, bool first>
    static ALWAYS_INLINE void hashValues(
        const KeyColumnsType & key_cols, KeyType key, const char * __restrict values, size_t size, ToType * __restrict hashes)
    {
        /// The values as an array, so that the address of a value is one step of the index, as with a pointer to their type.
        const auto * value_array = reinterpret_cast<const char (*)[ValueHash::value_size]>(values);

        for (size_t i = 0; i < size; ++i)
        {
            if constexpr (Keyed)
                if (!key_cols.is_const && i != 0)
                    key = Impl::getKey(key_cols, i);

            const ToType hash = ValueHash::apply(key, value_array[i]);

            if constexpr (first)
                hashes[i] = hash;
            else
                hashes[i] = combineHashes(key, hashes[i], hash);
        }
    }

    template <typename ValueHash, bool first>
    void executeFixedSizeType(const KeyColumnsType & key_cols, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        static constexpr size_t value_size = ValueHash::value_size;

        KeyType key{};
        if constexpr (Keyed)
            key = Impl::getKey(key_cols, 0);

        if (hasValuesOfSize(*column, value_size))
        {
            if (hashManyValuesInPlace<first>(*column, vec_to))
                return;

            const char * values = column->getRawData().data();
            hashValues<ValueHash, first>(key_cols, key, values, column->size(), vec_to.data());
        }
        else if (const auto * col_const = checkAndGetColumn<ColumnConst>(column);
            col_const && hasValuesOfSize(col_const->getDataColumn(), value_size))
        {
            /// The value is read from the column, not from a `Field`: `Float32` does not survive a `Field`, which has only `Float64`.
            const char * value = col_const->getDataColumn().getRawData().data();
            const size_t size = vec_to.size();

            if constexpr (Keyed)
            {
                if (!key_cols.is_const)
                {
                    for (size_t i = 0; i < size; ++i)
                    {
                        if (i != 0)
                            key = Impl::getKey(key_cols, i);
                        const ToType hash = ValueHash::apply(key, value);
                        if constexpr (first)
                            vec_to[i] = hash;
                        else
                            vec_to[i] = combineHashes(key, vec_to[i], hash);
                    }
                    return;
                }
            }

            const ToType hash = ValueHash::apply(key, value);
            if constexpr (first)
                vec_to.assign(size, hash);
            else if (!combineManyWith(vec_to, hash))
            {
                for (size_t i = 0; i < size; ++i)
                    vec_to[i] = combineHashes(key, vec_to[i], hash);
            }
        }
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}",
                column->getName(), getName());
    }

    template <typename FromType, bool first>
    void executeIntType(const KeyColumnsType & key_cols, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        if constexpr (std::is_same_v<Impl, JavaHashImpl>)
            executeFixedSizeType<ValueJavaHash<FromType>, first>(key_cols, column, vec_to);
        else if constexpr (Impl::use_int_hash_for_pods)
            executeFixedSizeType<ValueIntHash<sizeof(FromType)>, first>(key_cols, column, vec_to);
        else
            executeFixedSizeType<ValueBytesHash<sizeof(FromType), std::endian::native == std::endian::big, true>, first>(key_cols, column, vec_to);
    }

    template <typename FromType, bool first>
    void executeBigIntType(const KeyColumnsType & key_cols, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        /// IPv6 addresses are parsed into four 32-bit components in big-endian ordering on both platforms, so no change is necessary.
        /// Reference: `parseIPv6orIPv4` in src/Common/formatIPv6.h.
        static constexpr bool reverse_bytes = std::endian::native == std::endian::big && !std::is_same_v<FromType, IPv6>;
        executeFixedSizeType<ValueBytesHash<sizeof(FromType), reverse_bytes, false>, first>(key_cols, column, vec_to);
    }

    /// The bytes of a number of a type that has no branch of its own in `executeAny`: `DateTime64`, `Time`, `Time64`,
    /// intervals, `BFloat16`, the decimals and the big integers. The hash is the one of `executeGeneric`.
    /// Without `in_register`: with it, `xxHash32` is slower on 8 bytes.
    /// Returns whether the column is one of numbers.
    template <bool first>
    bool executeNumberBytes(
        const KeyColumnsType & key_cols, const IDataType & type, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        if (!type.isValueRepresentedByNumber())
            return false;
        const auto * column_const = typeid_cast<const ColumnConst *>(column);
        const IColumn & values = column_const ? column_const->getDataColumn() : *column;
        if (!dynamic_cast<const ColumnFixedSizeHelper *>(&values))
            return false;

        static constexpr bool reverse_bytes = std::endian::native == std::endian::big;
        switch (values.sizeOfValueIfFixed())
        {
            case 2:
                executeFixedSizeType<ValueBytesHash<2, reverse_bytes, false>, first>(key_cols, column, vec_to);
                return true;
            case 4:
                executeFixedSizeType<ValueBytesHash<4, reverse_bytes, false>, first>(key_cols, column, vec_to);
                return true;
            case 8:
                executeFixedSizeType<ValueBytesHash<8, reverse_bytes, false>, first>(key_cols, column, vec_to);
                return true;
            case 16:
                executeFixedSizeType<ValueBytesHash<16, reverse_bytes, false>, first>(key_cols, column, vec_to);
                return true;
            case 32:
                executeFixedSizeType<ValueBytesHash<32, reverse_bytes, false>, first>(key_cols, column, vec_to);
                return true;
            case 64:
                executeFixedSizeType<ValueBytesHash<64, reverse_bytes, false>, first>(key_cols, column, vec_to);
                return true;
            default:
                return false;
        }
    }

    /// The numbers that get to `executeGeneric` are hashed as their little-endian bytes,
    /// so that the hash does not depend on the byte order of the platform.
    static bool isNumberInBigEndianByteOrder(const IDataType & type)
    {
        if constexpr (std::endian::native == std::endian::big)
            return type.isValueRepresentedByNumber();
        else
            return false;
    }

    template <bool first>
    void executeGeneric(const KeyColumnsType & key_cols, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to, const IDataType * type) const
    {
        KeyType key{};
        if constexpr (Keyed)
            key = Impl::getKey(key_cols, 0);

        SerializationPtr serialization;
        const bool contiguous = type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion();
        if (hashManyGeneric<first>(*column, vec_to, *type, contiguous))
            return;
        if (!contiguous && !typeid_cast<const ColumnConst *>(column))
        {
            executeSerializedRows<first>(key_cols, key, *column, *type->getDefaultSerialization(), vec_to);
            return;
        }
        std::optional<WriteBufferFromOwnString> buf;
        if (!contiguous)
            buf.emplace();
        /// The widest number has 64 bytes.
        constexpr size_t max_number_size = 64;
        const bool reverse_bytes = contiguous && isNumberInBigEndianByteOrder(*type);
        for (size_t i = 0, size = column->size(); i < size; ++i)
        {
            if constexpr (Keyed)
                if (!key_cols.is_const && i != 0)
                    key = Impl::getKey(key_cols, i);
            ToType hash;
            if (contiguous)
            {
                auto bytes = column->getDataAt(i);
                if (reverse_bytes && bytes.size() <= max_number_size)
                {
                    char little_endian_bytes[max_number_size];
                    std::reverse_copy(bytes.data(), bytes.data() + bytes.size(), little_endian_bytes);
                    hash = apply(key, little_endian_bytes, bytes.size());
                }
                else
                    hash = apply(key, bytes.data(), bytes.size());
            }
            else
            {
                /// If column doesn't support getDataAt method we use ISerialization::serializeForHashCalculation
                /// to serialize value and calculate hash from it.
                if (!serialization)
                    serialization = type->getDefaultSerialization();
                if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
                    serialization->serializeForHashCalculation(column_const->getDataColumn(), 0, *buf);
                else
                    serialization->serializeForHashCalculation(*column, i, *buf);
                const auto & bytes = buf->str();
                hash = apply(key, bytes.data(), bytes.size());
                /// str() finalized the buffer: restart() makes it writable again, and past the cap it
                /// frees an outlier row's allocation instead of pinning it for the rest of the column.
                buf->restart(DBMS_DEFAULT_BUFFER_SIZE);
            }
            if constexpr (first)
                vec_to[i] = hash;
            else
                vec_to[i] = combineHashes(key, vec_to[i], hash);
        }
    }

    /// Serializes the rows as `executeGeneric` does, a chunk of rows into one buffer, and hashes the rows of the chunk one by one.
    template <bool first>
    static void executeSerializedRows(
        const KeyColumnsType & key_cols,
        KeyType key,
        const IColumn & column,
        const ISerialization & serialization,
        typename ColumnVector<ToType>::Container & vec_to)
    {
        /// A chunk ends after `max_chunk_rows` rows, or after the row that takes it past `max_chunk_bytes`.
        constexpr size_t max_chunk_rows = 256;
        constexpr size_t max_chunk_bytes = 64 * 1024;
        /// A chunk of rows below `max_chunk_bytes` and one row of `DBMS_DEFAULT_BUFFER_SIZE` fit in the buffer that is kept.
        constexpr size_t max_retained_bytes = 2 * DBMS_DEFAULT_BUFFER_SIZE;
        /// Each row starts at an address aligned to `row_alignment`, for the hash functions that load words.
        constexpr size_t row_alignment = 8;
        PODArray<char> chars;
        PaddedPODArray<UInt64> ends;
        ends.reserve(max_chunk_rows);
        WriteBufferFromVector<PODArray<char>> out(chars);
        for (size_t begin = 0, size = vec_to.size(); begin < size;)
        {
            ends.clear();
            /// Past the cap, the buffer of an outlier chunk is freed instead of being kept for the rest of the column.
            out.restart(max_retained_bytes);
            const size_t end = serialization.serializeRangeForHashCalculation(
                column, begin, std::min(size, begin + max_chunk_rows), out, max_chunk_bytes, row_alignment, ends);
            const char * data = chars.data();
            chassert(chars.empty() || reinterpret_cast<uintptr_t>(data) % row_alignment == 0);
            UInt64 row_begin = 0;
            for (size_t i = begin; i < end; ++i)
            {
                if constexpr (Keyed)
                {
                    if (!key_cols.is_const && i != 0)
                        key = Impl::getKey(key_cols, i);
                }
                const UInt64 row_end = ends[i - begin];
                const ToType hash = apply(key, data + row_begin, row_end - row_begin);
                if constexpr (first)
                    vec_to[i] = hash;
                else
                    vec_to[i] = combineHashes(key, vec_to[i], hash);
                row_begin = (row_end + row_alignment - 1) / row_alignment * row_alignment;
            }
            begin = end;
        }
        out.finalize();
    }

    /// The unkeyed `sipHash64` and `sipHash128` hash the strings of a `ColumnString` or a `ColumnFixedString` several at a
    /// time.
    static constexpr bool hashes_many_strings = !Keyed && requires(const char * chars, const UInt64 * offsets, size_t n, ToType * hashes) {
        Impl::applyPaddedStrings(chars, offsets, n, hashes);
        Impl::applyPaddedFixedStrings(chars, n, n, hashes);
    };

    /// They also hash the values of the other types and combine hashes several rows at a time. On little-endian the bytes
    /// they hash for a value of a number column are its bytes in the column.
    static constexpr bool hashes_many_rows = hashes_many_strings && std::endian::native == std::endian::little
        && requires(ToType * hashes, const ToType * rhs, size_t n) {
               Impl::applyCombine(hashes, rhs, n);
               Impl::applyCombineWith(hashes, ToType{}, n);
           };

    static bool hashManyRows()
    {
        if constexpr (hashes_many_rows)
            return sipHashManyRowsIsVectorized();
        else
            return false;
    }

    static bool hashManyStrings()
    {
        if constexpr (hashes_many_strings && std::is_same_v<ToType, UInt128>)
            return true;
        else
            return hashManyRows();
    }

    /// Calls `hash_rows` to compute one hash per row of `vec_to`. With `first` they are stored in `vec_to`, otherwise
    /// combined with the hashes already there.
    template <bool first, typename HashRows>
    static void setHashes(const KeyType & key, typename ColumnVector<ToType>::Container & vec_to, HashRows && hash_rows)
    {
        if constexpr (first)
        {
            hash_rows(vec_to.data());
        }
        else
        {
            PaddedPODArray<ToType> hashes(vec_to.size());
            hash_rows(hashes.data());
            if constexpr (hashes_many_rows)
            {
                if (hashManyRows())
                {
                    Impl::applyCombine(vec_to.data(), hashes.data(), vec_to.size());
                    return;
                }
            }
            for (size_t i = 0; i < vec_to.size(); ++i)
                vec_to[i] = combineHashes(key, vec_to[i], hashes[i]);
        }
    }

    /// `vec_to[i] = combineHashes(key, vec_to[i], hash)` for every row, many rows at a time. Returns whether it did that.
    static bool combineManyWith(typename ColumnVector<ToType>::Container & vec_to, ToType hash)
    {
        if constexpr (hashes_many_rows)
        {
            if (hashManyRows())
            {
                Impl::applyCombineWith(vec_to.data(), hash, vec_to.size());
                return true;
            }
        }
        return false;
    }

    /// Hashes the values of a `ColumnVector`, a `ColumnDecimal` or a `ColumnFixedString` where they are, many at a time.
    /// Returns whether it did that.
    template <bool first>
    static bool hashManyValuesInPlace(const IColumn & column, typename ColumnVector<ToType>::Container & vec_to)
    {
        if constexpr (hashes_many_rows)
        {
            if (hashManyRows() && dynamic_cast<const ColumnFixedSizeHelper *>(&column))
            {
                const char * data = column.getRawData().data();
                const size_t value_size = column.sizeOfValueIfFixed();
                setHashes<first>(KeyType{}, vec_to, [&](ToType * hashes) { Impl::applyPaddedFixedStrings(data, value_size, vec_to.size(), hashes); });
                return true;
            }
        }
        return false;
    }

    /// `executeGeneric` many rows at a time. Returns whether it did that.
    template <bool first>
    static bool hashManyGeneric(const IColumn & column, typename ColumnVector<ToType>::Container & vec_to, const IDataType & type, bool contiguous)
    {
        if constexpr (hashes_many_rows)
        {
            if (!hashManyRows())
                return false;
            if (const auto * column_const = typeid_cast<const ColumnConst *>(&column))
            {
                ToType hash;
                if (contiguous)
                {
                    const auto bytes = column.getDataAt(0);
                    hash = Impl::apply(bytes.data(), bytes.size());
                }
                else
                {
                    WriteBufferFromOwnString buf;
                    type.getDefaultSerialization()->serializeForHashCalculation(column_const->getDataColumn(), 0, buf);
                    const auto & bytes = buf.str();
                    hash = Impl::apply(bytes.data(), bytes.size());
                }
                if constexpr (first)
                    vec_to.assign(vec_to.size(), hash);
                else
                    Impl::applyCombineWith(vec_to.data(), hash, vec_to.size());
                return true;
            }
            if (contiguous)
                return hashManyValuesInPlace<first>(column, vec_to);
            hashManySerialized<first>(column, *type.getDefaultSerialization(), vec_to);
            return true;
        }
        return false;
    }

    /// Serializes the rows as `executeGeneric` does, a chunk of rows into one buffer, and hashes the chunk at once.
    template <bool first>
    static void hashManySerialized(const IColumn & column, const ISerialization & serialization, typename ColumnVector<ToType>::Container & vec_to)
    {
        /// A chunk ends after `max_chunk_rows` rows, or after the row that takes it past `max_chunk_bytes`.
        constexpr size_t max_chunk_rows = 256;
        constexpr size_t max_chunk_bytes = 64 * 1024;
        ColumnString::Chars chars;
        PaddedPODArray<UInt64> offsets;
        offsets.reserve(max_chunk_rows);
        PaddedPODArray<ToType> hashes;
        WriteBufferFromVector<ColumnString::Chars> out(chars);
        for (size_t begin = 0, size = vec_to.size(); begin < size;)
        {
            offsets.clear();
            /// Past the cap, the buffer of an outlier chunk is freed instead of being kept for the rest of the column.
            out.restart(DBMS_DEFAULT_BUFFER_SIZE);
            const size_t end = serialization.serializeRangeForHashCalculation(
                column, begin, std::min(size, begin + max_chunk_rows), out, max_chunk_bytes, 1, offsets);
            out.finalize();
            const char * data = reinterpret_cast<const char *>(chars.data());
            if constexpr (first)
            {
                Impl::applyPaddedStrings(data, offsets.data(), end - begin, vec_to.data() + begin);
            }
            else
            {
                hashes.resize(end - begin);
                Impl::applyPaddedStrings(data, offsets.data(), end - begin, hashes.data());
                Impl::applyCombine(vec_to.data() + begin, hashes.data(), end - begin);
            }
            begin = end;
        }
    }

    /// The loop of `executeArray` many rows at a time: per chunk, each element position is combined at once into the rows
    /// that have an element there. Returns whether it did that.
    template <bool first>
    static NO_INLINE bool combineManyArrays(
        ColumnArray::OffsetsView offsets,
        typename ColumnVector<ToType>::ContainerView element_hashes,
        typename ColumnVector<ToType>::Container & vec_to)
    {
        if constexpr (hashes_many_rows)
        {
            if (!hashManyRows())
                return false;
            constexpr size_t max_chunk_rows = 256;
            /// Below this many rows `applyCombine` hashes one row at a time, so the rows left are finished here one by one.
            constexpr size_t min_rows = 8;
            std::array<UInt64, max_chunk_rows> starts{};
            std::array<UInt64, max_chunk_rows> sizes{};
            std::array<UInt32, max_chunk_rows> rows{};
            std::array<ToType, max_chunk_rows> chains{};
            std::array<ToType, max_chunk_rows> elements{};
            for (size_t begin = 0; begin < offsets.size(); begin += max_chunk_rows)
            {
                const size_t num_rows = std::min(offsets.size() - begin, max_chunk_rows);
                ToType * hashes = vec_to.data() + begin;
                for (size_t i = 0; i < num_rows; ++i)
                {
                    starts[i] = offsets[ssize_t(begin + i) - 1];
                    sizes[i] = offsets[begin + i] - starts[i];
                    /// The 32-bit hash of the size for `sipHash128` is kept for compatibility, see the loop of `executeArray`.
                    if constexpr (std::is_same_v<ToType, UInt64>)
                        elements[i] = IntHash64Impl::apply(sizes[i]);
                    else
                        elements[i] = IntHash32Impl::apply(sizes[i]);
                }
                if constexpr (first)
                    std::copy_n(elements.data(), num_rows, hashes);
                else
                    Impl::applyCombine(hashes, elements.data(), num_rows);

                /// `rows` holds the rows with an element at `position`, in order, and `chains` their hashes so far.
                size_t num_active = 0;
                for (size_t i = 0; i < num_rows; ++i)
                {
                    rows[num_active] = static_cast<UInt32>(i);
                    chains[num_active] = hashes[i];
                    num_active += sizes[i] != 0;
                }
                size_t position = 0;
                for (; num_active >= min_rows; ++position)
                {
                    for (size_t j = 0; j < num_active; ++j)
                        elements[j] = element_hashes[starts[rows[j]] + position];
                    Impl::applyCombine(chains.data(), elements.data(), num_active);
                    size_t num_left = 0;
                    for (size_t j = 0; j < num_active; ++j)
                    {
                        const UInt32 row = rows[j];
                        hashes[row] = chains[j];
                        rows[num_left] = row;
                        chains[num_left] = chains[j];
                        num_left += sizes[row] > position + 1;
                    }
                    num_active = num_left;
                }
                for (size_t j = 0; j < num_active; ++j)
                {
                    const UInt32 row = rows[j];
                    ToType hash = chains[j];
                    for (size_t e = starts[row] + position; e < starts[row] + sizes[row]; ++e)
                        hash = Impl::combineHashes(hash, element_hashes[e]);
                    hashes[row] = hash;
                }
            }
            return true;
        }
        return false;
    }

    /// The NULL rows of `executeNullable` that are combined with the hash of the previous argument, many at a time. Returns
    /// whether it did that.
    template <bool first>
    static bool combineManyNulls(
        NullMapView null_map,
        typename ColumnVector<ToType>::ContainerView original_vec_to,
        ToType null_hash,
        typename ColumnVector<ToType>::Container & vec_to)
    {
        if constexpr (hashes_many_rows && !first)
        {
            if (hashManyRows())
            {
                PaddedPODArray<UInt64> null_rows;
                for (size_t i = 0; i < null_map.size(); ++i)
                    if (null_map[i])
                        null_rows.push_back(i);
                PaddedPODArray<ToType> hashes(null_rows.size());
                for (size_t j = 0; j < null_rows.size(); ++j)
                    hashes[j] = original_vec_to[null_rows[j]];
                Impl::applyCombineWith(hashes.data(), null_hash, hashes.size());
                for (size_t j = 0; j < null_rows.size(); ++j)
                    vec_to[null_rows[j]] = hashes[j];
                return true;
            }
        }
        return false;
    }

    template <bool first>
    void executeString(const KeyColumnsType & key_cols, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        KeyType key{};
        if constexpr (Keyed)
            key = Impl::getKey(key_cols, 0);
        if (const ColumnString * col_from = checkAndGetColumn<ColumnString>(column))
        {
            typename ColumnString::CharsView data = col_from->getChars();
            typename ColumnString::OffsetsView offsets = col_from->getOffsets();
            size_t size = offsets.size();

            if constexpr (hashes_many_strings)
            {
                if (hashManyStrings())
                {
                    const char * chars = reinterpret_cast<const char *>(data.data());
                    setHashes<first>(key, vec_to, [&](ToType * hashes) { Impl::applyPaddedStrings(chars, offsets.data(), size, hashes); });
                    return;
                }
            }
            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < size; ++i)
            {
                if constexpr (Keyed)
                    if (!key_cols.is_const && i != 0)
                        key = Impl::getKey(key_cols, i);
                const ToType hash
                    = applyPadded(key, reinterpret_cast<const char *>(&data[current_offset]), offsets[i] - current_offset);

                if constexpr (first)
                    vec_to[i] = hash;
                else
                    vec_to[i] = combineHashes(key, vec_to[i], hash);

                current_offset = offsets[i];
            }
        }
        else if (const ColumnFixedString * col_from_fixed = checkAndGetColumn<ColumnFixedString>(column))
        {
            typename ColumnString::CharsView data = col_from_fixed->getChars();
            size_t n = col_from_fixed->getN();
            size_t size = data.size() / n;

            if constexpr (hashes_many_strings)
            {
                if (hashManyStrings())
                {
                    const char * chars = reinterpret_cast<const char *>(data.data());
                    setHashes<first>(key, vec_to, [&](ToType * hashes) { Impl::applyPaddedFixedStrings(chars, n, size, hashes); });
                    return;
                }
            }
            for (size_t i = 0; i < size; ++i)
            {
                if constexpr (Keyed)
                    if (!key_cols.is_const && i != 0)
                        key = Impl::getKey(key_cols, i);
                const ToType hash = applyPadded(key, reinterpret_cast<const char *>(&data[i * n]), n);
                if constexpr (first)
                    vec_to[i] = hash;
                else
                    vec_to[i] = combineHashes(key, vec_to[i], hash);
            }
        }
        else if (const ColumnConst * col_from_const = checkAndGetColumnConstStringOrFixedString(column))
        {
            if constexpr (Keyed)
            {
                if (!key_cols.is_const)
                {
                    ColumnPtr full_column = col_from_const->convertToFullColumn();
                    return executeString<first>(key_cols, full_column.get(), vec_to);
                }
            }
            String value = col_from_const->getValue<String>();
            const ToType hash = apply(key, value.data(), value.size());
            const size_t size = vec_to.size();

            if constexpr (first)
                vec_to.assign(size, hash);
            else if (!combineManyWith(vec_to, hash))
            {
                for (size_t i = 0; i < size; ++i)
                {
                    if constexpr (Keyed)
                        if (!key_cols.is_const && i != 0)
                            key = Impl::getKey(key_cols, i);
                    vec_to[i] = combineHashes(key, vec_to[i], hash);
                }
            }
        }
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                    column->getName(), getName());
    }

    template <bool first>
    void executeArray(const KeyColumnsType & key_cols, const IDataType * type, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        const IDataType * nested_type = typeid_cast<const DataTypeArray &>(*type).getNestedType().get();

        if (const ColumnArray * col_from = checkAndGetColumn<ColumnArray>(column))
        {
            const IColumn * nested_column = &col_from->getData();
            ColumnArray::OffsetsView offsets = col_from->getOffsets();
            const size_t nested_size = nested_column->size();

            typename ColumnVector<ToType>::Container vec_temp(nested_size);
            bool nested_is_first = true;

            if constexpr (Keyed)
            {
                /// When every array is empty the nested column is empty too. There is nothing to
                /// hash, but replicating the key columns would produce empty key columns, and the
                /// recursive call would then read a key for a row that doesn't exist. Skip it.
                if (nested_size != 0)
                {
                    auto key_cols_replicated = key_cols.replicateForArray(offsets);
                    executeForArgument(key_cols_replicated, nested_type, nested_column, vec_temp, nested_is_first);
                }
            }
            else
                executeForArgument(key_cols, nested_type, nested_column, vec_temp, nested_is_first);

            const size_t size = offsets.size();
            if (combineManyArrays<first>(offsets, vec_temp, vec_to))
                return;

            ColumnArray::Offset current_offset = 0;
            KeyType key{};
            if constexpr (Keyed)
                key = Impl::getKey(key_cols, 0);
            for (size_t i = 0; i < size; ++i)
            {
                if constexpr (Keyed)
                    if (!key_cols.is_const && i != 0)
                        key = Impl::getKey(key_cols, i);
                ColumnArray::Offset next_offset = offsets[i];

                /// There are two bugs here, affecting hashes of empty arrays:
                ///  1. If ToType is UInt128, we produce a 32-bit hash,
                ///  2. `hash` doesn't depend on key.
                ///
                /// SELECT reinterpret(sipHash128Keyed((number, number), []), 'UInt128') FROM numbers(2)
                ///
                ///    ┌─reinterpret(⋯ 'UInt128')─┐
                /// 1. │               4249604106 │
                /// 2. │               4249604106 │
                ///    └──────────────────────────┘
                ///
                /// There's no way to fix this without breaking compatibility.
                ToType hash;
                if constexpr (std::is_same_v<ToType, UInt64>)
                    hash = IntHash64Impl::apply(next_offset - current_offset);
                else
                    hash = IntHash32Impl::apply(next_offset - current_offset);

                if constexpr (first)
                    vec_to[i] = hash;
                else
                    vec_to[i] = combineHashes(key, vec_to[i], hash);

                for (size_t j = current_offset; j < next_offset; ++j)
                    vec_to[i] = combineHashes(key, vec_to[i], vec_temp[j]);

                current_offset = offsets[i];
            }
        }
        else if (const ColumnConst * col_from_const = checkAndGetColumnConst<ColumnArray>(column))
        {
            /// NOTE: here, of course, you can do without the materialization of the column.
            ColumnPtr full_column = col_from_const->convertToFullColumn();
            executeArray<first>(key_cols, type, full_column.get(), vec_to);
        }
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                    column->getName(), getName());
    }

    template <bool first>
    void executeNothing(const KeyColumnsType &, const IColumn *, typename ColumnVector<ToType>::Container & vec_to) const
    {
        /// This value shouldn't affect anything, it should only appear inside null Nullable or
        /// empty Array, where the caller will ignore this and assign their own hash value.
        /// Fill it with zeroes just in case, to avoid leaking memory contents if something's broken.
        vec_to.assign(vec_to.size(), ToType(0));
    }

    template <bool first>
    void executeNullable(const KeyColumnsType & key_cols, const IDataType * from_type, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        if (const auto * col_from = checkAndGetColumn<ColumnNullable>(column))
        {
            const auto * nested_type = assert_cast<const DataTypeNullable &>(*from_type).getNestedType().get();
            const auto & nested_col = col_from->getNestedColumn();

            KeyType key {};
            ToType null_hash;
            if constexpr (Keyed)
            {
                /// Make the hash depend on key.
                key = Impl::getKey(key_cols, 0);
                null_hash = combineHashes(key, static_cast<ToType>(NULL_HASH), 0);
            }
            else
            {
                if constexpr (requires { Impl::custom_null_hash; })
                    null_hash = Impl::custom_null_hash;
                else
                    null_hash = static_cast<ToType>(NULL_HASH);
            }

            typename ColumnVector<ToType>::Container original_vec_to;
            if (!first)
                original_vec_to.assign(vec_to);

            /// Make sure non-null values are hashed exactly as if the type were non-Nullable.
            bool is_first = first;
            executeForArgument(key_cols, nested_type, &nested_col, vec_to, is_first);

            /// A column without a null map has no NULLs.
            auto null_map = col_from->tryGetNullMapData();
            if (!null_map)
                return;

            if (combineManyNulls<first>(*null_map, original_vec_to, null_hash, vec_to))
                return;
            for (size_t i = 0; i < vec_to.size(); ++i)
            {
                if (!col_from->isNullAt(i))
                    continue;

                if constexpr (Keyed)
                {
                    if (!key_cols.is_const && i != 0)
                    {
                        key = Impl::getKey(key_cols, i);
                        null_hash = combineHashes(key, static_cast<ToType>(NULL_HASH), 0);
                    }
                }

                if constexpr (first)
                    vec_to[i] = null_hash;
                else
                    vec_to[i] = combineHashes(key, original_vec_to[i], null_hash);
            }
        }
        else if (const ColumnConst * col_from_const = checkAndGetColumnConst<ColumnNullable>(column))
        {
            ColumnPtr full_column = col_from_const->convertToFullColumn();
            executeNullable<first>(key_cols, from_type, full_column.get(), vec_to);
        }
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                column->getName(), getName());
    }

    /// Not if the key can be different in every row, and not if the function throws for some values:
    /// a dictionary can have values that no row uses.
    static constexpr bool can_hash_dictionary = !Keyed && !std::is_same_v<Impl, JavaHashUTF16LEImpl>;

    /// A block can have a dictionary with more values than it has rows, or with large values that no row uses.
    static bool isCheaperToHashDictionary(const ColumnLowCardinality & column)
    {
        const size_t rows = column.size();
        if (column.getDictionary().size() > rows)
            return false;

        const auto * strings = typeid_cast<const ColumnString *>(column.getDictionary().getNestedNotNullableColumn().get());
        if (!strings)
            return true;

        /// To hash a row costs more than to hash these bytes, even if its value is short.
        const size_t min_bytes_of_rows = rows * 4;
        const size_t dictionary_bytes = strings->getChars().size();
        if (dictionary_bytes <= min_bytes_of_rows)
            return true;

        /// Estimated from a sample, because to read the size of every value takes a noticeable part of the time of a cheap hash function.
        const IColumn & positions = column.getIndexes();
        const size_t step = rows / 256 + 1;
        size_t bytes_of_rows = 0;
        for (size_t row = 0; row < rows; row += step)
            bytes_of_rows += strings->getDataAt(positions.getUInt(row)).size() * step;
        return dictionary_bytes <= bytes_of_rows + min_bytes_of_rows;
    }

    /// The hash of a value does not depend on its row, so the values of the dictionary are hashed once, and the rows take these hashes.
    template <bool first>
    void executeLowCardinality(const KeyColumnsType & key_cols, const IDataType * from_type, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to) const
    {
        const auto * value_type = assert_cast<const DataTypeLowCardinality &>(*from_type).getDictionaryType().get();
        const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column);

        /// A column that is not `LowCardinality` is a constant.
        if (!can_hash_dictionary || !low_cardinality || !isCheaperToHashDictionary(*low_cardinality))
        {
            ColumnPtr full_column = recursiveRemoveLowCardinality(column->getPtr());
            executeAny<first>(key_cols, value_type, full_column.get(), vec_to);
            return;
        }

        ColumnPtr values = low_cardinality->getDictionary().getNestedColumn();
        typename ColumnVector<ToType>::Container value_hashes(values->size());
        executeAny<true>(key_cols, value_type, values.get(), value_hashes);

        setHashes<first>(KeyType{}, vec_to, [&](ToType * hashes)
        {
            const IColumn & positions = low_cardinality->getIndexes();
            const bool is_known_type = castTypeToEither<ColumnUInt8, ColumnUInt16, ColumnUInt32, ColumnUInt64>(&positions, [&](const auto & column_positions)
            {
                const auto * data = column_positions.getData().data();
                for (size_t i = 0, size = column_positions.size(); i < size; ++i)
                    hashes[i] = value_hashes[data[i]];
                return true;
            });
            if (!is_known_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} of positions in a dictionary", positions.getName());
        });
    }

    template <bool first>
    void executeAny(const KeyColumnsType & key_cols, const IDataType * from_type, const IColumn * icolumn, typename ColumnVector<ToType>::Container & vec_to) const
    {
        WhichDataType which(from_type);

        if (icolumn->size() != vec_to.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Argument column '{}' size {} doesn't match result column size {} of function {}",
                icolumn->getName(), icolumn->size(), vec_to.size(), getName());

        if constexpr (Keyed)
            if (key_cols.size() != vec_to.size() && key_cols.size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Key column size {} doesn't match result column size {} of function {}", key_cols.size(), vec_to.size(), getName());

        if      (which.isUInt8()) executeIntType<UInt8, first>(key_cols, icolumn, vec_to);
        else if (which.isUInt16()) executeIntType<UInt16, first>(key_cols, icolumn, vec_to);
        else if (which.isUInt32()) executeIntType<UInt32, first>(key_cols, icolumn, vec_to);
        else if (which.isUInt64()) executeIntType<UInt64, first>(key_cols, icolumn, vec_to);
        else if (which.isInt8()) executeIntType<Int8, first>(key_cols, icolumn, vec_to);
        else if (which.isInt16()) executeIntType<Int16, first>(key_cols, icolumn, vec_to);
        else if (which.isInt32()) executeIntType<Int32, first>(key_cols, icolumn, vec_to);
        else if (which.isInt64()) executeIntType<Int64, first>(key_cols, icolumn, vec_to);
        else if (which.isUUID()) executeBigIntType<UUID, first>(key_cols, icolumn, vec_to);
        else if (which.isIPv4()) executeIntType<IPv4, first>(key_cols, icolumn, vec_to);
        else if (which.isIPv6()) executeBigIntType<IPv6, first>(key_cols, icolumn, vec_to);
        else if (which.isEnum8()) executeIntType<Int8, first>(key_cols, icolumn, vec_to);
        else if (which.isEnum16()) executeIntType<Int16, first>(key_cols, icolumn, vec_to);
        else if (which.isDate()) executeIntType<UInt16, first>(key_cols, icolumn, vec_to);
        else if (which.isDate32()) executeIntType<Int32, first>(key_cols, icolumn, vec_to);
        else if (which.isDateTime()) executeIntType<UInt32, first>(key_cols, icolumn, vec_to);
        else if (which.isFloat32()) executeIntType<Float32, first>(key_cols, icolumn, vec_to);
        else if (which.isFloat64()) executeIntType<Float64, first>(key_cols, icolumn, vec_to);
        else if (which.isString()) executeString<first>(key_cols, icolumn, vec_to);
        else if (which.isFixedString()) executeString<first>(key_cols, icolumn, vec_to);
        else if (which.isArray()) executeArray<first>(key_cols, from_type, icolumn, vec_to);
        else if (which.isNothing()) executeNothing<first>(key_cols, icolumn, vec_to);
        else if (which.isNullable()) executeNullable<first>(key_cols, from_type, icolumn, vec_to);
        else if (which.isLowCardinality()) executeLowCardinality<first>(key_cols, from_type, icolumn, vec_to);
        else if (!executeNumberBytes<first>(key_cols, *from_type, icolumn, vec_to))
            executeGeneric<first>(key_cols, icolumn, vec_to, from_type);
    }

    /// Return a fixed random-looking magic number when input is empty.
    static constexpr auto filler = 0xe28dbde7fe22e41c;

    void executeForArgument(const KeyColumnsType & key_cols, const IDataType * type, const IColumn * column, typename ColumnVector<ToType>::Container & vec_to, bool & is_first) const
    {
        /// Flattening of tuples.
        if (const ColumnTuple * tuple = typeid_cast<const ColumnTuple *>(column))
        {
            const auto & tuple_columns = tuple->getColumns();
            const DataTypes & tuple_types = typeid_cast<const DataTypeTuple &>(*type).getElements();
            size_t tuple_size = tuple_columns.size();

            if (0 == tuple_size && is_first)
                for (auto & hash : vec_to)
                    hash = static_cast<ToType>(filler);

            for (size_t i = 0; i < tuple_size; ++i)
                executeForArgument(key_cols, tuple_types[i].get(), tuple_columns[i].get(), vec_to, is_first);
        }
        else if (const ColumnTuple * tuple_const = checkAndGetColumnConstData<ColumnTuple>(column))
        {
            const auto & tuple_columns = tuple_const->getColumns();
            const DataTypes & tuple_types = typeid_cast<const DataTypeTuple &>(*type).getElements();
            size_t tuple_size = tuple_columns.size();

            if (0 == tuple_size && is_first)
                for (auto & hash : vec_to)
                    hash = static_cast<ToType>(filler);

            for (size_t i = 0; i < tuple_size; ++i)
            {
                auto tmp = ColumnConst::create(tuple_columns[i], column->size());
                executeForArgument(key_cols, tuple_types[i].get(), tmp.get(), vec_to, is_first);
            }
        }
        else if (const auto * map = checkAndGetColumn<ColumnMap>(column))
        {
            const auto & type_map = assert_cast<const DataTypeMap &>(*type);
            executeForArgument(key_cols, type_map.getNestedType().get(), map->getNestedColumnPtr().get(), vec_to, is_first);
        }
        else if (const auto * const_map = checkAndGetColumnConst<ColumnMap>(column))
        {
            executeForArgument(key_cols, type, const_map->convertToFullColumnIfConst().get(), vec_to, is_first);
        }
        else
        {
            if (is_first)
                executeAny<true>(key_cols, type, column, vec_to);
            else
                executeAny<false>(key_cols, type, column, vec_to);
        }

        is_first = false;
    }

public:
    String getName() const override
    {
        return name;
    }
    bool isVariadic() const override
    {
        if constexpr (requires { Impl::number_of_arguments; })
            return false;
        else
            return true;
    }
    size_t getNumberOfArguments() const override
    {
        if constexpr (requires { Impl::number_of_arguments; })
            return Impl::number_of_arguments;
        else
            return 0;
    }
    bool useDefaultImplementationForNulls() const override
    {
        if constexpr (requires { Impl::use_default_implementation_for_nulls; })
            return Impl::use_default_implementation_for_nulls;
        else
            return true;
    }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool canBeExecutedOnLowCardinalityColumns() const override { return can_hash_dictionary; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Disable default Variant implementation for compatibility.
    /// Hash values must remain stable, so we don't want the Variant adaptor to change hash computation.
    bool useDefaultImplementationForVariant() const override { return false; }

    String getSignatureString() const override
    {
        /// backward-compatible: UInt128 hashes serialize to FixedString(16) unless the trait
        /// opts into returning UInt128 directly. Functions in this family are variadic;
        /// individual implementations may reject zero arguments at execute time.
        const String ret = (std::is_same_v<ToType, UInt128> && !Impl::return_bigint_instead_of_fixedstring)
            ? "FixedString(16)"
            : DataTypeNumber<ToType>{}.getName();
        return "([Any], ...) -> " + ret;
    }

    /// Keep the type-aware override so master's per-Impl `check_all_arguments_are_strings` validation is
    /// still enforced (the declarative `[Any]` signature above cannot express a per-Impl compile-time
    /// constraint, so it remains documentation-only for this family). The `ColumnsWithTypeAndName`
    /// overload must also be overridden: otherwise the base-class overload would apply the `[Any]`
    /// signature on the normal resolution path and skip this validation, letting e.g. an `Array`
    /// argument reach `xxHash64Spark`, whose `combineHashes` throws `LOGICAL_ERROR` and aborts
    /// builds with assertions enabled.
    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            types[i] = arguments[i].type;
        return getReturnTypeImpl(types);
    }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if constexpr (requires { Impl::check_all_arguments_are_strings; })
        {
            if (Impl::check_all_arguments_are_strings)
            {
                for (const auto & argument : arguments)
                {
                    const DataTypePtr nested_type = removeNullable(argument);
                    const WhichDataType which(nested_type);
                    if (!which.isString() && !which.isNothing())
                        throw Exception(
                            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of argument of function {}. Must be String or NULL",
                            argument->getName(),
                            getName());
                }
            }
        }

        /// backward-compatible
        if constexpr (std::is_same_v<ToType, UInt128> && !Impl::return_bigint_instead_of_fixedstring)
        {
            return make_intrusive<DataTypeFixedString>(sizeof(UInt128));
        }
        else
            return make_intrusive<DataTypeNumber<ToType>>();
    }

    DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        /// backward-compatible
        if constexpr (std::is_same_v<ToType, UInt128> && !Impl::return_bigint_instead_of_fixedstring)
        {
            return make_intrusive<DataTypeFixedString>(sizeof(UInt128));
        }
        else
            return make_intrusive<DataTypeNumber<ToType>>();
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_to = ColumnVector<ToType>::create(input_rows_count);

        if (input_rows_count != 0)
        {
            typename ColumnVector<ToType>::Container & vec_to = col_to->getData();

            /// If using a "keyed" algorithm, the first argument is the key and
            /// the data starts from the second argument.
            /// Otherwise there is no key and all arguments are interpreted as data.
            constexpr size_t first_data_argument = Keyed;

            if (arguments.size() <= first_data_argument)
                vec_to.assign(input_rows_count, static_cast<ToType>(filler));

            KeyColumnsType key_cols{};
            if constexpr (Keyed)
                if (!arguments.empty())
                    key_cols = Impl::parseKeyColumns(arguments[0]);

            /// The function supports arbitrary number of arguments of arbitrary types.
            bool is_first_argument = true;
            for (size_t i = first_data_argument; i < arguments.size(); ++i)
            {
                const auto & col = arguments[i];
                executeForArgument(key_cols, col.type.get(), col.column.get(), vec_to, is_first_argument);
            }
        }

        if constexpr (std::is_same_v<ToType, UInt128> && !Impl::return_bigint_instead_of_fixedstring) /// backward-compatible
        {
            if constexpr (std::endian::native == std::endian::big)
                std::ranges::for_each(col_to->getData(), transformEndianness<std::endian::little, std::endian::native, ToType>);

            auto col_to_fixed_string = ColumnFixedString::create(sizeof(UInt128));
            const auto & data = col_to->getData();
            auto & chars = col_to_fixed_string->getChars();
            chars.resize(data.size() * sizeof(UInt128));
            memcpy(chars.data(), data.data(), data.size() * sizeof(UInt128));
            return col_to_fixed_string;
        }

        return col_to;
    }

    static ToType apply(const KeyType & key, const char * begin, size_t size)
    {
        if constexpr (Keyed)
            return Impl::applyKeyed(key, begin, size);
        else
            return Impl::apply(begin, size);
    }

    /// For a value of a fixed-size type, which takes `size` bytes.
    ///
    /// For a value of more than 8 bytes the function of `Impl` is inlined by force, here and in `ValueBytesHash`,
    /// so that it is compiled for this size. The compiler does not do it by itself in a loop that several types share,
    /// and a function that takes the size as an argument has a loop over the blocks of the data and a switch for its
    /// tail: `xxHash32` of a 16-byte value took twice the instructions when it was a call.
    ///
    /// The smaller values are left to the compiler, which inlines them. The inlining by force is done before the other
    /// optimizations, and the code that comes out of it is different: the loop of `xxHash32` of an 8-byte value
    /// had the same number of instructions and took 6% more cycles.
    template <size_t size>
    static ToType applyFixedSize(const KeyType & key, const char * value)
    {
        if constexpr (!Keyed && requires { Impl::template applyFixedSize<size>(value); })
            return Impl::template applyFixedSize<size>(value);
        else if constexpr (!Keyed && size > 8)
            [[clang::always_inline]] return Impl::apply(value, size);
        else
            return apply(key, value, size);
    }

    /// For data that is followed by at least 7 readable bytes, such as a value of a padded column.
    static ALWAYS_INLINE ToType applyPadded(const KeyType & key, const char * begin, size_t size)
    {
        if constexpr (!Keyed && requires { Impl::applyPadded(begin, size); })
            return Impl::applyPadded(begin, size);
        else
            return apply(key, begin, size);
    }

    static ToType combineHashes(const KeyType & key, ToType h1, ToType h2)
    {
        if constexpr (Keyed)
            return Impl::combineHashesKeyed(key, h1, h2);
        else
            return Impl::combineHashes(h1, h2);
    }
};

) // DECLARE_X86_64_MULTITARGET_CODE

struct ImplWyHash64;

/// Which arguments an implementation wants the AVX-512 body for. Measured v3 against v4 over every
/// legal (function, argument type) pair: AVX-512 wins nearly everywhere, and the three exceptions are
/// below. Ratios are the geometric mean over the types in each class.
///
/// `javaHash` and `hiveHash` are a byte-serial `h = 31 * h + c` chain, run once per input byte. The
/// AVX2 body vectorizes that loop across rows; at 512 bits LLVM's cost model abandons vectorization
/// and emits scalar code instead. The trip count decides which way it goes, so the choice follows the
/// argument width rather than the function: 1.16x faster for arguments of 8 bytes and under, 0.56x for
/// 16- and 32-byte ones (`UUID`, `IPv6`, `(U)Int128/256`, `Decimal128/256`), a tie for strings.
///
/// `wyHash64` is 0.85x on arguments of 8 bytes and under and ties on everything else, so AVX-512 buys
/// it nothing at any width.
///
/// Everything else stays on AVX-512, worth up to 1.93x (`xxHash64`), 1.71x (`xxh3`), 1.57x
/// (`murmurHash2_64`) and 1.44x (`cityHash64`).
enum class HashAVX512Usage : uint8_t
{
    Always,
    /// Only when every argument is a fixed-size value of at most 8 bytes.
    NarrowOnly,
    Never,
};

template <typename Impl>
constexpr HashAVX512Usage hash_avx512_usage = HashAVX512Usage::Always;
template <> inline constexpr HashAVX512Usage hash_avx512_usage<JavaHashImpl> = HashAVX512Usage::NarrowOnly;
template <> inline constexpr HashAVX512Usage hash_avx512_usage<HiveHashImpl> = HashAVX512Usage::NarrowOnly;
template <> inline constexpr HashAVX512Usage hash_avx512_usage<ImplWyHash64> = HashAVX512Usage::Never;

/// The implementation is picked once, from what the CPU supports. Everything except execution comes from
/// the default implementation, which this class derives from.
template <typename Impl, bool Keyed = false, typename KeyType = char, typename KeyColumnsType = char>
class FunctionAnyHash : public TargetSpecific::Default::FunctionAnyHash<Impl, Keyed, KeyType, KeyColumnsType>
{
public:
    explicit FunctionAnyHash([[maybe_unused]] ContextPtr context)
    {
#if USE_X86_64_MULTITARGET_CODE
        if constexpr (hash_avx512_usage<Impl> != HashAVX512Usage::Never)
        {
            if (isArchSupported(TargetArch::x86_64_v4))
                avx512_impl = std::make_unique<TargetSpecific::x86_64_v4::FunctionAnyHash<Impl, Keyed, KeyType, KeyColumnsType>>();
        }
#endif
        baseline_impl = makeBaselineImpl();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (avx512_impl && wantsAVX512(arguments))
            return avx512_impl->executeImpl(arguments, result_type, input_rows_count);
        return baseline_impl->executeImpl(arguments, result_type, input_rows_count);
    }

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionAnyHash>(context);
    }

private:
    static std::unique_ptr<IFunction> makeBaselineImpl()
    {
#if USE_X86_64_MULTITARGET_CODE && !defined(__AVX2__)
        /// See the note in `FunctionIntHash`: only the v2-pinned translation units get here.
        if (isArchSupported(TargetArch::x86_64_v3))
            return std::make_unique<TargetSpecific::x86_64_v3::FunctionAnyHash<Impl, Keyed, KeyType, KeyColumnsType>>();
#endif
        return std::make_unique<TargetSpecific::Default::FunctionAnyHash<Impl, Keyed, KeyType, KeyColumnsType>>();
    }

    static bool wantsAVX512(const ColumnsWithTypeAndName & arguments)
    {
        if constexpr (hash_avx512_usage<Impl> == HashAVX512Usage::NarrowOnly)
        {
            for (const auto & argument : arguments)
            {
                if (!argument.type->haveMaximumSizeOfValue() || argument.type->getMaximumSizeOfValueInMemory() > 8)
                    return false;
            }
        }
        return true;
    }

    std::unique_ptr<IFunction> baseline_impl;
    /// Null when the CPU has no AVX-512, or when this implementation never wants it.
    std::unique_ptr<IFunction> avx512_impl;
};


struct URLHashImpl
{
    static UInt64 apply(const char * data, const size_t size)
    {
        /// do not take last slash, '?' or '#' character into account
        if (size > 0 && (data[size - 1] == '/' || data[size - 1] == '?' || data[size - 1] == '#'))
            return CityHash_v1_0_2::CityHash64(data, size - 1);

        return CityHash_v1_0_2::CityHash64(data, size);
    }
};


struct URLHierarchyHashImpl
{
    static size_t findLevelLength(const UInt64 level, const char * begin, const char * end)
    {
        const auto * pos = begin;

        /// Let's parse everything that goes before the path

        /// Suppose that the protocol has already been changed to lowercase.
        while (pos < end && ((*pos >= 'a' && *pos <= 'z') || (*pos >= '0' && *pos <= '9')))
            ++pos;

        /** We will calculate the hierarchy only for URLs in which there is a protocol, and after it there are two slashes.
          * (http, file - fit, mailto, magnet - do not fit), and after two slashes there is still something
          * For the rest, simply return the full URL as the only element of the hierarchy.
          */
        if (pos == begin || pos == end || !(end - pos > 3 && pos[0] == ':' && pos[1] == '/' && pos[2] == '/'))
        {
            return 0 == level ? end - begin : 0;
        }
        pos += 3;

        /// The domain for simplicity is everything that after the protocol and the two slashes, until the next slash or before `?` or `#`
        while (pos < end && !(*pos == '/' || *pos == '?' || *pos == '#'))
            ++pos;

        if (pos != end)
            ++pos;

        if (0 == level)
            return pos - begin;

        UInt64 current_level = 0;

        while (current_level != level && pos < end)
        {
            /// We go to the next `/` or `?` or `#`, skipping all at the beginning.
            while (pos < end && (*pos == '/' || *pos == '?' || *pos == '#'))
                ++pos;
            if (pos == end)
                break;
            while (pos < end && !(*pos == '/' || *pos == '?' || *pos == '#'))
                ++pos;

            if (pos != end)
                ++pos;

            ++current_level;
        }

        return current_level == level ? pos - begin : 0;
    }

    static UInt64 apply(const UInt64 level, const char * data, const size_t size)
    {
        return URLHashImpl::apply(data, findLevelLength(level, data, data + size));
    }
};


class FunctionURLHash final : public IFunction
{
public:
    static constexpr auto name = "URLHash";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionURLHash>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Disable default Variant implementation for compatibility.
    /// Hash values must remain stable, so we don't want the Variant adaptor to change hash computation.
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String, [Integer]) -> UInt64";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeUInt64>();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        const auto arg_count = arguments.size();

        if (arg_count == 1)
            return executeSingleArg(arguments);
        if (arg_count == 2)
            return executeTwoArgs(arguments);
        throw Exception(ErrorCodes::LOGICAL_ERROR, "got into IFunction::execute with unexpected number of arguments");
    }

private:
    [[nodiscard]] ColumnPtr executeSingleArg(const ColumnsWithTypeAndName & arguments) const
    {
        const auto * col_untyped = arguments.front().column.get();

        if (const auto * col_from = checkAndGetColumn<ColumnString>(col_untyped))
        {
            const auto size = col_from->size();
            auto col_to = ColumnUInt64::create(size);

            const auto & chars = col_from->getChars();
            const auto & offsets = col_from->getOffsets();
            auto & out = col_to->getData();

            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < size; ++i)
            {
                out[i] = URLHashImpl::apply(
                    reinterpret_cast<const char *>(&chars[current_offset]),
                    offsets[i] - current_offset);

                current_offset = offsets[i];
            }

            return col_to;
        }
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", arguments[0].column->getName(), getName());
    }

    [[nodiscard]] ColumnPtr executeTwoArgs(const ColumnsWithTypeAndName & arguments) const
    {
        const auto * level_col = arguments.back().column.get();
        const auto * col_untyped = arguments.front().column.get();
        size_t size = col_untyped->size();

        if (const auto * col_from = checkAndGetColumn<ColumnString>(col_untyped))
        {
            auto col_to = ColumnUInt64::create(size);

            const auto & chars = col_from->getChars();
            const auto & offsets = col_from->getOffsets();
            auto & out = col_to->getData();

            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < size; ++i)
            {
                out[i] = URLHierarchyHashImpl::apply(
                    level_col->getUInt(i),
                    reinterpret_cast<const char *>(&chars[current_offset]),
                    offsets[i] - current_offset);

                current_offset = offsets[i];
            }

            return col_to;
        }
        if (const auto * col_const_from = checkAndGetColumnConstData<ColumnString>(col_untyped))
        {
            auto col_to = ColumnUInt64::create(size);
            auto & out = col_to->getData();

            const auto & chars = col_const_from->getChars();
            const auto & offsets = col_const_from->getOffsets();

            for (size_t i = 0; i < size; ++i)
            {
                out[i] = URLHierarchyHashImpl::apply(level_col->getUInt(i), reinterpret_cast<const char *>(chars.data()), offsets[0]);
            }

            return col_to;
        }
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", arguments[0].column->getName(), getName());
    }
};

struct ImplWyHash64
{
    static constexpr auto name = "wyHash64";
    using ReturnType = UInt64;

    static UInt64 apply(const char * s, const size_t len) { return wyhash(s, len, 0); }
    static UInt64 combineHashes(UInt64 h1, UInt64 h2) { return combineHashesFunc<UInt64, ImplWyHash64>(h1, h2); }

    static constexpr bool use_int_hash_for_pods = false;
    static constexpr bool return_bigint_instead_of_fixedstring = false;
};

struct NameIntHash32 { static constexpr auto name = "intHash32"; };
struct NameIntHash64 { static constexpr auto name = "intHash64"; };

using FunctionSipHash64 = FunctionAnyHash<SipHash64Impl>;
using FunctionSipHash64Keyed = FunctionAnyHash<SipHash64KeyedImpl, true, SipHash64KeyedImpl::Key, SipHash64KeyedImpl::KeyColumns>;
using FunctionIntHash32 = FunctionIntHash<IntHash32Impl, NameIntHash32>;
using FunctionIntHash64 = FunctionIntHash<IntHash64Impl, NameIntHash64>;
using FunctionHalfMD5 = FunctionAnyHash<HalfMD5Impl>;
using FunctionSipHash128 = FunctionAnyHash<SipHash128Impl>;
using FunctionSipHash128Keyed = FunctionAnyHash<SipHash128KeyedImpl, true, SipHash128KeyedImpl::Key, SipHash128KeyedImpl::KeyColumns>;
using FunctionSipHash128Reference = FunctionAnyHash<SipHash128ReferenceImpl>;
using FunctionSipHash128ReferenceKeyed
    = FunctionAnyHash<SipHash128ReferenceKeyedImpl, true, SipHash128ReferenceKeyedImpl::Key, SipHash128ReferenceKeyedImpl::KeyColumns>;
using FunctionCityHash64 = FunctionAnyHash<ImplCityHash64>;
using FunctionFarmFingerprint64 = FunctionAnyHash<ImplFarmFingerprint64>;
using FunctionFarmHash64 = FunctionAnyHash<ImplFarmHash64>;
using FunctionMetroHash64 = FunctionAnyHash<ImplMetroHash64>;

using FunctionMurmurHash2_32 = FunctionAnyHash<MurmurHash2Impl32>;
using FunctionMurmurHash2_64 = FunctionAnyHash<MurmurHash2Impl64>;
using FunctionGccMurmurHash = FunctionAnyHash<GccMurmurHashImpl>;
using FunctionKafkaMurmurHash = FunctionAnyHash<KafkaMurmurHashImpl>;
using FunctionMurmurHash3_32 = FunctionAnyHash<MurmurHash3Impl32>;
using FunctionMurmurHash3_64 = FunctionAnyHash<MurmurHash3Impl64>;
using FunctionMurmurHash3_128 = FunctionAnyHash<MurmurHash3Impl128>;

using FunctionJavaHash = FunctionAnyHash<JavaHashImpl>;
using FunctionJavaHashUTF16LE = FunctionAnyHash<JavaHashUTF16LEImpl>;
using FunctionHiveHash = FunctionAnyHash<HiveHashImpl>;

using FunctionXxHash32 = FunctionAnyHash<ImplXxHash32>;
using FunctionXxHash64 = FunctionAnyHash<ImplXxHash64>;
using FunctionXxHash64Spark = FunctionAnyHash<ImplXxHash64Spark>;
using FunctionXXH3 = FunctionAnyHash<ImplXXH3>;
using FunctionXXH3_128 = FunctionAnyHash<ImplXXH3_128>;

using FunctionWyHash64 = FunctionAnyHash<ImplWyHash64>;
}

#pragma clang attribute pop

#pragma clang diagnostic pop
