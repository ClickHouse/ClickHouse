#pragma once

#include "config.h"

#if USE_DATASKETCHES

#include <boost/noncopyable.hpp>
#include <memory>
#include <hll.hpp>
#include <AggregateFunctions/SketchDataUtils.h>
#include <Core/Types.h>

namespace DB
{

const int DEFAULT_LG_K = 10;
const int MAX_LG_K = 21;
const auto DEFAULT_HLL_TYPE = datasketches::HLL_4; // this is the default, but explicit here for illustration

template <typename Key>
class HLLSketchData : private boost::noncopyable
{
private:
    std::unique_ptr<datasketches::hll_sketch> sk_update;
    std::unique_ptr<datasketches::hll_union> sk_union;

    uint8_t lg_k;
    datasketches::target_hll_type type;
    /// Whether lg_k / type were explicitly requested by the user (as opposed to being defaults).
    /// When they were not, the union must not degrade input sketches to the default precision:
    /// it is created with the maximum lg_k (an `hll_union` adapts downward to the smallest lg_k
    /// among its inputs, so this preserves each input sketch's precision), and the output
    /// representation is inferred deterministically from all non-empty input sketches.
    bool lg_k_explicit;
    bool type_explicit;

    /// Configuration of the empty input sketches seen so far (only tracked when lg_k or type
    /// were not given explicitly). `hll_union::update` ignores empty sketches, so a union fed
    /// only with empty sketches would otherwise re-emit an empty sketch with the default
    /// configuration, rewriting valid empty upstream sketches. Combined order-independently
    /// (smallest lg_k, widest type), so a single empty input round-trips unchanged.
    bool has_empty_input = false;
    uint8_t empty_input_lg_k = 0;
    datasketches::target_hll_type empty_input_type = DEFAULT_HLL_TYPE;

    /// Smallest lg_k among the non-empty input sketches (only meaningful when lg_k was not given
    /// explicitly). An `hll_union` adapts downward to the input lg_k only for dense (`HLL` mode)
    /// inputs: sparse (`LIST` / `SET` mode) inputs are streamed coupon by coupon into the union's
    /// own sketch, which starts at `MAX_LG_K`. The result is therefore downsampled to this lg_k,
    /// so that merging many small sketches does not inflate their precision (and size).
    uint8_t min_input_lg_k = MAX_LG_K;

    /// Invariant: at most one of `sk_update` and `sk_union` is non-null, so there is a single
    /// authoritative state. Once a union exists, raw values are inserted into it directly.
    template <typename... Args>
    void updateWith(Args &&... args)
    {
        if (sk_union)
            sk_union->update(std::forward<Args>(args)...);
        else
        {
            if (!sk_update)
                sk_update = std::make_unique<datasketches::hll_sketch>(datasketches::hll_sketch(lg_k, type));
            sk_update->update(std::forward<Args>(args)...);
        }
    }

    datasketches::hll_union * getHLLUnion()
    {
        if (!sk_union)
        {
            sk_union = std::make_unique<datasketches::hll_union>(datasketches::hll_union(lg_k_explicit ? lg_k : MAX_LG_K));
            if (sk_update)
            {
                noteInputLgK(*sk_update);
                sk_union->update(*sk_update);
                sk_update = nullptr;
            }
        }
        return sk_union.get();
    }

    void noteInputLgK(const datasketches::hll_sketch & sk)
    {
        if (!lg_k_explicit && !sk.is_empty())
            min_input_lg_k = std::min(min_input_lg_k, sk.get_lg_config_k());
    }

    void adoptTypeFrom(const datasketches::hll_sketch & sk)
    {
        if (!type_explicit && !sk.is_empty())
            type = std::max(type, sk.get_target_type());
        noteInputLgK(sk);
        if (sk.is_empty())
            noteEmptyInput(sk.get_lg_config_k(), sk.get_target_type());
    }

    /// Result of the union with the target type, downsampled to the smallest input lg_k
    /// when lg_k was not given explicitly.
    [[nodiscard]] datasketches::hll_sketch getUnionResult(datasketches::target_hll_type result_type) const
    {
        if (!lg_k_explicit && sk_union->get_lg_config_k() > min_input_lg_k)
        {
            datasketches::hll_union downsampled(min_input_lg_k);
            downsampled.update(sk_union->get_result(result_type));
            return downsampled.get_result(result_type);
        }
        return sk_union->get_result(result_type);
    }

    void noteEmptyInput(uint8_t input_lg_k, datasketches::target_hll_type input_type)
    {
        if (lg_k_explicit && type_explicit)
            return;
        if (!has_empty_input)
        {
            has_empty_input = true;
            empty_input_lg_k = input_lg_k;
            empty_input_type = input_type;
        }
        else
        {
            empty_input_lg_k = std::min(empty_input_lg_k, input_lg_k);
            empty_input_type = std::max(empty_input_type, input_type);
        }
    }

    /// Serialized result of the union: an empty union fed with empty input sketches
    /// reproduces their configuration for the parameters that were not given explicitly.
    [[nodiscard]] datasketches::hll_sketch::vector_bytes serializeUnionResult() const
    {
        if (has_empty_input && sk_union->is_empty())
        {
            datasketches::hll_sketch empty(
                lg_k_explicit ? lg_k : empty_input_lg_k,
                type_explicit ? type : std::max(type, empty_input_type));
            return empty.serialize_compact();
        }
        return getUnionResult(type).serialize_compact();
    }

public:
    using value_type = Key;

    HLLSketchData() : lg_k(DEFAULT_LG_K), type(DEFAULT_HLL_TYPE), lg_k_explicit(true), type_explicit(true) {}

    HLLSketchData(uint8_t lg_k_, datasketches::target_hll_type type_, bool lg_k_explicit_ = true, bool type_explicit_ = true)
        : lg_k(lg_k_), type(type_), lg_k_explicit(lg_k_explicit_), type_explicit(type_explicit_) {}

    ~HLLSketchData() = default;

    void insertOriginal(std::string_view value)
    {
        /// Match Apache DataSketches string semantics: `hll_sketch::update(const std::string &)`
        /// ignores empty strings, while the raw-bytes overload used below would hash a
        /// zero-length buffer and count it as a distinct element, producing sketches
        /// incompatible with native DataSketches string producers.
        if (value.empty())
            return;
        updateWith(value.data(), value.size());
    }

    template <typename Value>
    void insert(Value value)
    {
        /// DataSketches hll_sketch supports a limited set of primitive overloads.
        /// Types without a DataSketches-compatible encoding (e.g. Int256) are rejected
        /// by `serializedHLL` up front; the raw-bytes branch below remains only for
        /// template instantiations that are never reached from interoperable sketches.
        if constexpr (std::is_same_v<Value, BFloat16>)
        {
            updateWith(static_cast<float>(value));
        }
        else if constexpr (std::is_floating_point_v<Value>)
        {
            updateWith(static_cast<double>(value));
        }
        else if constexpr (std::is_integral_v<Value> && sizeof(Value) <= sizeof(UInt64))
        {
            /// Dispatch to the width-matching DataSketches overload. This is required for
            /// interoperability: DataSketches hashes uint8/16/32 through the same-width signed
            /// type (sign-extending it to int64), so widening them to UInt64 here would produce
            /// sketches incompatible with native DataSketches producers for values above the
            /// signed range of the type.
            if constexpr (std::is_signed_v<Value>)
                updateWith(static_cast<Int64>(value));
            else if constexpr (sizeof(Value) == 1)
                updateWith(static_cast<uint8_t>(value));
            else if constexpr (sizeof(Value) == 2)
                updateWith(static_cast<uint16_t>(value));
            else if constexpr (sizeof(Value) == 4)
                updateWith(static_cast<uint32_t>(value));
            else
                updateWith(static_cast<uint64_t>(value));
        }
        else
        {
            updateWith(&value, sizeof(value));
        }
    }

    [[nodiscard]] UInt64 size() const
    {
        if (sk_union)
            return static_cast<UInt64>(getUnionResult(type).get_estimate());
        if (sk_update)
            return static_cast<UInt64>(sk_update->get_estimate());
        return 0;
    }

    void insertSerialized(std::string_view serialized_data, bool base64_encoded = false)
    {
        if (serialized_data.empty())
            return;

        std::string decoded_storage;
        /// When merging internally-generated sketches (from serializedHLL),
        /// we know the data is raw binary, not base64. Use base64_encoded=false for performance.
        /// For external data sources that might send base64, set base64_encoded=true.
        auto [data_ptr, data_size] = decodeSketchData(serialized_data, decoded_storage, base64_encoded);

        if (data_ptr == nullptr || data_size == 0)
            return;

        /// Deserialize and merge the sketch
        auto sk = deserializeSketch<datasketches::hll_sketch>(data_ptr, data_size);
        adoptTypeFrom(sk);
        getHLLUnion()->update(sk);
    }

    String serializedData()
    {
        if (sk_union)
        {
            /// Respect the configured target HLL type for the output sketch.
            /// This matters for users who explicitly request a specific representation (HLL_4/6/8)
            /// and keeps mergeSerializedHLL output consistent with serializedHLL settings.
            auto bytes = serializeUnionResult();
            return String(bytes.begin(), bytes.end());
        }
        if (sk_update)
        {
            auto bytes = sk_update->serialize_compact();
            return String(bytes.begin(), bytes.end());
        }
        return "";
    }

    void merge(const HLLSketchData & rhs)
    {
        if (!type_explicit)
            type = std::max(type, rhs.type);
        if (rhs.has_empty_input)
            noteEmptyInput(rhs.empty_input_lg_k, rhs.empty_input_type);
        if (!lg_k_explicit)
            min_input_lg_k = std::min(min_input_lg_k, rhs.min_input_lg_k);

        /// Do not materialize a union when the other state holds no data. Otherwise a group
        /// consisting only of logically empty states would return a serialized empty sketch
        /// under partial (multi-stage) aggregation, while a single-stage aggregate returns
        /// an empty string - making the result plan-dependent.
        if (!rhs.sk_update && !rhs.sk_union)
            return;

        datasketches::hll_union * u = getHLLUnion();

        if (rhs.sk_update)
        {
            noteInputLgK(*rhs.sk_update);
            u->update(*rhs.sk_update);
        }
        else if (rhs.sk_union)
            u->update(rhs.sk_union->get_result());
    }

    void read(DB::ReadBuffer & in)
    {
        datasketches::hll_sketch::vector_bytes bytes;
        readVectorBinary(bytes, in);
        if (!bytes.empty())
        {
            auto sk = deserializeSketch<datasketches::hll_sketch>(bytes.data(), bytes.size());
            adoptTypeFrom(sk);
            getHLLUnion()->update(sk);
        }
    }

    void write(DB::WriteBuffer & out) const
    {
        if (sk_update)
        {
            auto bytes = sk_update->serialize_compact();
            writeVectorBinary(bytes, out);
        }
        else if (sk_union)
        {
            /// Serialize the partial state with the configured (possibly inferred) target type.
            /// `get_result` defaults to `HLL_4`, which would lose an inferred `HLL_6`/`HLL_8`
            /// representation across an aggregate-state round-trip (`read` re-adopts the type
            /// from the deserialized sketch), making the final sketch plan-dependent.
            auto bytes = serializeUnionResult();
            writeVectorBinary(bytes, out);
        }
        else
        {
            datasketches::hll_sketch::vector_bytes bytes;
            writeVectorBinary(bytes, out);
        }
    }
};


}

#endif
