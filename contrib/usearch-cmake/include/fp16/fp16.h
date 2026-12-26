#pragma once

/// The two conversions between IEEE half and single precision that `usearch` uses with `USEARCH_USE_FP16LIB`,
/// taken from the FP16 library (https://github.com/Maratyszcza/FP16) instead of the whole library.
/// They are exact, including subnormals, infinities and NaNs, and round to nearest even.
///
/// Copyright (c) 2017 Facebook Inc.
/// Copyright (c) 2017 Georgia Institute of Technology
/// Copyright 2019 Google LLC
/// Distributed under the terms of the MIT license, see `LICENSE.FP16.md` in this directory.

#include <bit>
#include <cmath>
#include <cstdint>

inline float fp16_ieee_to_fp32_value(uint16_t h)
{
    /// The sign, exponent and mantissa, shifted to the top of a 32-bit word.
    const uint32_t w = static_cast<uint32_t>(h) << 16;
    const uint32_t sign = w & UINT32_C(0x80000000);
    const uint32_t two_w = w + w;

    /// Normalized values: rebias the exponent by 0xE0 rather than 0x70, so that infinities and NaNs get
    /// the maximum exponent, then scale by 2^-112 to undo the excess.
    const uint32_t exp_offset = UINT32_C(0xE0) << 23;
    const float exp_scale = 0x1.0p-112f;
    const float normalized_value = std::bit_cast<float>((two_w >> 4) + exp_offset) * exp_scale;

    /// Subnormal values and zero: build 0.5 + mantissa * 2^-24 and subtract 0.5.
    const uint32_t magic_mask = UINT32_C(126) << 23;
    const float magic_bias = 0.5f;
    const float denormalized_value = std::bit_cast<float>((two_w >> 17) | magic_mask) - magic_bias;

    const uint32_t denormalized_cutoff = UINT32_C(1) << 27;
    const uint32_t result = sign
        | (two_w < denormalized_cutoff ? std::bit_cast<uint32_t>(denormalized_value) : std::bit_cast<uint32_t>(normalized_value));
    return std::bit_cast<float>(result);
}

inline uint16_t fp16_ieee_from_fp32_value(float f)
{
    /// Overflow to infinity and round the mantissa with floating-point arithmetic.
    const float scale_to_inf = 0x1.0p+112f;
    const float scale_to_zero = 0x1.0p-110f;
    float base = (std::fabs(f) * scale_to_inf) * scale_to_zero;

    const uint32_t w = std::bit_cast<uint32_t>(f);
    const uint32_t shl1_w = w + w;
    const uint32_t sign = w & UINT32_C(0x80000000);
    uint32_t bias = shl1_w & UINT32_C(0xFF000000);
    if (bias < UINT32_C(0x71000000))
        bias = UINT32_C(0x71000000);

    base = std::bit_cast<float>((bias >> 1) + UINT32_C(0x07800000)) + base;
    const uint32_t bits = std::bit_cast<uint32_t>(base);
    const uint32_t exp_bits = (bits >> 13) & UINT32_C(0x00007C00);
    const uint32_t mantissa_bits = bits & UINT32_C(0x00000FFF);
    const uint32_t nonsign = exp_bits + mantissa_bits;
    /// NaN inputs become the canonical half-precision NaN.
    return static_cast<uint16_t>((sign >> 16) | (shl1_w > UINT32_C(0xFF000000) ? UINT16_C(0x7E00) : nonsign));
}
