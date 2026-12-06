#pragma once

#if defined(__clang__)
#    pragma clang diagnostic push
#    pragma clang diagnostic ignored "-Wunused-macros"
#endif

#include <base/defines.h>
#include <base/types.h>

/* This file contains macros and helpers for writing platform-dependent code.
 *
 * Macros DECLARE_<Arch>_SPECIFIC_CODE will wrap code inside it into the
 * namespace TargetSpecific::<Arch> and enable Arch-specific compile options.
 * Thus, it's allowed to call functions inside these namespaces only after
 * checking platform in runtime (see isArchSupported() below).
 *
 * If target isn't x86_64/AArch64 or ENABLE_MULTITARGET_CODE
 * was set to OFF in cmake, all code inside these macros will be removed and both
 * USE_X86_64_MULTITARGET_CODE and USE_ARM_MULTITARGET_CODE will be set to 0.
 *
 * There are two independent multitarget guards:
 *   - USE_X86_64_MULTITARGET_CODE: set to 1 only on x86_64. Use #if USE_X86_64_MULTITARGET_CODE
 *     whenever you use anything from the x86_64-specific namespaces (x86_64_v2, x86_64_v3,
 *     x86_64_v4, etc.)
 *   - USE_ARM_MULTITARGET_CODE: set to 1 only on AArch64. Use #if USE_ARM_MULTITARGET_CODE
 *     whenever you use anything from the ARM-specific namespaces (ARM_SVE).
 *
 * For similarities there is a macros DECLARE_DEFAULT_CODE, which wraps code
 * into the namespace TargetSpecific::Default but doesn't specify any additional
 * compile options. Functions and classes inside this macros are available regardless
 * of USE_X86_64_MULTITARGET_CODE or USE_ARM_MULTITARGET_CODE.
 *
 * Example of usage:
 *
 * DECLARE_DEFAULT_CODE (
 * int funcImpl() {
 *     return 1;
 * }
 * ) // DECLARE_DEFAULT_CODE
 *
 * DECLARE_X86_64_V3_SPECIFIC_CODE (
 * int funcImpl() {
 *     return 2;
 * }
 * ) // DECLARE_X86_64_V3_SPECIFIC_CODE
 *
 * DECLARE_ARM_SVE_SPECIFIC_CODE (
 * int funcImpl() {
 *     return 2;
 * }
 * ) // DECLARE_ARM_SVE_SPECIFIC_CODE
 *
 * int func() {
 * #if USE_X86_64_MULTITARGET_CODE
 *     if (isArchSupported(TargetArch::x86_64_v3))
 *         return TargetSpecific::x86_64_v3::funcImpl();
 * #elif USE_ARM_MULTITARGET_CODE
 *     if (isArchSupported(TargetArch::ARM_SVE))
 *         return TargetSpecific::ARM_SVE::funcImpl();
 * #endif
 *     return TargetSpecific::Default::funcImpl();
 * }
 *
 * Sometimes code may benefit from compiling with different options.
 * For these purposes use DECLARE_X86_64_MULTITARGET_CODE macro. It will create copies
 * of the code for x86_64_v3 and x86_64_v4 and compile them with different options.
 * These copies are available via TargetSpecific namespaces described above.
 * On other architectures, including AArch64, it creates only the Default copy.
 *
 * Inside every TargetSpecific namespace there is a constexpr variable BuildArch,
 * which indicates the target platform for current code.
 *
 * Example:
 *
 * DECLARE_X86_64_MULTITARGET_CODE(
 * int funcImpl(int size, ...) {
 *     int iteration_size = 1;
 *     if constexpr (BuildArch == TargetArch::x86_64_v4)
 *         iteration_size = 16;
 *     else if constexpr (BuildArch == TargetArch::x86_64_v3)
 *         iteration_size = 8;
 *     for (int i = 0; i < size; i += iteration_size)
 *     ...
 * }
 * ) // DECLARE_X86_64_MULTITARGET_CODE
 *
 * // All target-specific and default implementations are available here via
 * TargetSpecific::<Arch>::funcImpl. Use runtime detection to choose one.
 *
 * An IFunction with several implementations picks one in its constructor, based on
 * isArchSupported, and forwards executeImpl to it. See FunctionSHA1.cpp for an example.
 */

namespace DB
{

/// See https://en.wikipedia.org/wiki/X86-64#Microarchitecture_levels for more details on the instruction sets supported by each level.
/// We use these levels as a convenient way to group related instruction sets and avoid long lists of features and many different instruction
/// sets with small differences.
/// See https://en.wikipedia.org/wiki/AArch64#ARMv8.1-A for AArch64 instruction sets.
enum class TargetArch : UInt32
{
    Default = 0,

    /// x86-64 instruction set levels
    x86_64_v2 = (1 << 0),
    x86_64_v3 = (1 << 1),
    x86_64_v4 = (1 << 2),
    /// Not a psABI level: `arch=icelake-server` feature set, v4 + VBMI, VBMI2 (`vpexpandb`, `vpcompressb`), IFMA, VNNI,
    /// VPOPCNTDQ, BITALG, GFNI, VAES, VPCLMULQDQ. Despite the name, also set on AMD Zen 4 and Zen 5.
    x86_64_icelake = (1 << 3),
    /// `arch=sapphirerapids` feature set: icelake + AVX512FP16, AVX512BF16, AVX-VNNI, AMX. Intel only (Zen 4/5 lack FP16 and AMX).
    x86_64_sapphirerapids = (1 << 4),
    GenuineIntel = (1 << 5),          /// Not an instruction set, but a CPU vendor. Used for optimizations that are only applicable for Intel CPUs, like prefetching
    x86_64_vaes = (1 << 6),           /// v3 + VAES. Not a microarchitecture level: VAES appears on Zen 3, which has no AVX-512 at all, and on Intel only from Ice Lake, so neither v4 nor icelake describes the set of CPUs that have it.

    /// ARM instruction set extensions
    ARM_SVE = (1 << 7),

    /// v3 + SHA-NI. Not a microarchitecture level: SHA-NI appears on AMD Zen 1-5 and Intel 10th-15th gen /
    /// Arrow Lake (including hybrid client CPUs without AVX-512), while Skylake-X / Cascade Lake have AVX-512 without SHA-NI.
    x86_64_sha = (1 << 8),
};

/// Runtime detection.
UInt32 getSupportedArchs();

/// Constant-initialized, so a read is a plain load of a global: no guard variable on every call, and
/// no dependency on the initialization order of other translation units. Filled in before any other
/// static constructor runs, see `TargetSpecific.cpp`.
extern constinit UInt32 supported_archs;

inline ALWAYS_INLINE bool isArchSupported(TargetArch arch)
{
    return arch == TargetArch::Default || (supported_archs & static_cast<UInt32>(arch));
}

String toString(TargetArch arch);

#ifndef ENABLE_MULTITARGET_CODE
#   define ENABLE_MULTITARGET_CODE 0
#endif

#if ENABLE_MULTITARGET_CODE && defined(__x86_64__)


#define USE_X86_64_MULTITARGET_CODE 1
#define USE_ARM_MULTITARGET_CODE 0

/// Function-specific attributes using arch= for cleaner specification
/// This matches -march= compiler flags and avoids long feature lists
///
/// IMPORTANT: Clang's default tuning for `x86-64-v4` includes `TuningPrefer256Bit` (see X86_64V4Tuning
/// in contrib/llvm-project/llvm/lib/Target/X86/X86.td). This was added conservatively to avoid AVX-512
/// frequency throttling on early implementations like Skylake-X. However, for ClickHouse's data-intensive
/// workloads, 512-bit operations often provide better performance despite potential frequency drops because:
/// - Memory-bound operations are less sensitive to frequency reduction
/// - Processing 64 bytes vs 32 bytes per instruction overcomes the penalty for large datasets
/// - Newer CPUs (Ice Lake, Sapphire Rapids, AMD Zen 4/5) have minimal throttling
///
/// We explicitly override with `no-prefer-256-bit` to enable 512-bit vectorization for AVX-512 targets.
///
/// `X86_64_V3_FUNCTION_SPECIFIC_ATTRIBUTE` is needed for TUs explicitly pinned to `-march=x86-64-v2`
/// (e.g. `FunctionsHashingMisc.cpp`, `arrayDistance.cpp`, `arrayNorm.cpp`, see their CMakeLists.txt
/// overrides). At v2 the `Default` namespace inherits v2 codegen (SSE2/XMM), so without a per-function
/// v3 specialization there is no AVX2/YMM body to call at all. Selecting it needs no runtime check:
/// multi-target code is only built when the whole binary targets x86-64-v3 (see `src/CMakeLists.txt`).
/// Same rationale applies to `MULTITARGET_FUNCTION_X86_V4_V3` below.
#define X86_64_V3_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("arch=x86-64-v3")))
#define X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("arch=x86-64-v4,no-prefer-256-bit")))
#define X86_64_ICELAKE_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("arch=icelake-server,no-prefer-256-bit")))
#define X86_64_SAPPHIRE_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("arch=sapphirerapids,no-prefer-256-bit")))
/// A single feature on top of the baseline rather than a level, for the reason given on TargetArch::x86_64_vaes.
#define X86_64_VAES_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("arch=x86-64-v3,vaes")))
/// VAES on 512-bit registers. arch=x86-64-v4 supplies the avx512f that the _mm512_aes* intrinsics require.
#define X86_64_VAES512_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("arch=x86-64-v4,vaes")))
/// SHA-NI on top of the v3 baseline, for the reason given on TargetArch::x86_64_sha.
#define X86_64_SHA_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("arch=x86-64-v3,sha")))

#define DEFAULT_FUNCTION_SPECIFIC_ATTRIBUTE

/// Begin target-specific code blocks using arch= for cleaner specification
#define BEGIN_X86_64_V3_SPECIFIC_CODE \
    _Pragma("clang attribute push(__attribute__((target(\"arch=x86-64-v3\"))),apply_to=function)")
#define BEGIN_X86_64_V4_SPECIFIC_CODE \
    _Pragma("clang attribute push(__attribute__((target(\"arch=x86-64-v4,no-prefer-256-bit\"))),apply_to=function)")
#define BEGIN_X86_64_ICELAKE_SPECIFIC_CODE \
    _Pragma("clang attribute push(__attribute__((target(\"arch=icelake-server,no-prefer-256-bit\"))),apply_to=function)")
#define BEGIN_X86_64_SAPPHIRE_SPECIFIC_CODE \
    _Pragma("clang attribute push(__attribute__((target(\"arch=sapphirerapids,no-prefer-256-bit\"))),apply_to=function)")
#define BEGIN_X86_64_SHA_SPECIFIC_CODE \
    _Pragma("clang attribute push(__attribute__((target(\"arch=x86-64-v3,sha\"))),apply_to=function)")

#define END_TARGET_SPECIFIC_CODE \
    _Pragma("clang attribute pop")

/* Clang shows warning when there aren't any objects to apply pragma.
 * To prevent this warning we define this function inside every macros with pragmas.
 */
#   define DUMMY_FUNCTION_DEFINITION [[maybe_unused]] void _dummy_function_definition();

/// Goes hand in hand with the `-march=x86-64-v2` override on `FunctionsHashingMisc.cpp` (and other v2-overridden TUs):
/// when the file is compiled at v2, the `Default` namespace inherits v2 codegen. The `x86_64_v3` per-function attribute
/// here is what gives those template instantiations an AVX2/YMM specialization callers can use. Removing it caused
/// +12-18% regressions on `general_purpose_hashes_on_UUID #30/#32` (hiveHash/javaHash on UUID columns).
#define DECLARE_X86_64_V3_SPECIFIC_CODE(...) \
BEGIN_X86_64_V3_SPECIFIC_CODE \
namespace TargetSpecific::x86_64_v3 { \
    DUMMY_FUNCTION_DEFINITION \
    using namespace DB::TargetSpecific::x86_64_v3; \
    __VA_ARGS__ \
} \
END_TARGET_SPECIFIC_CODE

#define DECLARE_X86_64_V4_SPECIFIC_CODE(...) \
BEGIN_X86_64_V4_SPECIFIC_CODE \
namespace TargetSpecific::x86_64_v4 { \
    DUMMY_FUNCTION_DEFINITION \
    using namespace DB::TargetSpecific::x86_64_v4; \
    __VA_ARGS__ \
} \
END_TARGET_SPECIFIC_CODE

#define DECLARE_X86_ICELAKE_SPECIFIC_CODE(...) \
BEGIN_X86_64_ICELAKE_SPECIFIC_CODE \
namespace TargetSpecific::x86_64_icelake { \
    DUMMY_FUNCTION_DEFINITION \
    using namespace DB::TargetSpecific::x86_64_icelake; \
    __VA_ARGS__ \
} \
END_TARGET_SPECIFIC_CODE

#define DECLARE_X86_SAPPHIRE_SPECIFIC_CODE(...) \
BEGIN_X86_64_SAPPHIRE_SPECIFIC_CODE \
namespace TargetSpecific::x86_64_sapphirerapids { \
    DUMMY_FUNCTION_DEFINITION \
    using namespace DB::TargetSpecific::x86_64_sapphirerapids; \
    __VA_ARGS__ \
} \
END_TARGET_SPECIFIC_CODE

#define DECLARE_X86_64_SHA_SPECIFIC_CODE(...) \
BEGIN_X86_64_SHA_SPECIFIC_CODE \
namespace TargetSpecific::x86_64_sha { \
    DUMMY_FUNCTION_DEFINITION \
    using namespace DB::TargetSpecific::x86_64_sha; \
    __VA_ARGS__ \
} \
END_TARGET_SPECIFIC_CODE

/* Delete AArch64-specific code.
 */
#define DECLARE_ARM_SVE_SPECIFIC_CODE(...)

#elif ENABLE_MULTITARGET_CODE && defined(__aarch64__) && (defined(__linux__) || defined(__FreeBSD__))

#define USE_X86_64_MULTITARGET_CODE 0
#define USE_ARM_MULTITARGET_CODE 1

#define SVE_FUNCTION_SPECIFIC_ATTRIBUTE __attribute__((target("+sve")))

#define BEGIN_SVE_SPECIFIC_CODE \
    _Pragma("clang attribute push(__attribute__((target(\"+sve\"))),apply_to=function)")
#define END_TARGET_SPECIFIC_CODE \
    _Pragma("clang attribute pop")

/* Clang shows warning when there aren't any objects to apply pragma.
 * To prevent this warning we define this function inside every macros with pragmas.
 */
#define DUMMY_FUNCTION_DEFINITION [[maybe_unused]] void _dummy_function_definition();

#define DECLARE_ARM_SVE_SPECIFIC_CODE(...) \
BEGIN_SVE_SPECIFIC_CODE \
namespace TargetSpecific::ARM_SVE { \
    DUMMY_FUNCTION_DEFINITION \
    using namespace DB::TargetSpecific::ARM_SVE; \
    __VA_ARGS__ \
} \
END_TARGET_SPECIFIC_CODE

/* Delete x86_64-specific code.
 */
#define DECLARE_X86_64_V3_SPECIFIC_CODE(...)
#define DECLARE_X86_64_V4_SPECIFIC_CODE(...)
#define DECLARE_X86_ICELAKE_SPECIFIC_CODE(...)
#define DECLARE_X86_SAPPHIRE_SPECIFIC_CODE(...)
#define DECLARE_X86_64_SHA_SPECIFIC_CODE(...)

#else

#define USE_X86_64_MULTITARGET_CODE 0
#define USE_ARM_MULTITARGET_CODE 0

/* Multitarget code is disabled, just delete target-specific code.
 */
#define DECLARE_X86_64_V3_SPECIFIC_CODE(...)
#define DECLARE_X86_64_V4_SPECIFIC_CODE(...)
#define DECLARE_X86_ICELAKE_SPECIFIC_CODE(...)
#define DECLARE_X86_SAPPHIRE_SPECIFIC_CODE(...)
#define DECLARE_X86_64_SHA_SPECIFIC_CODE(...)
#define DECLARE_ARM_SVE_SPECIFIC_CODE(...)

#endif

#define DECLARE_DEFAULT_CODE(...) \
namespace TargetSpecific::Default { \
    using namespace DB::TargetSpecific::Default; \
    __VA_ARGS__ \
}


/* x86_64 multi-target code, generating Default, x86_64_v3 and x86_64_v4 copies.
 * On AArch64 and other platforms only the Default copy is generated.
 */
#define DECLARE_X86_64_MULTITARGET_CODE(...) \
DECLARE_DEFAULT_CODE              (__VA_ARGS__) \
DECLARE_X86_64_V3_SPECIFIC_CODE   (__VA_ARGS__) \
DECLARE_X86_64_V4_SPECIFIC_CODE   (__VA_ARGS__)

DECLARE_DEFAULT_CODE(
    constexpr auto BuildArch = TargetArch::Default;
)

DECLARE_X86_64_V3_SPECIFIC_CODE(
    constexpr auto BuildArch = TargetArch::x86_64_v3;
)

DECLARE_X86_64_V4_SPECIFIC_CODE(
    constexpr auto BuildArch = TargetArch::x86_64_v4;
)

DECLARE_X86_ICELAKE_SPECIFIC_CODE(
    constexpr auto BuildArch = TargetArch::x86_64_icelake;
)

DECLARE_X86_SAPPHIRE_SPECIFIC_CODE(
    constexpr auto BuildArch = TargetArch::x86_64_sapphirerapids;
)

DECLARE_X86_64_SHA_SPECIFIC_CODE(
    constexpr auto BuildArch = TargetArch::x86_64_sha;
)

DECLARE_ARM_SVE_SPECIFIC_CODE(
    constexpr auto BuildArch = TargetArch::ARM_SVE;
)

/** Runtime Dispatch helpers for class members.
  *
  * Example of usage:
  *
  * class TestClass
  * {
  * public:
  *     MULTITARGET_FUNCTION_X86_V4_ARM_SVE(
  *     MULTITARGET_FUNCTION_HEADER(int), testFunctionImpl, MULTITARGET_FUNCTION_BODY((int value) /// NOLINT
  *     {
  *          return value;
  *     })
  *     )
  *
  *     void testFunction(int value) {
  * #if USE_X86_64_MULTITARGET_CODE
  *         if (isArchSupported(TargetArch::x86_64_v4))
  *         {
  *             testFunctionImpl_x86_64_v4(value);
  *         }
  *         else
  * #elif USE_ARM_MULTITARGET_CODE
  *         if (isArchSupported(TargetArch::ARM_SVE))
  *         {
  *             testFunctionImpl_ARM_SVE(value);
  *         }
  *         else
  * #endif
  *         {
  *             testFunctionImpl(value);
  *         }
  *     }
  *};
  *
  */

/// Function header
#define MULTITARGET_FUNCTION_HEADER(...) __VA_ARGS__

/// Function body
#define MULTITARGET_FUNCTION_BODY(...) __VA_ARGS__

#if ENABLE_MULTITARGET_CODE && defined(__x86_64__)

#define MULTITARGET_FUNCTION_X86_V4(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE \
    name##_x86_64_v4 \
    FUNCTION_BODY \
    \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

/// Generates `_x86_64_v4`, `_x86_64_v3`, and `Default` versions of `name`. Used by callers that need a
/// per-function v3 specialization in addition to v4 — required for TUs explicitly pinned to
/// `-march=x86-64-v2` via `set_source_files_properties` (see `arrayDistance.cpp`, `arrayNorm.cpp`),
/// where the `Default` namespace inherits v2 codegen and the runtime dispatcher would otherwise have
/// no AVX2/YMM body to pick. Callers must call `name##_x86_64_v4` / `name##_x86_64_v3` from a
/// dispatcher guarded by `isArchSupported(TargetArch::x86_64_v4)` / `isArchSupported(TargetArch::x86_64_v3)`.
#define MULTITARGET_FUNCTION_X86_V4_V3(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE \
    name##_x86_64_v4 \
    FUNCTION_BODY \
    \
    FUNCTION_HEADER \
    \
    X86_64_V3_FUNCTION_SPECIFIC_ATTRIBUTE \
    name##_x86_64_v3 \
    FUNCTION_BODY \
    \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_ARM_SVE(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_X86_V4_ARM_SVE MULTITARGET_FUNCTION_X86_V4

#define MULTITARGET_FUNCTION_X86_V4_V3_ARM_SVE MULTITARGET_FUNCTION_X86_V4_V3

#elif ENABLE_MULTITARGET_CODE && defined(__aarch64__) && (defined(__linux__) || defined(__FreeBSD__))

#define MULTITARGET_FUNCTION_X86_V4(FUNCTION_HEADER, name, FUNCTION_BODY) \
FUNCTION_HEADER \
\
name \
FUNCTION_BODY \

#define MULTITARGET_FUNCTION_X86_V4_V3(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_ARM_SVE(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    SVE_FUNCTION_SPECIFIC_ATTRIBUTE \
    name##_ARM_SVE \
    FUNCTION_BODY \
    \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_X86_V4_ARM_SVE(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    SVE_FUNCTION_SPECIFIC_ATTRIBUTE \
    name##_ARM_SVE \
    FUNCTION_BODY \
    \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_X86_V4_V3_ARM_SVE(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    SVE_FUNCTION_SPECIFIC_ATTRIBUTE \
    name##_ARM_SVE \
    FUNCTION_BODY \
    \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#else

#define MULTITARGET_FUNCTION_X86_V4(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_X86_V4_V3(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_ARM_SVE(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_X86_V4_ARM_SVE(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#define MULTITARGET_FUNCTION_X86_V4_V3_ARM_SVE(FUNCTION_HEADER, name, FUNCTION_BODY) \
    FUNCTION_HEADER \
    \
    name \
    FUNCTION_BODY \

#endif

}

#if defined(__clang__)
#    pragma clang diagnostic pop
#endif
