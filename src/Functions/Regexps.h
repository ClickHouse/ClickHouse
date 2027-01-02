#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>
#include <Columns/ColumnConst.h>
#include <Common/Exception.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/assert_cast.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/IDataType.h>
#include <Common/PODArray_fwd.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/likePatternToRegexp.h>
#include <base/defines.h>
#include <boost/container_hash/hash.hpp>

#include "config.h"

#if USE_VECTORSCAN
#    include <hs.h>
#endif

namespace ProfileEvents
{
    extern const Event RegexpWithMultipleNeedlesCreated;
    extern const Event RegexpWithMultipleNeedlesGlobalCacheHit;
    extern const Event RegexpWithMultipleNeedlesGlobalCacheMiss;
    extern const Event RegexpLocalCacheHit;
    extern const Event RegexpLocalCacheMiss;
}


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

namespace Regexps
{

using RegexpPtr = std::shared_ptr<OptimizedRegularExpression>;

/** Whether a function that matches the values of a column with the pattern does much more work on a value
  * than it takes to compare the value with another one (see `IFunctionBase::isCostlyPerValue`).
  * `pattern_argument` is the number of the argument with the pattern.
  * `searches_required_substring` tells that the function first searches the values for a substring that every
  * match contains, and runs the regular expression only on the values that have it (`OptimizedRegularExpression`):
  * that is cheap, unlike the regular expression itself.
  */
inline bool isCostlyPerValue(const ColumnsWithTypeAndName & arguments, size_t pattern_argument, bool searches_required_substring)
{
    if (pattern_argument >= arguments.size())
        return false;

    /// A pattern that is not a constant is prepared for every row.
    const auto & pattern_column = arguments[pattern_argument].column;
    if (!pattern_column || !isColumnConst(*pattern_column))
        return true;

    /// Only a plain string is looked at.
    if (!isString(arguments[pattern_argument].type))
        return false;

    const String pattern = assert_cast<const ColumnConst &>(*pattern_column).getValue<String>();
    const auto analysis = OptimizedRegularExpression::analyze(pattern);

    /// A literal is searched for or compared with, not matched.
    if (analysis.is_trivial || analysis.match_kind != RegexpMatchKind::General)
        return false;

    /// There is nothing to search the values for first, so the regular expression runs on every value.
    if (analysis.required_substring.empty())
        return true;

    /// A pattern anchored to the beginning of a value is tried on every value that begins with its literal,
    /// and the values usually do: such a pattern describes what the values of the column look like
    /// (e.g. it takes a URL apart).
    if (pattern.starts_with('^'))
        return true;

    /// Otherwise the values that do not have the literal are passed quickly: by the function itself,
    /// or by `re2`, which skips to the literal that a pattern starts with (but not to one in the middle of it).
    return !searches_required_substring && !analysis.required_substring_is_prefix;
}

template <bool like, bool similar_to, bool no_capture, bool case_insensitive>
inline OptimizedRegularExpression createRegexp(const String & pattern)
{
    int flags = OptimizedRegularExpression::RE_DOT_NL;
    if constexpr (no_capture)
        flags |= OptimizedRegularExpression::RE_NO_CAPTURE;
    if constexpr (case_insensitive)
        flags |= OptimizedRegularExpression::RE_CASELESS;

    if constexpr (like)
        return {likePatternToRegexp(pattern), flags};
    else if constexpr (similar_to)
        return {similarToPatternToRegexp(pattern), flags};
    else
        return {pattern, flags};
}

/// Upper bound on the number of capturing groups accepted by the group extracting functions. Group 0,
/// the whole match, is not counted.
constexpr size_t max_capturing_groups = 127;

/// Group 0 followed by the capturing groups of one match. The template argument is an inline byte budget
/// rather than an element count, so patterns with few groups are matched without an allocation.
using MatchedGroups = PODArrayWithStackMemory<std::string_view, 128>;

inline size_t getCapturingGroupsCount(const OptimizedRegularExpression & regexp, const String & pattern)
{
    const auto & re2 = regexp.getRE2();

    if (!re2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There are no groups in regexp: {}", pattern);

    const size_t groups_count = re2->NumberOfCapturingGroups();

    if (!groups_count)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There are no groups in regexp: {}", pattern);

    if (groups_count > max_capturing_groups)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many groups in regexp: {}, max: {}", groups_count, max_capturing_groups);

    return groups_count;
}

/// Caches compiled re2 objects for given string patterns. Intended to support the common situation of a small set of patterns which are
/// evaluated over and over within the same query. In these situations, usage of the cache will save unnecessary pattern re-compilation.
/// However, we must be careful that caching does not add too much static overhead to overall pattern evaluation. Therefore, the cache is
/// intentionally very lightweight: a) no thread-safety/mutexes, b) small & fixed capacity, c) no collision list, d) but also no open
/// addressing, instead collisions simply replace the existing element.
class LocalCacheTable
{
public:
    ~LocalCacheTable()
    {
        if (hits)
            ProfileEvents::increment(ProfileEvents::RegexpLocalCacheHit, hits);
        if (misses)
            ProfileEvents::increment(ProfileEvents::RegexpLocalCacheMiss, misses);
    }

    /// The returned reference is valid until the next call.
    template <bool like, bool similar_to, bool no_capture, bool case_insensitive>
    const OptimizedRegularExpression & getOrSet(std::string_view pattern)
    {
        Bucket & bucket = known_regexps[hasher(pattern) % CACHE_SIZE];

        if (bucket.regexp == nullptr) [[unlikely]]
        {
            /// insert new entry
            ++misses;
            String key(pattern);
            auto compiled = std::make_unique<OptimizedRegularExpression>(createRegexp<like, similar_to, no_capture, case_insensitive>(key));
            bucket = {std::move(key), std::move(compiled)};
        }
        else
        {
            if (pattern != bucket.pattern)
            {
                /// replace existing entry
                ++misses;
                String key(pattern);
                auto compiled = std::make_unique<OptimizedRegularExpression>(createRegexp<like, similar_to, no_capture, case_insensitive>(key));
                bucket = {std::move(key), std::move(compiled)};
            }
            else
                ++hits;
        }

        return *bucket.regexp;
    }

private:
    constexpr static size_t CACHE_SIZE = 1'000; /// collision probability

    std::hash<std::string_view> hasher;
    struct Bucket
    {
        String pattern;   /// key
        std::unique_ptr<OptimizedRegularExpression> regexp; /// value
    };
    using CacheTable = std::array<Bucket, CACHE_SIZE>;
    CacheTable known_regexps;

    /// Flushed once, in the destructor: per-lookup increments would contend on counters shared by all threads of the query.
    size_t hits = 0;
    size_t misses = 0;
};

}

#if USE_VECTORSCAN

namespace MultiRegexps
{
template <typename Deleter, Deleter deleter>
struct HyperscanDeleter
{
    template <typename T>
    void operator()(T * ptr) const
    {
        deleter(ptr);
    }
};

/// Helper unique pointers to correctly delete the allocated space when hyperscan cannot compile something and we throw an exception.
using CompilerErrorPtr = std::unique_ptr<hs_compile_error_t, HyperscanDeleter<decltype(&hs_free_compile_error), &hs_free_compile_error>>;
using ScratchPtr = std::unique_ptr<hs_scratch_t, HyperscanDeleter<decltype(&hs_free_scratch), &hs_free_scratch>>;
using DataBasePtr = std::unique_ptr<hs_database_t, HyperscanDeleter<decltype(&hs_free_database), &hs_free_database>>;

/// An exception must not unwind through `hs_scan`: the scratch would stay marked as in use, and `hs_free_scratch` does not free it then.
template <typename OnMatch>
hs_error_t scan(const hs_database_t * db, const char * data, unsigned int length, hs_scratch_t * scratch, OnMatch && on_match)
{
    struct Context
    {
        OnMatch & on_match;
        std::exception_ptr exception;
    };
    Context context{on_match, {}};

    auto callback = [](unsigned int id,
                       unsigned long long /* from */, // NOLINT
                       unsigned long long /* to */, // NOLINT
                       unsigned int /* flags */,
                       void * ptr) noexcept -> int
    {
        auto & ctx = *static_cast<Context *>(ptr);
        try
        {
            ctx.on_match(id);
            return 0;
        }
        catch (...)
        {
            ctx.exception = std::current_exception();
            return 1;
        }
    };

    hs_error_t err = hs_scan(db, data, length, 0, scratch, callback, &context);
    if (context.exception)
        std::rethrow_exception(context.exception);
    return err;
}

/// Database is immutable/thread-safe across multiple threads. Scratch is not but we can copy it whenever we use it in the searcher.
class Regexps
{
public:
    Regexps(hs_database_t * db_, hs_scratch_t * scratch_) : db{db_}, scratch{scratch_} { }

    [[nodiscard]] hs_database_t * getDB() const { return db.get(); }
    [[nodiscard]] hs_scratch_t * getScratch() const { return scratch.get(); }

private:
    DataBasePtr db;
    ScratchPtr scratch;
};

struct PatternRejection
{
    String pattern;
    String message;

    [[noreturn]] void throwException() const
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Pattern '{}' failed with error '{}'", pattern, message);
    }
};

using RegexpsOrRejection = std::variant<Regexps, PatternRejection>;

class DeferredConstructedRegexps
{
public:
    explicit DeferredConstructedRegexps(std::function<RegexpsOrRejection()> constructor_)
        : constructor(std::move(constructor_))
    {}

    /// Returns nullptr if Vectorscan rejects a pattern, and then fills `rejection` if given. Only a compiled set is kept.
    Regexps * tryGet(PatternRejection * rejection = nullptr)
    {
        std::lock_guard lock(mutex);
        if (regexps)
            return &*regexps;
        auto result = constructor();
        if (auto * rejected = std::get_if<PatternRejection>(&result))
        {
            if (rejection)
                *rejection = std::move(*rejected);
            return nullptr;
        }
        regexps.emplace(std::move(std::get<Regexps>(result)));
        return &*regexps;
    }

    Regexps * get()
    {
        PatternRejection rejection;
        if (Regexps * result = tryGet(&rejection))
            return result;
        rejection.throwException();
    }

private:
    std::function<RegexpsOrRejection()> constructor TSA_GUARDED_BY(mutex);
    std::optional<Regexps> regexps TSA_GUARDED_BY(mutex);
    std::mutex mutex;
};

using DeferredConstructedRegexpsPtr = std::shared_ptr<DeferredConstructedRegexps>;

template <bool save_indices, bool with_edit_distance>
inline RegexpsOrRejection constructRegexps(const VectorWithMemoryTracking<String> & str_patterns, std::optional<UInt32> edit_distance)
{
    /// Common pointers
    VectorWithMemoryTracking<const char *> patterns;
    VectorWithMemoryTracking<unsigned int> flags;

    /// Pointer for external edit distance compilation
    VectorWithMemoryTracking<hs_expr_ext> ext_exprs;
    VectorWithMemoryTracking<const hs_expr_ext *> ext_exprs_ptrs;

    patterns.reserve(str_patterns.size());
    flags.reserve(str_patterns.size());

    if constexpr (with_edit_distance)
    {
        ext_exprs.reserve(str_patterns.size());
        ext_exprs_ptrs.reserve(str_patterns.size());
    }

    for (std::string_view ref : str_patterns)
    {
        patterns.push_back(ref.data());
        /* Flags below are the pattern matching flags.
         * HS_FLAG_DOTALL is a compile flag where matching a . will not exclude newlines. This is a good
         * performance practice according to Hyperscan API. https://intel.github.io/hyperscan/dev-reference/performance.html#dot-all-mode
         * HS_FLAG_ALLOWEMPTY is a compile flag where empty strings are allowed to match.
         * HS_FLAG_UTF8 is a flag where UTF8 literals are matched.
         * HS_FLAG_SINGLEMATCH is a compile flag where each pattern match will be returned only once. it is a good performance practice
         * as it is said in the Hyperscan documentation. https://intel.github.io/hyperscan/dev-reference/performance.html#single-match-flag
         */
        flags.push_back(HS_FLAG_DOTALL | HS_FLAG_SINGLEMATCH | HS_FLAG_ALLOWEMPTY | HS_FLAG_UTF8);
        if constexpr (with_edit_distance)
        {
            /// Hyperscan currently does not support UTF8 matching with edit distance.
            flags.back() &= ~HS_FLAG_UTF8;
            ext_exprs.emplace_back();
            /// HS_EXT_FLAG_EDIT_DISTANCE is a compile flag responsible for Levenstein distance.
            ext_exprs.back().flags = HS_EXT_FLAG_EDIT_DISTANCE;
            ext_exprs.back().edit_distance = edit_distance.value();
            ext_exprs_ptrs.push_back(&ext_exprs.back());
        }
    }
    hs_database_t * db = nullptr;
    hs_compile_error_t * compile_error = nullptr;

    std::unique_ptr<unsigned int[]> ids;

    /// We mark the patterns to provide the callback results.
    if constexpr (save_indices)
    {
        ids.reset(new unsigned int[patterns.size()]);
        for (size_t i = 0; i < patterns.size(); ++i)
            ids[i] = static_cast<unsigned>(i + 1);
    }

    hs_error_t err = 0;
    if constexpr (!with_edit_distance)
        err = hs_compile_multi(
            patterns.data(),
            flags.data(),
            ids.get(),
            static_cast<unsigned>(patterns.size()),
            HS_MODE_BLOCK,
            nullptr,
            &db,
            &compile_error);
    else
        err = hs_compile_ext_multi(
            patterns.data(),
            flags.data(),
            ids.get(),
            ext_exprs_ptrs.data(),
            static_cast<unsigned>(patterns.size()),
            HS_MODE_BLOCK,
            nullptr,
            &db,
            &compile_error);

    if (err != HS_SUCCESS)
    {
        /// CompilerError is a unique_ptr, so correct memory free after the exception is thrown.
        CompilerErrorPtr error(compile_error);

        if (error->expression < 0)
            throw Exception::createRuntime(ErrorCodes::LOGICAL_ERROR, String(error->message));
        PatternRejection rejection{str_patterns[error->expression], String(error->message)};
        /// Errors that hs_compile.h documents as not about the patterns: a failed allocation or an exception inside the compile.
        if (rejection.message == "Unable to allocate memory." || rejection.message == "Allocator returned misaligned memory."
            || rejection.message == "Internal error.")
            rejection.throwException();
        return rejection;
    }

    /// Frees the database if the allocation of the scratch space fails.
    DataBasePtr database(db);

    ProfileEvents::increment(ProfileEvents::RegexpWithMultipleNeedlesCreated);

    /// We allocate the scratch space only once, then copy it across multiple threads with hs_clone_scratch
    /// function which is faster than allocating scratch space each time in each thread.
    hs_scratch_t * scratch = nullptr;
    err = hs_alloc_scratch(db, &scratch);

    /// If not HS_SUCCESS, it is guaranteed that the memory would not be allocated for scratch.
    if (err != HS_SUCCESS)
        throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Could not allocate scratch space for vectorscan");

    return Regexps(database.release(), scratch);
}

/// Maps string pattern vectors + edit distance to compiled vectorscan regexps. Uses the same eviction mechanism as the LocalCacheTable for
/// re2 patterns. Because vectorscan regexes are overall more heavy-weight (more expensive compilation, regexes can grow up to multiple
/// MBs, usage of scratch space), 1. GlobalCacheTable is a global singleton and, as a result, needs locking 2. the pattern compilation is
/// done outside GlobalCacheTable's lock, at the cost of another level of locking.
struct GlobalCacheTable
{
    constexpr static size_t CACHE_SIZE = 500; /// collision probability

    struct Bucket
    {
        VectorWithMemoryTracking<String> patterns;          /// key
        std::optional<UInt32> edit_distance;   /// key
        /// The compiled patterns and their state (vectorscan 'database' + scratch space) are wrapped in a shared_ptr. Refcounting guarantees
        /// that eviction of a pattern does not affect parallel threads still using the pattern.
        DeferredConstructedRegexpsPtr regexps; /// value
    };

    std::array<Bucket, CACHE_SIZE> known_regexps TSA_GUARDED_BY(mutex);
    std::mutex mutex;

    static size_t getBucketIndexFor(const VectorWithMemoryTracking<String> & patterns, std::optional<UInt32> edit_distance)
    {
        size_t hash = 0;
        for (const auto & pattern : patterns)
            boost::hash_combine(hash, pattern);
        boost::hash_combine(hash, edit_distance);
        return hash % CACHE_SIZE;
    }
};

/// Hits and misses of `getOrSet`, added to ProfileEvents once, in the destructor.
struct GlobalCacheCounters
{
    ~GlobalCacheCounters()
    {
        if (hits)
            ProfileEvents::increment(ProfileEvents::RegexpWithMultipleNeedlesGlobalCacheHit, hits);
        if (misses)
            ProfileEvents::increment(ProfileEvents::RegexpWithMultipleNeedlesGlobalCacheMiss, misses);
    }

    size_t hits = 0;
    size_t misses = 0;
};

/// If with_edit_distance is False, edit_distance must be nullopt. Also, we use templates here because each instantiation of function template
/// has its own copy of local static variables which must not be the same for different hyperscan compilations.
template <bool save_indices, bool with_edit_distance>
inline DeferredConstructedRegexpsPtr getOrSet(
    const VectorWithMemoryTracking<std::string_view> & patterns, std::optional<UInt32> edit_distance, GlobalCacheCounters & counters)
{
    static GlobalCacheTable pool; /// Different variables for different pattern parameters, thread-safe in C++11

    VectorWithMemoryTracking<String> str_patterns;
    str_patterns.reserve(patterns.size());
    for (const auto & pattern : patterns)
        str_patterns.emplace_back(String(pattern));

    size_t bucket_idx = GlobalCacheTable::getBucketIndexFor(str_patterns, edit_distance);

    /// Lock cache to find compiled regexp for given pattern vector + edit distance.
    std::lock_guard lock(pool.mutex);

    GlobalCacheTable::Bucket & bucket = pool.known_regexps[bucket_idx];

    /// Pattern compilation is expensive and we don't want to block other threads reading from / inserting into the cache while we hold the
    /// cache lock during pattern compilation. Therefore, when a cache entry is created or replaced, only set the regexp constructor method
    /// and compile outside the cache lock.
    /// Note that the string patterns and the edit distance is passed into the constructor lambda by value, i.e. copied - it is not an
    /// option to reference the corresponding string patterns / edit distance key in the cache table bucket because the cache entry may
    /// already be evicted at the time the compilation starts.

    if (bucket.regexps == nullptr) [[unlikely]]
    {
        /// insert new entry
        auto deferred_constructed_regexps = std::make_shared<DeferredConstructedRegexps>(
                [str_patterns, edit_distance]()
                {
                    return constructRegexps<save_indices, with_edit_distance>(str_patterns, edit_distance);
                });
        ++counters.misses;
        bucket = {std::move(str_patterns), edit_distance, deferred_constructed_regexps};
    }
    else
    {
        if (bucket.patterns != str_patterns || bucket.edit_distance != edit_distance)
        {
            /// replace existing entry
            auto deferred_constructed_regexps = std::make_shared<DeferredConstructedRegexps>(
                    [str_patterns, edit_distance]()
                    {
                        return constructRegexps<save_indices, with_edit_distance>(str_patterns, edit_distance);
                    });
            ++counters.misses;
            bucket = {std::move(str_patterns), edit_distance, deferred_constructed_regexps};
        }
        else
            ++counters.hits;
    }

    return bucket.regexps;
}

template <bool save_indices, bool with_edit_distance>
inline DeferredConstructedRegexpsPtr getOrSet(const VectorWithMemoryTracking<std::string_view> & patterns, std::optional<UInt32> edit_distance)
{
    GlobalCacheCounters counters;
    return getOrSet<save_indices, with_edit_distance>(patterns, edit_distance, counters);
}

}

#endif // USE_VECTORSCAN

}
