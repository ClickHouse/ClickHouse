#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>


namespace DB
{

/// Whether the search for the substring that every match of a regular expression contains pays off (see `RegexpPrefilter`).
/// A function keeps one for all blocks it processes and shares it between the threads that execute it, so the selectivity
/// is measured on the first rows only, instead of on the first rows of every block.
class RegexpPrefilterStatistics
{
public:
    enum class Verdict : uint8_t
    {
        Unknown,
        Search,
        DoNotSearch,
    };

    /// The search pays off only if it skips rows: if more than half of the first rows checked contain the substring, the
    /// search is switched off.
    static constexpr size_t rows_to_check = 1024;

    [[nodiscard]] Verdict getVerdict() const { return verdict.load(std::memory_order_relaxed); }

    /// Only the first verdict counts: blocks that run concurrently with the one that decided do not override it.
    void setVerdict(Verdict new_verdict)
    {
        Verdict expected = Verdict::Unknown;
        verdict.compare_exchange_strong(expected, new_verdict, std::memory_order_relaxed);
    }

    /// Adds the rows checked in a block, `with_substring` of which contain the substring, and decides once there are
    /// enough of them.
    void add(size_t rows, size_t with_substring)
    {
        const size_t total_rows = rows_checked.fetch_add(rows, std::memory_order_relaxed) + rows;
        const size_t total_with_substring = rows_with_substring.fetch_add(with_substring, std::memory_order_relaxed) + with_substring;
        if (total_rows >= rows_to_check)
            setVerdict(2 * total_with_substring > total_rows ? Verdict::DoNotSearch : Verdict::Search);
    }

private:
    std::atomic<Verdict> verdict{Verdict::Unknown};
    std::atomic<size_t> rows_checked{0};
    std::atomic<size_t> rows_with_substring{0};
};

}
