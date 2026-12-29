#pragma once

#include <algorithm>

#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// The first K candidates form a heap with the worst at the front. Any remaining candidates
/// tie that group. For K = 2 and ranks 5, 5, 5, inserting 6 keeps all three fives. Inserting
/// 7 then discards them all, since the cutoff rises to 6.
///
/// If ties exceed the capacity, the heap still tracks the cutoff. The caller either retains
/// the original table until selection succeeds or supplies room for every group.
template <typename Candidate>
class TopKCandidates
{
public:
    TopKCandidates(size_t limit_, size_t capacity_, bool keep_ties_)
        : limit(limit_), capacity(capacity_), keep_ties(keep_ties_)
    {
        candidates.reserve(std::min(limit, capacity));
    }

    /// `better` compares only the leading rank. `discard` releases candidates that cannot win.
    template <typename Better, typename Discard>
    void offer(const Candidate & candidate, Better better, Discard discard)
    {
        auto & top = candidates;
        if (top.size() < limit)
        {
            top.push_back(candidate);
            std::push_heap(top.begin(), top.end(), better);
            return;
        }
        if (!better(candidate, top.front()))
        {
            if (keep_ties && !better(top.front(), candidate))
                keepTie(candidate);
            else
                discard(candidate);
            return;
        }

        /// The evicted group still ties if the next worst group has the same rank.
        std::pop_heap(top.begin(), top.begin() + limit, better);
        if (keep_ties && limit > 1 && !better(top.front(), top[limit - 1]))
            keepTie(top[limit - 1]);
        else
        {
            for (size_t i = limit - 1; i < top.size(); ++i)
                discard(top[i]);
            top.erase(top.begin() + limit, top.end());
            overflow = false;
        }
        top[limit - 1] = candidate;
        std::push_heap(top.begin(), top.begin() + limit, better);
    }

    /// Returns the Kth candidate, or null until the heap fills.
    [[nodiscard]] const Candidate * cutoff() const { return candidates.size() >= limit ? &candidates.front() : nullptr; }

    [[nodiscard]] bool overflowed() const { return overflow; }
    auto & groups() { return candidates; }

private:
    void keepTie(const Candidate & candidate)
    {
        if (candidates.size() < capacity)
            candidates.push_back(candidate);
        else
            overflow = true;
    }

    const size_t limit;
    const size_t capacity;
    const bool keep_ties;
    bool overflow = false;
    VectorWithMemoryTracking<Candidate> candidates;
};

}
