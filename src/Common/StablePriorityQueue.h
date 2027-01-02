#pragma once

#include <algorithm>
#include <cstdint>
#include <utility>
#include <vector>


/// A priority queue that returns the greatest element by `operator<` first,
/// and elements that compare equal in the order of insertion.
/// The same as `boost::heap::priority_queue<T, boost::heap::stable<true>>`.
/// `T` may be incomplete where the queue is declared and needs only to be movable.
template <typename T>
class StablePriorityQueue
{
public:
    [[nodiscard]] bool empty() const { return heap.empty(); }
    [[nodiscard]] size_t size() const { return heap.size(); }
    void reserve(size_t n) { heap.reserve(n); }

    template <typename... Args>
    void emplace(Args &&... args)
    {
        heap.push_back(Entry{T(std::forward<Args>(args)...), next_sequence_number});
        ++next_sequence_number;
        std::push_heap(heap.begin(), heap.end(), less);
    }

    [[nodiscard]] const T & top() const { return heap.front().value; }

    void pop()
    {
        std::pop_heap(heap.begin(), heap.end(), less);
        heap.pop_back();
    }

    /// Remove the top element and return it.
    [[nodiscard]] T extractTop()
    {
        std::pop_heap(heap.begin(), heap.end(), less);
        T res = std::move(heap.back().value);
        heap.pop_back();
        return res;
    }

private:
    struct Entry
    {
        T value;
        uint64_t sequence_number;
    };

    /// The heap keeps the greatest entry on top: the greatest value, then the earliest inserted.
    static bool less(const Entry & lhs, const Entry & rhs)
    {
        if (lhs.value < rhs.value)
            return true;
        if (rhs.value < lhs.value)
            return false;
        return lhs.sequence_number > rhs.sequence_number;
    }

    std::vector<Entry> heap;
    uint64_t next_sequence_number = 0;
};
