#include <Storages/MergeTree/MarkRange.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <base/defines.h>
#include <fmt/ranges.h>
#include <Common/SipHash.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

MarkRange::MarkRange(size_t begin_, size_t end_) : begin(begin_), end(end_)
{
    chassert(begin <= end);
}

size_t MarkRange::getNumberOfMarks() const
{
    return end - begin;
}

bool MarkRange::operator==(const MarkRange & rhs) const
{
    return begin == rhs.begin && end == rhs.end;
}

bool MarkRange::operator<(const MarkRange & rhs) const
{
    /// We allow only consecutive non-intersecting ranges
    /// Here we check whether a beginning of one range lies inside another range
    /// (ranges are intersect)
    if (*this != rhs)
    {
        const bool is_intersection = (begin <= rhs.begin && rhs.begin < end)
            || (rhs.begin <= begin && begin < rhs.end);

        if (is_intersection)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Intersecting mark ranges are not allowed, it is a bug! "
                "First range ({}, {}), second range ({}, {})",
                begin, end, rhs.begin, rhs.end);
    }

    return begin < rhs.begin && end <= rhs.begin;
}

size_t getLastMark(const MarkRanges & ranges)
{
    size_t last_mark = 0;
    for (const auto & mark_range : ranges)
        last_mark = std::max(last_mark, mark_range.end);
    return last_mark;
}

std::string toString(const MarkRanges & ranges)
{
    std::string result;
    for (const auto & mark_range : ranges)
    {
        if (!result.empty())
            result += ", ";
        result += "(" + std::to_string(mark_range.begin) + ", " + std::to_string(mark_range.end) + ")";
    }
    return result;
}

void assertSortedAndNonIntersecting(const MarkRanges & ranges)
{
    MarkRanges ranges_copy(ranges.begin(), ranges.end());
    /// Should also throw an exception if interseting range is found during comparison.
    std::sort(ranges_copy.begin(), ranges_copy.end());
    if (ranges_copy != ranges)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Expected sorted and non intersecting ranges. Ranges: {}",
            toString(ranges));
}

MarkRanges intersectMarkRanges(const MarkRanges & lhs, const MarkRanges & rhs)
{
    MarkRanges res;
    const auto * rhs_it = rhs.begin();
    for (const auto & range : lhs)
    {
        while (rhs_it != rhs.end() && rhs_it->end <= range.begin)
            ++rhs_it;

        for (const auto * it = rhs_it; it != rhs.end() && it->begin < range.end; ++it)
        {
            MarkRange intersection(std::max(range.begin, it->begin), std::min(range.end, it->end));
            if (!res.empty() && res.back().end == intersection.begin)
                res.back().end = intersection.end;
            else
                res.push_back(intersection);
        }
    }
    return res;
}

size_t MarkRanges::getNumberOfMarks() const
{
    size_t result = 0;
    for (const auto & mark : *this)
        result += mark.getNumberOfMarks();
    return result;
}

bool MarkRanges::isOneRangeForWholePart(size_t num_marks_in_part) const
{
    return size() == 1 && front().begin == 0 && front().end == num_marks_in_part;
}

void MarkRanges::serialize(WriteBuffer & out) const
{
    writeBinaryLittleEndian(this->size(), out);

    for (const auto & [begin, end] : *this)
    {
        writeBinaryLittleEndian(begin, out);
        writeBinaryLittleEndian(end, out);
    }
}

String MarkRanges::describe() const
{
    return fmt::format("Size: {}, Data: {}", this->size(), fmt::join(*this, ","));
}

void MarkRanges::deserialize(ReadBuffer & in)
{
    size_t size = 0;
    readBinaryLittleEndian(size, in);

    /// The count comes from the peer: allocate only for the complete ranges already in the buffer, one buffer at a time.
    this->clear();
    for (size_t i = 0; i < size;)
    {
        const size_t buffered_count = std::min(size - i, in.available() / (2 * sizeof(size_t)));
        if (buffered_count == 0)
        {
            MarkRange range{};
            readBinaryLittleEndian(range.begin, in);
            readBinaryLittleEndian(range.end, in);
            this->push_back(range);
            ++i;
            continue;
        }

        this->resize(i + buffered_count);
        for (const size_t batch_end = i + buffered_count; i < batch_end; ++i)
        {
            readBinaryLittleEndian((*this)[i].begin, in);
            readBinaryLittleEndian((*this)[i].end, in);
        }
    }
}

MarkRangesInfo::MarkRangesInfo(UUID table_uuid_, const String & part_name_, size_t marks_count_, bool has_final_mark_, MarkRanges mark_ranges_)
    : table_uuid(table_uuid_)
    , part_name(part_name_)
    , marks_count(marks_count_)
    , has_final_mark(has_final_mark_)
    , mark_ranges(std::move(mark_ranges_))
{}
void MarkRangesInfo::appendMarkRanges(const MarkRanges & mark_ranges_)
{
    mark_ranges.insert(mark_ranges.end(), mark_ranges_.begin(), mark_ranges_.end());
}

size_t MarkRangeHash::operator()(const MarkRange & range) const
{
    SipHash hash;
    hash.update(range.begin);
    hash.update(range.end);
    return hash.get64();
}

}
