#include <Core/MySQL/MySQLGTIDSet.h>

#include <algorithm>

#include <Core/MySQL/MySQLReplicationReader.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Poco/String.h>
#include <Common/Hex.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MySQLReplication
{

namespace
{

constexpr size_t max_tag_length = 32;

/// The format of the binary form of a set: the old one, and the one with tags, which a server uses only if the set has tags.
constexpr UInt8 format_untagged = 0;
constexpr UInt8 format_tagged = 1;

void writeUInt64LittleEndian(UInt64 value, WriteBuffer & out)
{
    char bytes[8];
    for (size_t i = 0; i < 8; ++i)
        bytes[i] = static_cast<char>(value >> (8 * i));
    out.write(bytes, 8);
}

/// See `PayloadReader::readSerializedUInt`.
void writeSerializedUInt(UInt64 value, WriteBuffer & out)
{
    size_t extra_bytes = 0;
    while (extra_bytes < 8 && (value >> (7 * (extra_bytes + 1))) != 0)
        ++extra_bytes;

    if (extra_bytes == 8)
    {
        out.write(static_cast<char>(0xFF));
        writeUInt64LittleEndian(value, out);
        return;
    }

    /// `extra_bytes` one bits, a zero bit, then the low bits of the value.
    const UInt8 first = static_cast<UInt8>(((1U << extra_bytes) - 1) | (value << (extra_bytes + 1)));
    out.write(static_cast<char>(first));
    value >>= 7 - extra_bytes;
    for (size_t i = 0; i < extra_bytes; ++i)
        out.write(static_cast<char>(value >> (8 * i)));
}

std::string_view trim(std::string_view text)
{
    while (!text.empty() && isWhitespaceASCII(text.front()))
        text.remove_prefix(1);
    while (!text.empty() && isWhitespaceASCII(text.back()))
        text.remove_suffix(1);
    return text;
}

bool isTag(std::string_view text)
{
    if (text.empty() || text.size() > max_tag_length)
        return false;
    if (!isAlphaASCII(text.front()) && text.front() != '_')
        return false;
    return std::ranges::all_of(text, [](char c) { return isAlphaNumericASCII(c) || c == '_'; });
}

UInt64 parseTransactionNumber(std::string_view text, std::string_view whole)
{
    text = trim(text);
    if (text.empty() || text.size() > 19 || !std::ranges::all_of(text, isNumericASCII))
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid transaction number '{}' in the GTID set '{}'", text, whole);

    UInt64 res = 0;
    for (char c : text)
        res = res * 10 + (c - '0');

    if (res == 0)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid transaction number '{}' in the GTID set '{}'", text, whole);
    return res;
}

}

std::array<UInt8, 16> parseServerUUID(std::string_view text)
{
    text = trim(text);
    std::array<UInt8, 16> res{};

    /// 8-4-4-4-12 hexadecimal digits.
    bool valid = text.size() == 36;
    size_t byte = 0;
    for (size_t i = 0; valid && i < text.size();)
    {
        if (i == 8 || i == 13 || i == 18 || i == 23)
        {
            valid = text[i] == '-';
            ++i;
            continue;
        }

        valid = isHexDigit(text[i]) && isHexDigit(text[i + 1]);
        if (valid)
        {
            res[byte] = unhex2(text.data() + i);
            ++byte;
        }
        i += 2;
    }

    if (!valid)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid UUID of a MySQL server: '{}'", text);
    return res;
}

String formatServerUUID(const std::array<UInt8, 16> & uuid)
{
    String res;
    res.reserve(36);
    for (size_t i = 0; i < uuid.size(); ++i)
    {
        if (i == 4 || i == 6 || i == 8 || i == 10)
            res += '-';
        res += hexDigitLowercase(uuid[i] >> 4);
        res += hexDigitLowercase(uuid[i] & 0xF);
    }
    return res;
}

String GTIDSource::toString() const
{
    String res = formatServerUUID(uuid);
    if (!tag.empty())
    {
        res += ':';
        res += tag;
    }
    return res;
}

String GTID::toString() const
{
    return fmt::format("{}:{}", source.toString(), number);
}

GTIDSet GTIDSet::parse(std::string_view text)
{
    GTIDSet res;

    std::string_view rest = text;
    while (true)
    {
        const size_t comma = rest.find(',');
        std::string_view item = trim(rest.substr(0, comma));

        if (!item.empty())
        {
            const size_t first_colon = item.find(':');
            GTIDSource source;
            source.uuid = parseServerUUID(item.substr(0, first_colon));

            /// What follows the UUID is a list of intervals and tags; a tag applies to the intervals after it.
            std::string_view parts = first_colon == std::string_view::npos ? std::string_view{} : item.substr(first_colon + 1);
            bool has_intervals = false;
            while (!parts.empty())
            {
                const size_t colon = parts.find(':');
                std::string_view part = trim(parts.substr(0, colon));
                parts = colon == std::string_view::npos ? std::string_view{} : parts.substr(colon + 1);

                if (isTag(part))
                {
                    source.tag = Poco::toLower(String(part));
                    continue;
                }

                const size_t dash = part.find('-');
                const UInt64 first = parseTransactionNumber(part.substr(0, dash), text);
                const UInt64 last = dash == std::string_view::npos ? first : parseTransactionNumber(part.substr(dash + 1), text);
                has_intervals = true;
                /// MySQL accepts an interval whose end is less than its start as an empty one.
                if (last >= first)
                    res.addInterval(source, first, last + 1);
            }

            if (!has_intervals)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "No transaction numbers after '{}' in the GTID set '{}'", item, text);
        }

        if (comma == std::string_view::npos)
            break;
        rest = rest.substr(comma + 1);
    }

    return res;
}

String GTIDSet::toString() const
{
    WriteBufferFromOwnString out;

    /// The sources with the same UUID are written together, as MySQL does: `uuid:1-5:tag:1-3`.
    const std::array<UInt8, 16> * previous_uuid = nullptr;
    for (const auto & [source, intervals] : intervals_by_source)
    {
        if (previous_uuid && *previous_uuid == source.uuid)
        {
            out << ':' << source.tag;
        }
        else
        {
            if (previous_uuid)
                out << ',';
            out << formatServerUUID(source.uuid);
            if (!source.tag.empty())
                out << ':' << source.tag;
        }
        previous_uuid = &source.uuid;

        for (const auto & interval : intervals)
        {
            out << ':' << interval.begin;
            if (interval.end - interval.begin > 1)
                out << '-' << (interval.end - 1);
        }
    }

    return out.str();
}

String GTIDSet::encode() const
{
    const bool tagged = std::ranges::any_of(intervals_by_source, [](const auto & elem) { return !elem.first.tag.empty(); });

    WriteBufferFromOwnString out;

    const UInt64 sources = intervals_by_source.size();
    if (tagged)
    {
        /// The format is in the lowest and in the highest byte, the number of the sources is between them.
        writeUInt64LittleEndian((static_cast<UInt64>(format_tagged) << 56) | (sources << 8) | format_tagged, out);
    }
    else
    {
        writeUInt64LittleEndian(sources, out);
    }

    for (const auto & [source, intervals] : intervals_by_source)
    {
        out.write(reinterpret_cast<const char *>(source.uuid.data()), source.uuid.size());
        if (tagged)
        {
            writeSerializedUInt(source.tag.size(), out);
            out.write(source.tag.data(), source.tag.size());
        }

        writeUInt64LittleEndian(intervals.size(), out);
        for (const auto & interval : intervals)
        {
            writeUInt64LittleEndian(interval.begin, out);
            writeUInt64LittleEndian(interval.end, out);
        }
    }

    return out.str();
}

GTIDSet GTIDSet::decode(std::string_view data)
{
    GTIDSet res;
    PayloadReader in(data);

    UInt64 header = in.readUInt64();
    const UInt8 format = static_cast<UInt8>(header >> 56);
    UInt64 sources = header;
    if (format == format_tagged)
        sources = (header >> 8) & 0xFFFFFFFFFFFFULL;
    else if (format != format_untagged)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Unknown format {} of a GTID set", static_cast<UInt32>(format));

    for (UInt64 i = 0; i < sources; ++i)
    {
        GTIDSource source;
        std::string_view uuid = in.readBytes(source.uuid.size());
        memcpy(source.uuid.data(), uuid.data(), uuid.size());

        if (format == format_tagged)
        {
            const UInt64 tag_length = in.readSerializedUInt();
            if (tag_length > max_tag_length)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Too long tag ({} bytes) in a GTID set", tag_length);
            source.tag = Poco::toLower(String(in.readBytes(tag_length)));
        }

        const UInt64 intervals = in.readUInt64();
        for (UInt64 j = 0; j < intervals; ++j)
        {
            const UInt64 begin = in.readUInt64();
            const UInt64 end = in.readUInt64();
            if (begin == 0 || end <= begin)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid interval [{}, {}) in a GTID set", begin, end);
            res.addInterval(source, begin, end);
        }
    }

    return res;
}

bool GTIDSet::contains(const GTID & gtid) const
{
    auto it = intervals_by_source.find(gtid.source);
    if (it == intervals_by_source.end())
        return false;

    const auto & intervals = it->second;
    /// The first interval which ends after the number.
    auto interval = std::ranges::upper_bound(intervals, gtid.number, {}, &Interval::end);
    return interval != intervals.end() && interval->begin <= gtid.number;
}

bool GTIDSet::contains(const GTIDSet & other) const
{
    for (const auto & [source, other_intervals] : other.intervals_by_source)
    {
        auto it = intervals_by_source.find(source);
        if (it == intervals_by_source.end())
            return false;

        const auto & intervals = it->second;
        for (const auto & other_interval : other_intervals)
        {
            /// The intervals of a set are not adjacent, so an interval of the other set has to be inside a single one.
            auto interval = std::ranges::upper_bound(intervals, other_interval.begin, {}, &Interval::end);
            if (interval == intervals.end() || interval->begin > other_interval.begin || interval->end < other_interval.end)
                return false;
        }
    }
    return true;
}

void GTIDSet::add(const GTID & gtid)
{
    if (gtid.number == 0 || gtid.number == std::numeric_limits<UInt64>::max())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid transaction number in the GTID {}", gtid.toString());
    addInterval(gtid.source, gtid.number, gtid.number + 1);
}

void GTIDSet::addInterval(const GTIDSource & source, UInt64 begin, UInt64 end)
{
    if (begin >= end)
        return;

    auto & intervals = intervals_by_source[source];

    /// The first interval which is not entirely before the new one (an adjacent one counts as intersecting).
    auto first = std::ranges::lower_bound(intervals, begin, {}, &Interval::end);
    /// The first interval which is entirely after the new one.
    auto last = first;
    while (last != intervals.end() && last->begin <= end)
    {
        begin = std::min(begin, last->begin);
        end = std::max(end, last->end);
        ++last;
    }

    if (first == last)
    {
        intervals.insert(first, Interval{begin, end});
    }
    else
    {
        *first = Interval{begin, end};
        intervals.erase(first + 1, last);
    }
}

void GTIDSet::add(const GTIDSet & other)
{
    for (const auto & [source, other_intervals] : other.intervals_by_source)
        for (const auto & interval : other_intervals)
            addInterval(source, interval.begin, interval.end);
}

void GTIDSet::removeInterval(Intervals & intervals, UInt64 begin, UInt64 end)
{
    Intervals res;
    res.reserve(intervals.size() + 1);
    for (const auto & interval : intervals)
    {
        if (interval.end <= begin || interval.begin >= end)
        {
            res.push_back(interval);
            continue;
        }

        if (interval.begin < begin)
            res.push_back(Interval{interval.begin, begin});
        if (interval.end > end)
            res.push_back(Interval{end, interval.end});
    }
    intervals = std::move(res);
}

void GTIDSet::remove(const GTID & gtid)
{
    auto it = intervals_by_source.find(gtid.source);
    if (it == intervals_by_source.end())
        return;

    removeInterval(it->second, gtid.number, gtid.number + 1);
    if (it->second.empty())
        intervals_by_source.erase(it);
}

void GTIDSet::subtract(const GTIDSet & other)
{
    for (const auto & [source, other_intervals] : other.intervals_by_source)
    {
        auto it = intervals_by_source.find(source);
        if (it == intervals_by_source.end())
            continue;

        for (const auto & interval : other_intervals)
            removeInterval(it->second, interval.begin, interval.end);

        if (it->second.empty())
            intervals_by_source.erase(it);
    }
}

UInt64 GTIDSet::size() const
{
    UInt64 res = 0;
    for (const auto & [_, intervals] : intervals_by_source)
        for (const auto & interval : intervals)
            res += interval.end - interval.begin;
    return res;
}

}

}
