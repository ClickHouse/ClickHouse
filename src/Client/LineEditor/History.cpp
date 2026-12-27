#include <Client/LineEditor/History.h>

#include <Client/LineEditor/Unicode.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <base/pathToString.h>
#include <base/time.h>

#include <fmt/format.h>

#include <algorithm>
#include <chrono>
#include <ctime>
#include <filesystem>

#include <fcntl.h>
#include <sys/stat.h>

namespace DB::LineEditor
{

namespace
{

/// The character that stands for a line feed inside an entry of the file.
constexpr UInt32 ETB = 0x17;
constexpr UInt32 LINE_FEED = '\n';

bool isTimestampLine(std::string_view line)
{
    static constexpr std::string_view pattern = "### dddd-dd-dd dd:dd:dd.ddd";
    if (line.size() != pattern.size())
        return false;
    for (size_t i = 0; i < pattern.size(); ++i)
    {
        if (pattern[i] == 'd')
        {
            if (line[i] < '0' || line[i] > '9')
                return false;
        }
        else if (line[i] != pattern[i])
        {
            return false;
        }
    }
    return true;
}

struct Record
{
    std::string timestamp;
    Text text;
};

using Records = VectorWithMemoryTracking<Record>;

/// Appends the entries of a file.
void readRecords(const std::string & path, Records & records)
{
    std::string content;
    {
        ReadBufferFromFile in(path);
        readStringUntilEOF(content, in);
    }

    std::string timestamp = "0000-00-00 00:00:00.000";
    size_t pos = 0;
    while (true)
    {
        /// A line without the end is a line that was not written to its end.
        const size_t end = content.find('\n', pos);
        if (end == std::string::npos)
            break;

        std::string_view line(content.data() + pos, end - pos);
        pos = end + 1;
        /// A file with the line ends of Windows. A carriage return inside a line is a part of the text.
        if (line.ends_with('\r'))
            line.remove_suffix(1);

        if (isTimestampLine(line))
        {
            timestamp = line.substr(4);
            continue;
        }
        if (line.empty())
            continue;

        Text text = decodeUTF8(line);
        std::replace(text.begin(), text.end(), ETB, LINE_FEED);
        records.push_back(Record{timestamp, std::move(text)});
    }
}

/// Orders by time, and from the entries with the same text leaves the latest one.
void sortAndRemoveDuplicates(Records & records)
{
    std::stable_sort(records.begin(), records.end(), [](const Record & lhs, const Record & rhs) { return lhs.timestamp < rhs.timestamp; });

    /// The records stay in place while the set refers to their texts.
    VectorWithMemoryTracking<UInt8> is_latest(records.size());
    {
        UnorderedSetWithMemoryTracking<TextView, TextViewHash, TextViewEqual> seen;
        for (size_t i = records.size(); i > 0; --i)
            is_latest[i - 1] = seen.insert(records[i - 1].text).second;
    }

    size_t size = 0;
    for (size_t i = 0; i < records.size(); ++i)
    {
        if (!is_latest[i])
            continue;
        if (size != i)
            records[size] = std::move(records[i]);
        ++size;
    }
    records.erase(records.begin() + size, records.end());
}

void trimRecords(Records & records, size_t max_size)
{
    if (records.size() > max_size)
        records.erase(records.begin(), records.begin() + (records.size() - max_size));
}

}

std::string History::currentTimestamp()
{
    const auto now = std::chrono::system_clock::now();
    const auto milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    const time_t seconds = static_cast<time_t>(milliseconds / 1000);
    struct tm parts {};
    localtime_r(&seconds, &parts);
    return fmt::format(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}",
        parts.tm_year + 1900, parts.tm_mon + 1, parts.tm_mday, parts.tm_hour, parts.tm_min, parts.tm_sec, milliseconds % 1000);
}

void History::add(const Text & line)
{
    if (max_size == 0)
        return;

    if (!entries.empty() && line == entries.back().text)
    {
        Entry & entry = entries.back();
        entry.timestamp = currentTimestamp();
        entry.resetScratch();
        return;
    }

    removeDuplicate(line);
    trimToMaxSize();
    entries.emplace_back(currentTimestamp(), line);
    locations.emplace(entries.back().text, last());
    /// Without entries there was nothing for the positions to refer to.
    if (current_entry == entries.end())
        current_entry = last();
    if (previous_entry == entries.end())
        previous_entry = last();
    yank_entry = entries.end();
}

void History::addDraft(const Text & line)
{
    if (max_size == 0)
        return;

    trimToMaxSize();
    entries.emplace_back(currentTimestamp(), line);
    if (current_entry == entries.end())
        current_entry = last();
    if (previous_entry == entries.end())
        previous_entry = last();
    yank_entry = entries.end();
}

void History::load(const std::string & path)
{
    clear();

    Records records;
    readRecords(path, records);
    sortAndRemoveDuplicates(records);
    trimRecords(records, max_size);

    for (auto & record : records)
    {
        entries.emplace_back(std::move(record.timestamp), std::move(record.text));
        locations.emplace(entries.back().text, last());
    }
    resetPositions();
}

void History::save(const std::string & path)
{
    /// The records of the file go first: of the records with the same time, the ones that are in the file already
    /// were saved before, and the sort keeps their order.
    Records records;
    /// The path is UTF-8, which on Windows is not what a path made of a narrow string is taken for.
    if (std::filesystem::exists(pathFromString(path)))
        readRecords(path, records);

    records.reserve(records.size() + entries.size());
    for (const Entry & entry : entries)
        records.push_back(Record{entry.timestamp, entry.text});
    sortAndRemoveDuplicates(records);
    trimRecords(records, max_size);

    {
        /// The history can have something that is not for the eyes of the other users.
        WriteBufferFromFile out(path, DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY | O_TRUNC | O_CREAT | O_CLOEXEC, {}, S_IRUSR | S_IWUSR);
#if !defined(OS_WINDOWS)
        /// On Windows the access to a file is not a matter of its mode: the file is in the profile of the user,
        /// which the other users cannot read.
        /// A device, such as `/dev/null`, is not ours: its mode is for the whole system.
        struct stat file_stat {};
        if (0 == ::fstat(out.getFD(), &file_stat) && S_ISREG(file_stat.st_mode))
            ::fchmod(out.getFD(), S_IRUSR | S_IWUSR);
#endif

        std::string line;
        for (Record & record : records)
        {
            if (record.text.empty())
                continue;
            std::replace(record.text.begin(), record.text.end(), LINE_FEED, ETB);
            line.clear();
            line += "### ";
            line += record.timestamp;
            line += '\n';
            appendUTF8(line, record.text);
            line += '\n';
            writeString(line, out);
        }
        out.finalize();
    }

    resetPositions();
}

void History::clear()
{
    locations.clear();
    entries.clear();
    recall_most_recent = false;
    scratches_modified = false;
    resetPositions();
}

void History::setMaxSize(size_t max_size_)
{
    max_size = max_size_;
    trimToMaxSize();
}

bool History::isLast() const
{
    return current_entry == (entries.empty() ? entries.end() : std::prev(entries.end()));
}

void History::setCurrentScratch(const Text & line, int cursor)
{
    if (current_entry == entries.end())
        return;
    current_entry->scratch = line;
    current_entry->cursor = cursor;
    scratches_modified = true;
}

void History::resetCurrentScratch()
{
    if (current_entry != entries.end())
        current_entry->resetScratch();
}

void History::resetScratches()
{
    if (!scratches_modified)
        return;
    for (Entry & entry : entries)
        entry.resetScratch();
    scratches_modified = false;
}

void History::updateLast(const Text & line, int cursor)
{
    if (entries.empty())
        return;

    /// An entry that was entered with the same text stays: the line that is edited is not entered yet,
    /// and if it is not entered at all (`Ctrl-C`), both would be lost.
    Entry & entry = entries.back();
    entry.timestamp = currentTimestamp();
    entry.text = line;
    entry.scratch = line;
    entry.cursor = cursor;
}

void History::dropLast()
{
    if (entries.empty())
        return;
    resetCurrentScratch();
    erase(last());
}

bool History::move(bool up)
{
    const bool recall = recall_most_recent && !up;
    if (recall)
        current_entry = previous_entry;
    recall_most_recent = false;
    return recall || moveIterator(current_entry, up ? -1 : 1);
}

bool History::jump(bool to_first, bool reset_recall)
{
    const Iterator target = to_first ? entries.begin() : last();
    const bool moved = target != current_entry;
    current_entry = target;
    if (reset_recall)
        recall_most_recent = false;
    return moved;
}

bool History::commonPrefixSearch(const Text & line, size_t prefix_size, bool backward, bool ignore_case)
{
    if (entries.empty())
        return false;

    const TextView prefix = subText(line, 0, prefix_size);
    /// An upper case letter anywhere in the line makes the search case sensitive.
    const bool case_insensitive = ignore_case && !hasUpperCase(line);
    const int step = backward ? -1 : 1;

    Iterator it = current_entry;
    moveIterator(it, step, true);
    while (it != current_entry)
    {
        const Text & candidate = it->scratch;
        const bool matches = candidate.size() >= prefix.size()
            && (case_insensitive
                ? std::equal(prefix.begin(), prefix.end(), candidate.begin(), equalIgnoringCase)
                : std::equal(prefix.begin(), prefix.end(), candidate.begin()));
        if (matches)
        {
            current_entry = it;
            commitIndex();
            return true;
        }
        moveIterator(it, step, true);
    }
    return false;
}

void History::savePosition()
{
    previous_entry = current_entry;
}

void History::restorePosition()
{
    current_entry = previous_entry;
}

void History::commitIndex()
{
    previous_entry = current_entry;
    recall_most_recent = true;
}

void History::resetYankPosition()
{
    yank_entry = entries.end();
}

bool History::nextYankPosition()
{
    const bool first = yank_entry == entries.end();
    if (yank_entry != entries.begin() && yank_entry != entries.end())
    {
        --yank_entry;
    }
    else
    {
        /// The last entry is the line that is edited: the one before it is the latest line of the history.
        Iterator it = entries.end();
        moveIterator(it, -2);
        yank_entry = it;
    }
    return first;
}

History::Iterator History::last()
{
    return entries.empty() ? entries.end() : std::prev(entries.end());
}

bool History::moveIterator(Iterator & it, int by, bool wrap)
{
    if (by > 0)
    {
        for (int i = 0; i < by; ++i)
        {
            ++it;
            if (it != entries.end())
                continue;
            if (!wrap)
            {
                --it;
                return false;
            }
            it = entries.begin();
        }
    }
    else
    {
        for (int i = 0; i > by; --i)
        {
            if (it != entries.begin())
                --it;
            else if (wrap)
                it = last();
            else
                return false;
        }
    }
    return true;
}

void History::erase(Iterator it)
{
    const bool is_current = it == current_entry;
    /// The text can be the one of another entry, if this is the line that is edited.
    if (const auto location = locations.find(it->text); location != locations.end() && location->second == it)
        locations.erase(location);
    it = entries.erase(it);
    if (is_current)
        current_entry = it;
    if (current_entry == entries.end() && !entries.empty())
        --current_entry;
    yank_entry = entries.end();
    previous_entry = current_entry;
}

void History::trimToMaxSize()
{
    while (entries.size() > max_size)
        erase(entries.begin());
}

void History::removeDuplicate(const Text & line)
{
    const auto it = locations.find(line);
    if (it != locations.end())
        erase(it->second);
}

void History::resetPositions()
{
    current_entry = last();
    previous_entry = current_entry;
    yank_entry = entries.end();
}

}
