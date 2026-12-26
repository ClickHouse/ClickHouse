#pragma once

#include <Client/LineEditor/Unicode.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <limits>
#include <string>
#include <string_view>

namespace DB::LineEditor
{

/// The lines that were entered before, the oldest one first, without duplicates, and the position in them
/// of the line that is being recalled.
///
/// While a line is edited, the last entry is that line. A recalled entry can be edited too, and the changes
/// and the position of the cursor are kept (in its `scratch` and `cursor`) until the editing of the line is over,
/// so that going up and down does not lose them.
///
/// The format of the file is the one of `replxx`, so that the history is shared with the older versions:
///
///     ### 2026-01-31 12:34:56.789
///     SELECT 1
///
/// The first line is the time when the entry was added, the second one is the text, where the line feeds
/// of a multi-line entry are replaced with the character `ETB`. An entry without a line with the time
/// (a file of `readline`) has the time of the entry before it.
class History
{
public:
    /// The position of the cursor in an entry that was not visited yet. It is to be limited by the size of the text.
    static constexpr int END_OF_TEXT = std::numeric_limits<int>::max();

    struct Entry
    {
        std::string timestamp;
        /// What was entered.
        Text text;
        /// What is shown when the entry is recalled: the same text with the changes made after it was recalled.
        Text scratch;
        /// The position of the cursor in `scratch`.
        int cursor = END_OF_TEXT;

        Entry(std::string timestamp_, Text text_)
            : timestamp(std::move(timestamp_)), text(text_), scratch(std::move(text_))
        {
        }

        void resetScratch()
        {
            scratch = text;
            cursor = END_OF_TEXT;
        }
    };

    using Entries = ListWithMemoryTracking<Entry>;

    History() = default;
    /// A copy of the entries would be referred to by the locations and the positions of the original.
    History(const History &) = delete;
    History & operator=(const History &) = delete;

    /// The local time with milliseconds, as it is written to the file. The entries are ordered by it as by a string.
    static std::string currentTimestamp();

    void add(const Text & line);
    /// Adds the line that is edited as the last entry. It is not a line that was entered: it does not replace
    /// an entry with the same text, and an entry that is added later does not replace it either.
    void addDraft(const Text & line);

    /// Replaces the entries with the ones of a file. Throws if the file cannot be read.
    void load(const std::string & path);

    /// Writes into a file the entries of the file (other programs could have added them)
    /// together with the entries of this history, ordered by time. The history itself does not change.
    /// The caller takes care of the exclusive access to the file.
    void save(const std::string & path);

    void clear();
    void setMaxSize(size_t max_size_);

    [[nodiscard]] size_t size() const { return entries.size(); }
    [[nodiscard]] bool empty() const { return entries.empty(); }
    [[nodiscard]] const Entries & getEntries() const { return entries; }

    /// The entry that is being recalled.
    [[nodiscard]] const Text & current() const { return current_entry->scratch; }
    /// The position of the cursor in it. It can be past the end of the text (see `END_OF_TEXT`).
    [[nodiscard]] int currentCursor() const { return current_entry->cursor; }
    /// The same entry as it was entered, without the changes.
    [[nodiscard]] const Text & currentOriginal() const { return current_entry->text; }
    [[nodiscard]] bool isLast() const;
    void setCurrentScratch(const Text & line, int cursor);
    void resetCurrentScratch();
    /// Forgets the changes of all the recalled entries.
    void resetScratches();
    /// Replaces the text of the last entry: the line that is edited (see `addDraft`).
    void updateLast(const Text & line, int cursor);
    void dropLast();

    /// Moves to the previous entry (`up`) or to the next one. Returns false at the end of the history.
    bool move(bool up);
    /// Moves to the first entry or to the last one. Returns false if it is the current one already.
    bool jump(bool to_first, bool reset_recall = true);
    /// Moves to the nearest entry that begins with the first `prefix_size` characters of `line`.
    bool commonPrefixSearch(const Text & line, size_t prefix_size, bool backward, bool ignore_case);

    void savePosition();
    void restorePosition();

    /// After a recalled line is entered, the first press of the key that moves to the next entry
    /// goes to the entry after that line, and not to the end of the history.
    void commitIndex();
    void resetRecallMostRecent() { recall_most_recent = false; }

    /// The entry whose last word is inserted by the next "yank the last argument".
    void resetYankPosition();
    /// Moves it one entry back. Returns true if it is the first move.
    bool nextYankPosition();
    [[nodiscard]] const Text & yankLine() const { return yank_entry->scratch; }

private:
    using Iterator = Entries::iterator;

    Iterator last();
    bool moveIterator(Iterator & it, int by, bool wrap = false);
    void erase(Iterator it);
    void trimToMaxSize();
    void removeDuplicate(const Text & line);
    void resetPositions();

    Entries entries;
    /// Where every text is, to find a duplicate. The keys refer to the texts of the entries.
    /// The line that is edited is not here: it can have the same text as an entry that was entered.
    UnorderedMapWithMemoryTracking<TextView, Iterator, TextViewHash, TextViewEqual> locations;
    size_t max_size = 1000;

    Iterator current_entry = entries.begin();
    Iterator previous_entry = entries.begin();
    Entries::const_iterator yank_entry = entries.end();
    bool recall_most_recent = false;
    /// Whether a recalled entry can have changes or a position of the cursor to forget: most of the lines are entered
    /// without them.
    bool scratches_modified = false;
};

}
