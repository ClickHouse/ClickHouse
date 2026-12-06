#pragma once

#include <Common/DequeWithMemoryTracking.h>

#include <string>
#include <string_view>

namespace DB::LineEditor
{

/// The texts that were deleted ("killed") with the keys like `Ctrl-K` and `Ctrl-W`, the latest one first.
/// `Ctrl-Y` inserts ("yanks") the latest one, and `Alt-Y` after it replaces the inserted text with the ones before.
class KillRing
{
public:
    enum class Action
    {
        Other,
        Kill,
        Yank,
    };

    /// What the previous action of the editor was: kills that follow each other add up to one text.
    Action last_action = Action::Other;

    /// `forward`: the text was after the cursor, so it goes after the text of the previous kill.
    void kill(std::u32string_view text, bool forward)
    {
        if (text.empty())
            return;
        ++kill_count;

        if (last_action == Action::Kill && !ring.empty())
        {
            if (forward)
                ring.front().append(text);
            else
                ring.front().insert(0, text);
            return;
        }

        if (ring.size() == capacity)
            ring.pop_back();
        ring.emplace_front(text);
        index = 0;
    }

    [[nodiscard]] const std::u32string * yank() const
    {
        return ring.empty() ? nullptr : &ring[index];
    }

    /// How many texts were killed: tells if an action has killed anything.
    [[nodiscard]] size_t getKillCount() const { return kill_count; }

    const std::u32string * yankPop()
    {
        if (ring.empty())
            return nullptr;
        ++index;
        if (index == ring.size())
            index = 0;
        return &ring[index];
    }

private:
    static constexpr size_t capacity = 10;

    DequeWithMemoryTracking<std::u32string> ring;
    size_t index = 0;
    size_t kill_count = 0;
};

}
