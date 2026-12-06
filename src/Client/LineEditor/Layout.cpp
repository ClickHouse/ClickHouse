#include <Client/LineEditor/Layout.h>

#include <Client/LineEditor/Key.h>
#include <Client/LineEditor/Unicode.h>

namespace DB::LineEditor
{

namespace
{

constexpr int TAB_WIDTH = 4;
/// A control character is shown as two characters: `^A`.
constexpr int CONTROL_WIDTH = 2;

/// Follows the cursor of a terminal with automatic margins.
class Tracker
{
public:
    Tracker(ScreenPosition & position_, int screen_columns_)
        : position(position_), screen_columns(screen_columns_)
    {
    }

    /// Characters that take one column each.
    void advance(int count)
    {
        for (int i = 0; i < count; ++i)
            step(1);
    }

    void advanceOverCharacter(char32_t c)
    {
        const int width = characterWidth(c);
        /// A combining character joins the previous one: the cursor stays where it is.
        if (width == 0)
            return;
        /// A wide character that does not fit into the rest of the row goes to the next row as a whole.
        if (width > 1 && position.column > 0 && position.column + width > screen_columns)
        {
            position.column = 0;
            ++position.row;
        }
        step(width);
    }

    void newLine()
    {
        /// A terminal does not move the cursor to the next row right after the last column is filled,
        /// it waits for the next character: for a line feed in that state, it is the same row that
        /// the calculation has already moved to.
        if (!wrapped)
            ++position.row;
        position.column = 0;
        wrapped = false;
    }

    void carriageReturn()
    {
        position.column = 0;
    }

    void backspace()
    {
        --position.column;
        if (position.column < 0)
        {
            position.column = screen_columns - 1;
            --position.row;
        }
    }

private:
    void step(int width)
    {
        wrapped = false;
        position.column += width;
        if (position.column >= screen_columns)
        {
            position.column = 0;
            ++position.row;
            wrapped = true;
        }
    }

    ScreenPosition & position;
    const int screen_columns;
    bool wrapped = false;
};

}

void appendRendered(std::u32string & out, char32_t c)
{
    if (c == U'\t')
    {
        out.append(TAB_WIDTH, U' ');
    }
    else if (isControlCode(c) && c != U'\n')
    {
        out.push_back(U'^');
        out.push_back(controlToCaret(c));
    }
    else
    {
        out.push_back(c);
    }
}

void advanceOverEditedText(ScreenPosition & position, std::u32string_view text, int screen_columns)
{
    Tracker tracker(position, screen_columns);
    for (char32_t c : text)
    {
        if (c == U'\n')
            tracker.newLine();
        else if (c == U'\t')
            tracker.advance(TAB_WIDTH);
        else if (isControlCode(c))
            tracker.advance(CONTROL_WIDTH);
        else
            tracker.advanceOverCharacter(c);
    }
}

void advanceOverDisplayText(
    ScreenPosition & position,
    std::u32string_view text,
    int screen_columns,
    std::u32string * rendered,
    bool keep_attributes)
{
    Tracker tracker(position, screen_columns);

    auto render = [&](char32_t c)
    {
        if (rendered)
            rendered->push_back(c);
    };

    size_t pos = 0;
    while (pos < text.size())
    {
        const char32_t c = text[pos];

        if (c == U'\n' || c == U'\r')
        {
            render(c);
            if (c == U'\n')
                tracker.newLine();
            else
                tracker.carriageReturn();
            ++pos;
            continue;
        }

        if (c == U'\b')
        {
            render(c);
            tracker.backspace();
            ++pos;
            continue;
        }

        if (c == Key::ESCAPE)
        {
            /// A sequence that sets the graphic rendition (a color): `ESC [ <digits and semicolons> m`.
            size_t end = pos + 1;
            if (end < text.size() && text[end] == U'[')
            {
                ++end;
                while (end < text.size() && (text[end] == U';' || (text[end] >= U'0' && text[end] <= U'9')))
                    ++end;
                if (end < text.size() && text[end] == U'm')
                {
                    ++end;
                    if (rendered && keep_attributes)
                        rendered->append(text.substr(pos, end - pos));
                    pos = end;
                    continue;
                }
            }

            /// Any other sequence goes to the terminal as it is. What it does to the cursor is unknown;
            /// it is counted as visible characters, like a control character.
            render(c);
            tracker.advance(CONTROL_WIDTH);
            ++pos;
            continue;
        }

        if (c == U'\t')
        {
            for (int i = 0; i < TAB_WIDTH; ++i)
                render(U' ');
            tracker.advance(TAB_WIDTH);
            ++pos;
            continue;
        }

        render(c);
        if (isControlCode(c))
            tracker.advance(CONTROL_WIDTH);
        else
            tracker.advanceOverCharacter(c);
        ++pos;
    }
}

}
