/// Parts of this file (the incremental history search, the dispatch of the actions bound to the keys)
/// are adapted from the `replxx` library:
///     Copyright (c) 2017-2018, Marcin Konarski (amok at codestation.org)
///     Copyright (c) 2010, Salvatore Sanfilippo (antirez at gmail dot com)
///     Copyright (c) 2010, Pieter Noordhuis (pcnoordhuis at gmail dot com)
/// and are distributed under the terms of its BSD 3-clause license, see `LICENSE.replxx.md` in this directory.

#include <Client/LineEditor/Editor.h>

#include <Client/LineEditor/Layout.h>
#include <Client/LineEditor/Unicode.h>
#include <Common/MapWithMemoryTracking.h>

#include <base/scope_guard.h>
#include <fmt/format.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>

namespace DB::LineEditor
{

namespace
{

/// What `Editor::action` does after the function of an action.
enum ActionTrait : UInt64
{
    NOOP = 0,
    WANT_REFRESH = 1,
    MOVE_CURSOR = 2,
    RESET_KILL_ACTION = 4,
    SET_KILL_ACTION = 8,
    DONT_RESET_PREFIX = 16,
    DONT_RESET_COMPLETIONS = 32,
    HISTORY_RECALL_MOST_RECENT = 64,
    DONT_RESET_HIST_YANK_INDEX = 128,
};

/// All whitespaces and all non-alphanumeric characters of ASCII, except the underscore.
constexpr std::string_view default_word_break_characters = " \t\v\f\a\b\r\n`~!@#$%^&*()-=+[{]}\\|;:'\",<.>/?";
/// The same with the underscore: a subword is a part of an identifier.
constexpr std::string_view default_subword_break_characters = " \t\v\f\a\b\r\n`~!@#$%^&*()-=+[{]}\\|;:'\",<.>/?_";

/// A redraw is skipped if the previous one was less than this time ago.
constexpr Int64 RAPID_REFRESH_MS = 1;
constexpr Int64 RAPID_REFRESH_US = RAPID_REFRESH_MS * 1000;

/// With more completions than this, the user is asked whether to show them.
constexpr size_t COMPLETION_COUNT_CUTOFF = 100;

constexpr std::string_view forward_search_prompt = "(i-search)`";
constexpr std::string_view reverse_search_prompt = "(reverse-i-search)`";
constexpr std::string_view end_of_search_prompt = "': ";

Int64 nowMicroseconds()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

/// A text of a hint or of a completion comes from the outside, and goes to the terminal:
/// a control character must not get there as it is.
void appendPrintable(Text & out, TextView text)
{
    for (UInt32 c : text)
    {
        if (isControlCode(c))
        {
            out.push_back('^');
            out.push_back(controlToCaret(c));
        }
        else
            out.push_back(c);
    }
}

}

void Editor::Prompt::setText(Text text_, const Terminal & terminal_)
{
    cursor_row_offset -= extra_lines;
    screen_columns = terminal_.getScreenColumns();

    ScreenPosition end;
    text.clear();
    const bool interactive = terminal_.isOutputInteractive();
    advanceOverDisplayText(end, text_, screen_columns, &text, interactive, &wrap_pending);
    /// Where the cursor is matters only to a terminal.
    wrap_pending = wrap_pending && interactive;
    extra_lines = end.row;
    indentation = end.column;
    source = std::move(text_);

    cursor_row_offset += extra_lines;
}

bool Editor::Prompt::updateScreenColumns(const Terminal & terminal_)
{
    if (terminal_.getScreenColumns() == screen_columns)
        return false;
    const int drawn_cursor_row_offset = cursor_row_offset;
    setText(Text(source), terminal_);
    cursor_row_offset = drawn_cursor_row_offset;
    return true;
}

void Editor::Prompt::write(Terminal & terminal_) const
{
    terminal_.write(TextView(text));
    /// Otherwise the next move of the cursor starts from the row where the prompt ends, and not from the next one,
    /// where the edited text begins: a move of the cursor does not complete the wrap, only a character does.
    if (wrap_pending)
        terminal_.write(std::string_view("\n"));
}

void Editor::SearchPrompt::update(const Terminal & terminal_)
{
    Text new_text = decodeUTF8(direction > 0 ? forward_search_prompt : reverse_search_prompt);
    /// The text to search for is not only what was typed here: a seeded search begins with the edited text,
    /// which can have anything in it, such as a pasted control sequence. A prompt is written to the terminal
    /// as it is, so this part of it is shown the way the edited text is: with nothing for the terminal to act on.
    for (UInt32 c : search_text)
        appendRendered(new_text, c);
    appendText(new_text, decodeUTF8(end_of_search_prompt));
    /// The prompt on the screen is still the previous one, and the row of the cursor tells where it begins:
    /// it is needed to erase that prompt before this one is drawn.
    const int row_on_screen = cursor_row_offset;
    setText(std::move(new_text), terminal_);
    cursor_row_offset = row_on_screen;
}

Editor::Editor(int in_fd, int out_fd, int err_fd)
    : terminal(in_fd, out_fd, err_fd)
    , input_fd(in_fd)
    , last_refresh_time_us(nowMicroseconds())
    , word_break_characters(default_word_break_characters)
    , subword_break_characters(default_subword_break_characters)
{
    auto bind = [this](UInt32 key, Action action_)
    {
        bindKey(key, [this, action_](UInt32 code) { return invoke(action_, code); });
    };

    bind(Key::control('A'), Action::MoveCursorToBeginningOfLine);
    bind(Key::HOME, Action::MoveCursorToBeginningOfLine);
    bind(Key::control('E'), Action::MoveCursorToEndOfLine);
    bind(Key::END, Action::MoveCursorToEndOfLine);
    bind(Key::control('B'), Action::MoveCursorLeft);
    bind(Key::LEFT, Action::MoveCursorLeft);
    bind(Key::control('F'), Action::MoveCursorRight);
    bind(Key::RIGHT, Action::MoveCursorRight);
    bind(Key::meta('b'), Action::MoveCursorOneWordLeft);
    bind(Key::meta('B'), Action::MoveCursorOneSubwordLeft);
    bind(Key::control(Key::LEFT), Action::MoveCursorOneWordLeft);
    bind(Key::meta(Key::LEFT), Action::MoveCursorOneWordLeft);
    bind(Key::meta('f'), Action::MoveCursorOneWordRight);
    bind(Key::meta('F'), Action::MoveCursorOneSubwordRight);
    bind(Key::control(Key::RIGHT), Action::MoveCursorOneWordRight);
    bind(Key::meta(Key::RIGHT), Action::MoveCursorOneWordRight);
    bind(Key::meta(Key::BACKSPACE), Action::KillToWhitespaceOnLeft);
    bind(Key::meta('d'), Action::KillToEndOfWord);
    bind(Key::meta('D'), Action::KillToEndOfSubword);
    bind(Key::control('W'), Action::KillToBeginningOfWord);
    bind(Key::meta('W'), Action::KillToBeginningOfSubword);
    bind(Key::control('U'), Action::KillToBeginningOfLine);
    bind(Key::control('K'), Action::KillToEndOfLine);
    bind(Key::control('Y'), Action::Yank);
    bind(Key::meta('y'), Action::YankCycle);
    bind(Key::meta('Y'), Action::YankCycle);
    bind(Key::meta('.'), Action::YankLastArgument);
    bind(Key::meta('c'), Action::CapitalizeWord);
    bind(Key::meta('C'), Action::CapitalizeSubword);
    bind(Key::meta('l'), Action::LowercaseWord);
    bind(Key::meta('L'), Action::LowercaseSubword);
    bind(Key::meta('u'), Action::UppercaseWord);
    bind(Key::meta('U'), Action::UppercaseSubword);
    bind(Key::control('T'), Action::TransposeCharacters);
    bind(Key::control('C'), Action::AbortLine);
    bind(Key::control('D'), Action::SendEOF);
    bind(Key::INSERT, Action::ToggleOverwriteMode);
    bind(Key::DELETE, Action::DeleteCharacterUnderCursor);
    bind(Key::BACKSPACE, Action::DeleteCharacterLeftOfCursor);
    bind(Key::control('J'), Action::NewLine);
    bind(Key::meta(Key::ENTER), Action::NewLine);
    bind(Key::ENTER, Action::CommitLine);
    bind(Key::control('L'), Action::ClearScreen);
    bind(Key::control('N'), Action::CompleteNext);
    bind(Key::control('P'), Action::CompletePrevious);
    bind(Key::DOWN, Action::LineNext);
    bind(Key::UP, Action::LinePrevious);
    bind(Key::meta(Key::DOWN), Action::HistoryNext);
    bind(Key::meta(Key::UP), Action::HistoryPrevious);
    bind(Key::meta('<'), Action::HistoryFirst);
    bind(Key::PAGE_UP, Action::HistoryFirst);
    bind(Key::meta('>'), Action::HistoryLast);
    bind(Key::PAGE_DOWN, Action::HistoryLast);
    bind(Key::control('G'), Action::HistoryRestoreCurrent);
    bind(Key::meta('g'), Action::HistoryRestore);
    bind(Key::control(Key::UP), Action::HintPrevious);
    bind(Key::control(Key::DOWN), Action::HintNext);
    bind(Key::control('V'), Action::VerbatimInsert);
    bind(Key::control('Z'), Action::Suspend);
    bind(Key::TAB, Action::CompleteLine);
    bind(Key::control('R'), Action::HistoryIncrementalSearch);
    bind(Key::control('S'), Action::HistoryIncrementalSearch);
    bind(Key::meta('r'), Action::HistorySeededIncrementalSearch);
    bind(Key::meta('p'), Action::HistoryCommonPrefixSearch);
    bind(Key::meta('P'), Action::HistoryCommonPrefixSearch);
    bind(Key::meta('n'), Action::HistoryCommonPrefixSearch);
    bind(Key::meta('N'), Action::HistoryCommonPrefixSearch);
    bind(Key::PASTE_START, Action::BracketedPaste);
}

Editor::~Editor()
{
    disableBracketedPaste();
}

void Editor::enableBracketedPaste()
{
    /// A redirected output is not a terminal: the control sequence would be a part of the data written to it.
    if (!terminal.isOutputInteractive() || !terminal.supportsEditing())
        return;

    /// It is told to the terminal again even if it is enabled already: a program that has used the terminal
    /// in the meantime, such as an editor of the text, could have turned it off.
    terminal.enableBracketedPaste();
    bracketed_paste = true;
}

void Editor::disableBracketedPaste()
{
    if (!bracketed_paste)
        return;
    terminal.disableBracketedPaste();
    bracketed_paste = false;
}

void Editor::bindKey(UInt32 key, KeyHandler handler, int mode)
{
    key_handlers[mode][key] = std::move(handler);
}

void Editor::bindDefaultKey(KeyHandler handler, int mode)
{
    default_key_handlers[mode] = std::move(handler);
}

ActionResult Editor::invoke(Action action_, UInt32 key)
{
    switch (action_)
    {
        case Action::LineNext:
        case Action::LinePrevious:
        case Action::HistoryNext:
        case Action::HistoryPrevious:
        case Action::HistoryFirst:
        case Action::HistoryLast:
        case Action::HistoryRestoreCurrent:
        case Action::HistoryRestore:
        case Action::HistoryIncrementalSearch:
        case Action::HistorySeededIncrementalSearch:
        case Action::HistoryCommonPrefixSearch:
            history_recalled = false;
            break;
        default:
            break;
    }

    switch (action_)
    {
        case Action::InsertCharacter:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::insertCharacter, key);
        case Action::NewLine:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::newLine, key);
        case Action::DeleteCharacterUnderCursor:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::deleteCharacter, key);
        case Action::DeleteCharacterLeftOfCursor:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::backspaceCharacter, key);
        case Action::KillToEndOfLine:
            return action(WANT_REFRESH | SET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::killToEndOfLine, key);
        case Action::KillToBeginningOfLine:
            return action(SET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::killToBeginningOfLine, key);
        case Action::KillToEndOfWord:
            return action(SET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::killWordToRight<false>, key);
        case Action::KillToBeginningOfWord:
            return action(SET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::killWordToLeft<false>, key);
        case Action::KillToEndOfSubword:
            return action(SET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::killWordToRight<true>, key);
        case Action::KillToBeginningOfSubword:
            return action(SET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::killWordToLeft<true>, key);
        case Action::KillToWhitespaceOnLeft:
            return action(SET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::killToWhitespaceToLeft, key);
        case Action::Yank:
            return action(HISTORY_RECALL_MOST_RECENT, &Editor::yank, key);
        case Action::YankCycle:
            return action(HISTORY_RECALL_MOST_RECENT, &Editor::yankCycle, key);
        case Action::YankLastArgument:
            return action(HISTORY_RECALL_MOST_RECENT | DONT_RESET_HIST_YANK_INDEX, &Editor::yankLastArgument, key);
        case Action::MoveCursorToBeginningOfLine:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::goToBeginningOfLine, key);
        case Action::MoveCursorToEndOfLine:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::goToEndOfLine, key);
        case Action::MoveCursorOneWordLeft:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::moveOneWordLeft<false>, key);
        case Action::MoveCursorOneWordRight:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::moveOneWordRight<false>, key);
        case Action::MoveCursorOneSubwordLeft:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::moveOneWordLeft<true>, key);
        case Action::MoveCursorOneSubwordRight:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::moveOneWordRight<true>, key);
        case Action::MoveCursorLeft:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::moveOneCharLeft, key);
        case Action::MoveCursorRight:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::moveOneCharRight, key);
        case Action::LineNext:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::lineNext, key);
        case Action::LinePrevious:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::linePrevious, key);
        case Action::HistoryNext:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::historyNext, key);
        case Action::HistoryPrevious:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::historyPrevious, key);
        case Action::HistoryFirst:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::historyFirst, key);
        case Action::HistoryLast:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::historyLast, key);
        case Action::HistoryRestoreCurrent:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::historyRestoreCurrent, key);
        case Action::HistoryRestore:
            return action(MOVE_CURSOR | RESET_KILL_ACTION, &Editor::historyRestore, key);
        case Action::HistoryIncrementalSearch:
        case Action::HistorySeededIncrementalSearch:
            return action(NOOP, &Editor::incrementalHistorySearch, key);
        case Action::HistoryCommonPrefixSearch:
            return action(RESET_KILL_ACTION | DONT_RESET_PREFIX, &Editor::commonPrefixSearch, key);
        case Action::HintNext:
            return action(NOOP, &Editor::hintNext, key);
        case Action::HintPrevious:
            return action(NOOP, &Editor::hintPrevious, key);
        case Action::CapitalizeWord:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::capitalizeWord<false>, key);
        case Action::LowercaseWord:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::lowercaseWord<false>, key);
        case Action::UppercaseWord:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::uppercaseWord<false>, key);
        case Action::CapitalizeSubword:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::capitalizeWord<true>, key);
        case Action::LowercaseSubword:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::lowercaseWord<true>, key);
        case Action::UppercaseSubword:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::uppercaseWord<true>, key);
        case Action::TransposeCharacters:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::transposeCharacters, key);
        case Action::ToggleOverwriteMode:
            return action(NOOP, &Editor::toggleOverwriteMode, key);
        case Action::VerbatimInsert:
            return action(WANT_REFRESH | RESET_KILL_ACTION, &Editor::verbatimInsert, key);
        case Action::Suspend:
            return action(WANT_REFRESH, &Editor::suspend, key);
        case Action::BracketedPaste:
            return action(WANT_REFRESH | RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::bracketedPaste, key);
        case Action::ClearScreen:
            return action(NOOP, &Editor::clearScreen, key);
        case Action::ClearSelf:
            clearSelfToEndOfScreen(prompt);
            return ActionResult::Continue;
        case Action::Repaint:
            repaint();
            return ActionResult::Continue;
        case Action::CompleteLine:
            return action(HISTORY_RECALL_MOST_RECENT, &Editor::completeLine, key);
        case Action::CompleteNext:
            return action(RESET_KILL_ACTION | DONT_RESET_COMPLETIONS | HISTORY_RECALL_MOST_RECENT, &Editor::completeNext, key);
        case Action::CompletePrevious:
            return action(RESET_KILL_ACTION | DONT_RESET_COMPLETIONS | HISTORY_RECALL_MOST_RECENT, &Editor::completePrevious, key);
        case Action::CommitLine:
            return action(RESET_KILL_ACTION, &Editor::commitLine, key);
        case Action::AbortLine:
            return action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::abortLine, key);
        case Action::SendEOF:
            return action(HISTORY_RECALL_MOST_RECENT, &Editor::sendEOF, key);
    }
    return ActionResult::Bail;
}

std::string Editor::getText() const
{
    return encodeUTF8(data);
}

void Editor::setText(std::string_view text, int cursor_position)
{
    setCodePoints(decodeUTF8(text), cursor_position);
}

void Editor::setCodePoints(Text text, int cursor_position)
{
    data = std::move(text);
    if (cursor_position >= 0)
        pos = cursor_position;
    pos = std::min(pos, length());
    invalidateHints();
}

void Editor::invalidateHints()
{
    modified_state = true;
    hint_context_length = -1;
}

void Editor::historyAdd(const std::string & line)
{
    history.add(decodeUTF8(line));
}

std::vector<std::string> Editor::getHistoryLines() const
{
    std::vector<std::string> res;
    res.reserve(history.size());
    for (const auto & entry : history.getEntries())
        res.push_back(encodeUTF8(entry.scratch));
    return res;
}

void Editor::print(std::string_view text)
{
    terminal.write(text);
}

void Editor::setPrompt(const std::string & prompt_text)
{
    if (!reading)
        return;
    /// The old prompt tells where the drawing begins, the new one can take another number of rows.
    clearSelfToEndOfScreen(prompt);
    prompt.setText(decodeUTF8(prompt_text), terminal);
    repaint();
}

InputResult Editor::readFromStream(std::string & line)
{
#if defined(OS_WINDOWS)
    /// The input that is a console is not read as bytes: see `readLineFromConsole`.
    if (terminal.isInputInteractive())
    {
        if (!terminal.readLineFromConsole(line))
            return InputResult::EndOfInput;
        while (!line.empty() && (line.back() == '\r' || line.back() == '\n'))
            line.pop_back();
        return InputResult::Line;
    }
#endif

    if (!input_lines)
        input_lines.emplace(input_fd);
    /// The last line of the input may have no line feed.
    if (!input_lines->readLine(line))
        return InputResult::EndOfInput;
    while (!line.empty() && (line.back() == '\r' || line.back() == '\n'))
        line.pop_back();
    return InputResult::Line;
}

InputResult Editor::readLine(const std::string & prompt_text, std::string & line)
{
    line.clear();

    if (!terminal.isInputInteractive())
    {
        /// It was a terminal before, so it is not a redirected input that has ended.
        if (input_was_interactive)
            return InputResult::TerminalLost;
        /// The input is redirected: there is nothing to edit.
        return readFromStream(line);
    }
    input_was_interactive = true;

    if (!terminal.supportsEditing())
    {
        terminal.write(std::string_view(prompt_text));
        const InputResult result = readFromStream(line);
        /// The end of the input of a terminal that is still there is `Ctrl-D`.
        if (result == InputResult::EndOfInput && !terminal.isInputInteractive())
            return InputResult::TerminalLost;
        return result;
    }

    if (!terminal.enableRawMode())
        return InputResult::TerminalLost;

    reading = true;
    SCOPE_EXIT({
        reading = false;
        terminal.disableRawMode();
    });

    terminal.resetWriteFailure();
    /// Always draw from the beginning of the row, whatever was printed into it before.
    terminal.jumpCursor(0, 0);
    prompt.setText(decodeUTF8(prompt_text), terminal);
    clear();

    InputResult result = editLine();
    if (result == InputResult::Line)
    {
        terminal.write(std::string_view("\n"));
        line = encodeUTF8(data);
    }
    /// The terminal is gone: nobody has seen what was typed.
    if (terminal.hasWriteFailed())
        return InputResult::TerminalLost;
    return result;
}

InputResult Editor::editLine()
{
    /// The last entry of the history is the line that is edited.
    history.addDraft(data);
    history.jump(false, false);
    temporary_history_entry = !history.empty();
    /// Whatever ends the editing, also an exception of a callback, the line is not a part of the history by itself.
    SCOPE_EXIT({ dropTemporaryHistoryEntry(); });

    prompt.write(terminal);
    /// The cursor is at the end of the prompt.
    prompt.cursor_row_offset = prompt.extra_lines;

    kill_ring.last_action = KillRing::Action::Other;
    bail_result = InputResult::EndOfInput;
    pending_key.reset();

    ActionResult next = ActionResult::Continue;
    while (next == ActionResult::Continue)
    {
        if (terminal.hasWriteFailed())
            return InputResult::TerminalLost;

        /// The input can end before the line is entered only if the terminal is gone.
        const auto key = readKey();
        if (!key)
            return InputResult::TerminalLost;

        /// A sequence of a key that the editor does not know.
        if (*key == Key::UNKNOWN)
            continue;

        /// A copy: the function may bind the keys anew.
        KeyHandler handler;
        auto & handlers = key_handlers[editing_mode];
        auto it = handlers.find(*key);
        /// `Esc` and a key read together, as `Alt` with that key: where `Esc` is bound and the combination is not,
        /// these are the two keys, as in vim. Otherwise, what the key after `Esc` does depends on the timing.
        if (it == handlers.end() && (*key & Key::BASE_META))
        {
            it = handlers.find(Key::ESCAPE);
            if (it != handlers.end())
                pending_key = *key & ~Key::BASE_META;
        }
        if (it != handlers.end())
            handler = it->second;
        else if (auto default_it = default_key_handlers.find(editing_mode); default_it != default_key_handlers.end())
            handler = default_it->second;

        if (handler)
        {
            next = handler(*key);
            /// An action that ends the editing draws the line for the last time by itself (see `commitLine`
            /// and `abortLine`), and the cursor can be below the line after that. What a handler does to the text
            /// after such an action, as the one of `Ctrl-C` of the vim mode does, is not drawn.
            if (modified_state && next == ActionResult::Continue)
                refreshLine();
        }
        else if (editing_mode == 0)
        {
            next = action(RESET_KILL_ACTION | HISTORY_RECALL_MOST_RECENT, &Editor::insertCharacter, *key);
        }
    }

    return next == ActionResult::Return ? InputResult::Line : bail_result;
}

void Editor::dropTemporaryHistoryEntry()
{
    if (!temporary_history_entry)
        return;
    temporary_history_entry = false;
    history.dropLast();
    /// The changes of the recalled lines live as long as the line is edited: after that, an entry of the history
    /// is again what was entered, and not what it was changed to and never entered.
    history.resetScratches();
}

std::optional<UInt32> Editor::readKey(bool line_on_screen)
{
    /// A failed write is the end of the session, as the end of the input is: whatever waits for a key here
    /// (the incremental search, the question and the pager of the completions) stops instead of waiting
    /// for a key that may never come.
    if (terminal.hasWriteFailed())
        return std::nullopt;

    if (pending_key)
    {
        const UInt32 key = *pending_key;
        pending_key.reset();
        return key;
    }

    while (true)
    {
        /// A redraw in the previous iteration could not be written.
        if (terminal.hasWriteFailed())
            return std::nullopt;

        /// A redraw that was skipped is done as soon as the keys stop coming. It can be skipped here as well.
        const int timeout_ms = (line_on_screen && refresh_skipped) ? static_cast<int>(RAPID_REFRESH_MS * 2) : 0;
        const Terminal::Event event = terminal.waitForInput(timeout_ms);
        if (event == Terminal::Event::Input)
            break;

        /// Something else is on the screen. The line is drawn when that is over.
        if (!line_on_screen)
            continue;

        if (event == Terminal::Event::Timeout)
        {
            refreshLine(HintAction::Regenerate);
            continue;
        }

        /// The size of the window has changed: `refreshLine` notices it and draws the prompt anew.
        refreshLine(HintAction::Repaint);
    }
    return terminal.readKey();
}

void Editor::clear()
{
    pos = 0;
    prefix = 0;
    completions.clear();
    completion_context_length = 0;
    completion_selection = -1;
    data.clear();
    hint_selection = -1;
    /// The hints of a new line are asked for again, also if its text is the one that was drawn the last time:
    /// what the hints are made of can be different by now (the words for them are loaded in the background).
    hint_context_length = -1;
    display.clear();
    display_input_size = 0;
    display_has_newlines = false;
}

void Editor::callModifyCallback()
{
    if (!modify_callback)
        return;

    const std::string original = encodeUTF8(data);
    std::string line = original;
    int position = pos;
    modify_callback(line, position);

    if (position != pos || line != original)
    {
        data = decodeUTF8(line);
        pos = std::clamp(position, 0, length());
        modified_state = true;
    }
}

void Editor::appendColor(Color color)
{
    std::string sequence;
    appendColorSequence(sequence, color);
    display.insert(display.end(), sequence.begin(), sequence.end());
}

void Editor::render(HintAction hint_action)
{
    if (hint_action == HintAction::Skip)
        return;
    /// What was drawn is taken without the hints, if it is the text as it is now.
    if (hint_action == HintAction::Trim && !modified_state)
    {
        display.resize(display_input_size);
        return;
    }

    display_has_newlines = false;
    display.clear();

    Colors colors(data.size(), Color::Default);
    if (highlighter_callback)
    {
        highlighter_callback(encodeUTF8(data), colors, pos);
        if (colors.size() < data.size())
            colors.resize(data.size(), Color::Default);
    }
    else if (const auto bracket = findMatchingBracket())
    {
        colors[bracket->first] = bracket->second ? (Color::Red | bg(Color::BrightRed)) : Color::BrightRed;
    }

    Color current_color = Color::Default;
    for (size_t i = 0; i < data.size(); ++i)
    {
        if (colors[i] != current_color)
        {
            current_color = colors[i];
            appendColor(current_color);
        }
        appendRendered(display, data[i]);
        if (data[i] == '\n')
            display_has_newlines = true;
    }
    appendColor(Color::Default);

    display_input_size = display.size();
    modified_state = false;
}

void Editor::handleHints(HintAction hint_action)
{
    if (hint_action == HintAction::Skip || hint_action == HintAction::Trim)
        return;
    /// The hints continue the text: they are shown only when the cursor is at its end.
    if (!hint_callback || pos != length())
    {
        /// Nothing is selected in a list that is not shown.
        hint_selection = -1;
        return;
    }

    if (hint_action == HintAction::Regenerate)
        hint_selection = -1;

    std::string seed = encodeUTF8(data);
    if (seed != hint_seed || hint_context_length < 0)
    {
        /// The state changes only after the callback has returned: it can throw.
        int context_length = contextLength();
        Color color = Color::Gray;
        const Hints hints = hint_callback(seed, context_length, color);

        decltype(hints_cache) new_hints;
        new_hints.reserve(hints.size());
        for (const auto & hint : hints)
        {
            Text printable;
            appendPrintable(printable, decodeUTF8(hint));
            new_hints.push_back(std::move(printable));
        }

        hints_cache = std::move(new_hints);
        hint_seed = std::move(seed);
        hint_context_length = std::clamp(context_length, 0, pos);
        hint_color = color;
    }

    const int hint_count = static_cast<int>(hints_cache.size());
    if (hint_count == 1)
    {
        /// A single hint is shown in the line, after the cursor.
        const Text & hint = hints_cache.front();
        if (static_cast<int>(hint.size()) > hint_context_length)
        {
            appendColor(hint_color);
            appendText(display, subText(hint, hint_context_length));
            appendColor(Color::Default);
        }
    }
    else if (max_hint_rows > 0 && hint_count > 0)
    {
        /// Several hints are shown as a list below the line, under the word that they continue.
        const int position_in_line = positionInLine();
        int start_column = (position_in_line == pos ? prompt.indentation : 0) + position_in_line;
        const int max_column = prompt.screen_columns;
        start_column -= hint_context_length;
        if (start_column >= max_column)
            start_column %= max_column;

        if (hint_selection < -1)
            hint_selection = hint_count - 1;
        else if (hint_selection >= hint_count)
            hint_selection = -1;

        if (hint_selection != -1)
        {
            /// The selected hint is shown in the line as well.
            const Text & hint = hints_cache[hint_selection];
            const int size = std::min(static_cast<int>(hint.size()), max_column - (start_column - hint_context_length));
            if (hint_context_length < size)
            {
                appendColor(hint_color);
                appendText(display, subText(hint, hint_context_length, size - hint_context_length));
                appendColor(Color::Default);
            }
        }

        for (int hint_row = 0; hint_row < std::min(hint_count, max_hint_rows); ++hint_row)
        {
            display.push_back('\n');
            int column = 0;
            for (int i = 0; i < start_column && column < max_column; ++i, ++column)
                display.push_back(' ');
            appendColor(hint_color);

            /// The list goes around: after the last hint there is what is typed, and then the first hint.
            int hint_number = hint_row + hint_selection + 1;
            if (hint_number == hint_count)
            {
                Text typed;
                appendPrintable(typed, subText(data, pos - hint_context_length, hint_context_length));
                for (size_t i = 0; i < typed.size() && column < max_column; ++i, ++column)
                    display.push_back(typed[i]);
                continue;
            }
            if (hint_number > hint_count)
                --hint_number;

            const Text & hint = hints_cache[hint_number % hint_count];
            for (size_t i = 0; i < hint.size() && column < max_column; ++i, ++column)
                display.push_back(hint[i]);
            appendColor(Color::Default);
        }
    }
    appendColor(Color::Default);
}

std::optional<std::pair<int, bool>> Editor::findMatchingBracket() const
{
    if (pos >= length())
        return std::nullopt;

    const UInt32 under_cursor = data[pos];
    int direction = 0;
    UInt32 closing = 0;
    UInt32 opening = 0;
    if (under_cursor == '}' || under_cursor == ']' || under_cursor == ')')
        direction = -1;
    else if (under_cursor == '{' || under_cursor == '[' || under_cursor == '(')
        direction = 1;
    else
        return std::nullopt;

    if (under_cursor == '}' || under_cursor == '{')
    {
        closing = '}';
        opening = '{';
    }
    else if (under_cursor == ']' || under_cursor == '[')
    {
        closing = ']';
        opening = '[';
    }
    else
    {
        closing = ')';
        opening = '(';
    }

    int unmatched = direction;
    int unmatched_other = 0;
    for (int i = pos + direction; i >= 0 && i < length(); i += direction)
    {
        const UInt32 c = data[i];
        if (c == '}' || c == ']' || c == ')')
        {
            if (c == closing)
                --unmatched;
            else
                --unmatched_other;
        }
        else if (c == '{' || c == '[' || c == '(')
        {
            if (c == opening)
                ++unmatched;
            else
                ++unmatched_other;
        }

        if (unmatched == 0)
            return std::pair(i, unmatched_other != 0);
    }
    return std::nullopt;
}

/// Draws the line after the prompt, which is on the screen already.
void Editor::refreshLine(HintAction hint_action, bool refresh_prompt)
{
    /// The selection of a hint belongs to the picture that is replaced. It is dropped here, and not only where
    /// the hints are drawn: the drawing is skipped when the keys come fast, and the next key must not find
    /// a selection that was made for another text or for another position of the cursor.
    if (hint_action == HintAction::Regenerate || (hint_action == HintAction::Repaint && (!hint_callback || pos != length())))
        hint_selection = -1;

    const Int64 now = nowMicroseconds();
    if (now - last_refresh_time_us < RAPID_REFRESH_US)
    {
        last_refresh_time_us = now;
        refresh_skipped = true;
        return;
    }
    refresh_skipped = false;

    /// The window can be resized without a notification, e.g. when the handler of the signal is not installed.
    /// The prompt can take another number of rows then, and the text begins in another column: both are drawn anew.
    if (prompt.updateScreenColumns(terminal))
        refresh_prompt = true;

    render(hint_action);
    handleHints(hint_action);

    /// Where the cursor has to be.
    ScreenPosition cursor{prompt.indentation, 0};
    advanceOverEditedText(cursor, subText(data, 0, pos), prompt.screen_columns);

    /// Where what is drawn ends.
    ScreenPosition end{prompt.indentation, 0};
    advanceOverDisplayText(end, display, prompt.screen_columns);

    const TextView display_view(display);

    Terminal::Frame frame(terminal);
    terminal.setCursorVisible(false);
    if (refresh_prompt)
    {
        terminal.jumpCursor(0, -prompt.cursor_row_offset);
        prompt.write(terminal);
        prompt.cursor_row_offset = prompt.extra_lines;
    }
    else
    {
        terminal.jumpCursor(prompt.indentation, -(prompt.cursor_row_offset - prompt.extra_lines));
    }

    if (display_has_newlines)
    {
        terminal.clearToEndOfScreen();
        terminal.write(display_view);
    }
    else
    {
        terminal.write(subText(display_view, 0, display_input_size));
        terminal.clearToEndOfScreen();
        terminal.write(subText(display_view, display_input_size));
    }

    /// A terminal moves the cursor to the next row only with the next character after the last column.
    if (end.column == 0 && end.row > 0 && !data.empty() && data.back() != '\n')
        terminal.write(std::string_view("\n"));

    terminal.jumpCursor(cursor.column, -(end.row - cursor.row));
    terminal.setCursorVisible(true);
    prompt.cursor_row_offset = prompt.extra_lines + cursor.row;

    last_refresh_time_us = nowMicroseconds();
    old_pos = pos;
}

int Editor::contextLength() const
{
    int prefix_length = pos;
    while (prefix_length > 0 && !isWordBreakCharacter<false>(data[prefix_length - 1]))
        --prefix_length;
    return pos - prefix_length;
}

void Editor::repaint()
{
    Terminal::Frame frame(terminal);
    prompt.write(terminal);
    for (int i = prompt.extra_lines; i < prompt.cursor_row_offset; ++i)
        terminal.write(std::string_view("\n"));
    /// It has to be drawn now: a redraw that is skipped is done only by the loop that reads the keys.
    last_refresh_time_us = 0;
    refreshLine(HintAction::Repaint);
}

void Editor::clearSelfToEndOfScreen(const Prompt & drawn_prompt)
{
    terminal.jumpCursor(0, -drawn_prompt.cursor_row_offset);
    terminal.clearToEndOfScreen();
}

/// Replaces what is on the screen with another prompt and a text after it, without colors and hints.
void Editor::dynamicRefresh(const Prompt & old_prompt, Prompt & new_prompt, TextView text, int position)
{
    Terminal::Frame frame(terminal);
    clearSelfToEndOfScreen(old_prompt);

    const ScreenPosition end_of_prompt{new_prompt.indentation, new_prompt.extra_lines};

    ScreenPosition cursor = end_of_prompt;
    advanceOverEditedText(cursor, subText(text, 0, position), new_prompt.screen_columns);

    ScreenPosition end = end_of_prompt;
    advanceOverEditedText(end, text, new_prompt.screen_columns);

    Text rendered;
    rendered.reserve(text.size());
    for (UInt32 c : text)
        appendRendered(rendered, c);

    new_prompt.write(terminal);
    terminal.write(TextView(rendered));
    if (end.column == 0 && end.row > 0 && !text.empty() && text.back() != '\n')
        terminal.write(std::string_view("\n"));

    terminal.jumpCursor(cursor.column, -(end.row - cursor.row));
    new_prompt.cursor_row_offset = cursor.row;
}

ActionResult Editor::action(UInt64 traits, Handler handler, UInt32 key)
{
    const size_t kills_before = kill_ring.getKillCount();
    const ActionResult res = (this->*handler)(key);
    callModifyCallback();

    if (traits & HISTORY_RECALL_MOST_RECENT)
        history.resetRecallMostRecent();
    if (traits & RESET_KILL_ACTION)
        kill_ring.last_action = KillRing::Action::Other;
    /// A kill that had nothing to delete does not continue the previous kill, and the next one does not continue it.
    if (traits & SET_KILL_ACTION)
        kill_ring.last_action = kill_ring.getKillCount() != kills_before ? KillRing::Action::Kill : KillRing::Action::Other;
    if (!(traits & DONT_RESET_PREFIX))
        prefix = pos;
    if (!(traits & DONT_RESET_COMPLETIONS))
    {
        completions.clear();
        completion_selection = -1;
        completion_context_length = 0;
    }
    if (!(traits & DONT_RESET_HIST_YANK_INDEX))
        history.resetYankPosition();
    if (traits & WANT_REFRESH)
        modified_state = true;
    /// A move of the cursor changes the picture as well: the highlighting depends on the position
    /// of the cursor (the paired brackets), and the hints are shown only at the end of the text.
    /// A move that has not moved the cursor leaves the picture as it is, unless something else has changed it,
    /// such as the callback of the modification, which can change the text and leave the cursor where it is.
    if (traits & MOVE_CURSOR)
        modified_state = modified_state || pos != old_pos;
    return res;
}

ActionResult Editor::insertCharacter(UInt32 c)
{
    /// A key with a modifier or a functional key that is not bound to anything, or a control character.
    if (c >= Key::BASE || (isControlCode(c) && c != '\n' && c != '\t'))
    {
        terminal.beep();
        return ActionResult::Continue;
    }

    if (!overwrite || pos >= length())
        data.insert(data.begin() + pos, c);
    else
        data[pos] = c;
    old_pos = pos;
    ++pos;
    callModifyCallback();
    /// The hints are of another text now, see `refreshLine`.
    hint_selection = -1;

    const Int64 now = nowMicroseconds();
    if (now - last_refresh_time_us < RAPID_REFRESH_US)
    {
        last_refresh_time_us = now;
        refresh_skipped = true;
        return ActionResult::Continue;
    }

    ScreenPosition end{prompt.indentation, 0};
    advanceOverEditedText(end, data, prompt.screen_columns);
    if (pos == length() && !modified_state && !highlighter_callback && !hint_callback && end.row == 0)
    {
        /// The simple case: a character at the end of a single row, nothing else changes on the screen.
        Text rendered;
        appendRendered(rendered, c);
        appendText(display, rendered);
        display_input_size = display.size();
        terminal.write(TextView(rendered));
        old_pos = pos;
    }
    else
    {
        refreshLine();
    }
    last_refresh_time_us = nowMicroseconds();
    return ActionResult::Continue;
}

ActionResult Editor::newLine(UInt32)
{
    return insertCharacter('\n');
}

/// In a multi-line text, goes to the beginning of the line, and from there to the beginning of the text.
ActionResult Editor::goToBeginningOfLine(UInt32 key)
{
    if (hasNewlines())
    {
        /// A cursor on a line feed is at the end of the line that the line feed ends.
        const bool on_newline = pos < length() && data[pos] == '\n';
        const int start_position = on_newline ? pos - 1 : pos;
        const int new_position = start_position >= 0 ? previousNewlinePosition(start_position) + 1 : 0;
        pos = (new_position == pos && key == Key::control('A')) ? 0 : new_position;
    }
    else
    {
        pos = 0;
    }
    return ActionResult::Continue;
}

ActionResult Editor::goToEndOfLine(UInt32 key)
{
    if (hasNewlines())
    {
        const int new_position = nextNewlinePosition(pos);
        pos = (new_position < 0 || (new_position == pos && key == Key::control('E'))) ? length() : new_position;
    }
    else
    {
        pos = length();
    }
    return ActionResult::Continue;
}

ActionResult Editor::moveOneCharLeft(UInt32)
{
    if (pos > 0)
        --pos;
    return ActionResult::Continue;
}

ActionResult Editor::moveOneCharRight(UInt32)
{
    if (pos < length())
        ++pos;
    return ActionResult::Continue;
}

template <bool subword>
ActionResult Editor::moveOneWordLeft(UInt32)
{
    while (pos > 0 && isWordBreakCharacter<subword>(data[pos - 1]))
        --pos;
    while (pos > 0 && !isWordBreakCharacter<subword>(data[pos - 1]))
        --pos;
    return ActionResult::Continue;
}

template <bool subword>
ActionResult Editor::moveOneWordRight(UInt32)
{
    while (pos < length() && isWordBreakCharacter<subword>(data[pos]))
        ++pos;
    while (pos < length() && !isWordBreakCharacter<subword>(data[pos]))
        ++pos;
    return ActionResult::Continue;
}

template <bool subword>
ActionResult Editor::killWordToLeft(UInt32)
{
    if (pos > 0)
    {
        const int starting_position = pos;
        while (pos > 0 && isWordBreakCharacter<subword>(data[pos - 1]))
            --pos;
        while (pos > 0 && !isWordBreakCharacter<subword>(data[pos - 1]))
            --pos;
        kill_ring.kill(subText(data, pos, starting_position - pos), false);
        eraseText(data, pos, starting_position - pos);
        refreshLine();
    }
    return ActionResult::Continue;
}

template <bool subword>
ActionResult Editor::killWordToRight(UInt32)
{
    if (pos < length())
    {
        int ending_position = pos;
        while (ending_position < length() && isWordBreakCharacter<subword>(data[ending_position]))
            ++ending_position;
        while (ending_position < length() && !isWordBreakCharacter<subword>(data[ending_position]))
            ++ending_position;
        kill_ring.kill(subText(data, pos, ending_position - pos), true);
        eraseText(data, pos, ending_position - pos);
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::killToWhitespaceToLeft(UInt32)
{
    if (pos > 0)
    {
        const int starting_position = pos;
        while (pos > 0 && isWhitespace(data[pos - 1]))
            --pos;
        while (pos > 0 && !isWhitespace(data[pos - 1]))
            --pos;
        kill_ring.kill(subText(data, pos, starting_position - pos), false);
        eraseText(data, pos, starting_position - pos);
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::killToEndOfLine(UInt32)
{
    int to = length();
    if (hasNewlines())
    {
        to = nextNewlinePosition(pos);
        if (to < 0 || to == pos)
            to = length();
    }
    kill_ring.kill(subText(data, pos, to - pos), true);
    eraseText(data, pos, to - pos);
    return ActionResult::Continue;
}

ActionResult Editor::killToBeginningOfLine(UInt32)
{
    if (pos <= 0)
        return ActionResult::Continue;

    int new_position = 0;
    if (hasNewlines())
    {
        const bool on_newline = pos < length() && data[pos] == '\n';
        const int start_position = on_newline ? pos - 1 : pos;
        new_position = previousNewlinePosition(start_position) + 1;
        if (new_position == pos)
            new_position = 0;
    }
    kill_ring.kill(subText(data, new_position, pos - new_position), false);
    eraseText(data, new_position, pos - new_position);
    pos = new_position;
    refreshLine();
    return ActionResult::Continue;
}

ActionResult Editor::yank(UInt32)
{
    if (const Text * text = kill_ring.yank())
    {
        insertText(data, pos, *text);
        pos += static_cast<int>(text->size());
        refreshLine();
        kill_ring.last_action = KillRing::Action::Yank;
        last_yank = *text;
    }
    else
    {
        terminal.beep();
    }
    return ActionResult::Continue;
}

/// Removes the text that the previous yank has put before the cursor. It is not there anymore if the text
/// was changed by something that is not an action of the editor, such as a function of a key.
bool Editor::removeLastYank()
{
    const int size = static_cast<int>(last_yank.size());
    if (pos < size || !equalText(subText(data, pos - size, size), last_yank))
        return false;
    pos -= size;
    eraseText(data, pos, size);
    return true;
}

/// Replaces the text that was just yanked with the one that was killed before it.
ActionResult Editor::yankCycle(UInt32)
{
    if (kill_ring.last_action != KillRing::Action::Yank || !removeLastYank())
    {
        terminal.beep();
        return ActionResult::Continue;
    }
    /// There is a text: there was a yank.
    if (const Text * text = kill_ring.yankPop())
        last_yank = *text;
    insertText(data, pos, last_yank);
    pos += static_cast<int>(last_yank.size());
    refreshLine();
    return ActionResult::Continue;
}

/// Inserts the last word of the previous line of the history. Pressed again, replaces it with
/// the last word of the line before that one, and so on.
ActionResult Editor::yankLastArgument(UInt32)
{
    if (history.size() < 2)
        return ActionResult::Continue;
    /// The first one in a row inserts a word, the next ones replace it.
    if (history.nextYankPosition())
        last_yank.clear();

    const Text & history_line = history.yankLine();
    int end_position = static_cast<int>(history_line.size());
    while (end_position > 0 && isWhitespace(history_line[end_position - 1]))
        --end_position;
    int start_position = end_position;
    while (start_position > 0 && !isWhitespace(history_line[start_position - 1]))
        --start_position;

    /// If the previous word is not before the cursor anymore, the new one is just inserted.
    removeLastYank();
    last_yank = toText(subText(history_line, start_position, end_position - start_position));
    insertText(data, pos, last_yank);
    pos += static_cast<int>(last_yank.size());
    refreshLine();
    return ActionResult::Continue;
}

template <bool subword>
ActionResult Editor::capitalizeWord(UInt32)
{
    if (pos < length())
    {
        while (pos < length() && isWordBreakCharacter<subword>(data[pos]))
            ++pos;
        if (pos < length() && !isWordBreakCharacter<subword>(data[pos]))
        {
            data[pos] = toUpperCase(data[pos]);
            ++pos;
        }
        while (pos < length() && !isWordBreakCharacter<subword>(data[pos]))
        {
            data[pos] = toLowerCase(data[pos]);
            ++pos;
        }
        refreshLine();
    }
    return ActionResult::Continue;
}

template <bool subword>
ActionResult Editor::lowercaseWord(UInt32)
{
    if (pos < length())
    {
        while (pos < length() && isWordBreakCharacter<subword>(data[pos]))
            ++pos;
        while (pos < length() && !isWordBreakCharacter<subword>(data[pos]))
        {
            data[pos] = toLowerCase(data[pos]);
            ++pos;
        }
        refreshLine();
    }
    return ActionResult::Continue;
}

template <bool subword>
ActionResult Editor::uppercaseWord(UInt32)
{
    if (pos < length())
    {
        while (pos < length() && isWordBreakCharacter<subword>(data[pos]))
            ++pos;
        while (pos < length() && !isWordBreakCharacter<subword>(data[pos]))
        {
            data[pos] = toUpperCase(data[pos]);
            ++pos;
        }
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::transposeCharacters(UInt32)
{
    if (pos > 0 && length() > 1)
    {
        const size_t left = (pos == length()) ? pos - 2 : pos - 1;
        std::swap(data[left], data[left + 1]);
        if (pos != length())
            ++pos;
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::abortLine(UInt32 key)
{
    bail_result = InputResult::Aborted;
    dropTemporaryHistoryEntry();
    /// The last redraw is with the cursor at the end of the text, so that what is printed next does not overwrite the text.
    pos = length();
    last_refresh_time_us = 0;
    refreshLine(refresh_skipped ? HintAction::Regenerate : HintAction::Trim);
    if (key == Key::control('C'))
        terminal.write(std::string_view("^C\r\n"));
    return ActionResult::Bail;
}

/// On an empty line, it is the end of the input. Otherwise it deletes the character under the cursor.
ActionResult Editor::sendEOF(UInt32 key)
{
    if (data.empty())
    {
        bail_result = InputResult::EndOfInput;
        dropTemporaryHistoryEntry();
        return ActionResult::Bail;
    }
    return deleteCharacter(key);
}

ActionResult Editor::deleteCharacter(UInt32)
{
    if (pos < length())
    {
        eraseText(data, pos, 1);
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::backspaceCharacter(UInt32)
{
    if (pos > 0)
    {
        --pos;
        eraseText(data, pos, 1);
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::commitLine(UInt32)
{
    /// The last redraw is with the cursor at the end of the text, and without the hints.
    pos = length();
    /// What is on the screen is not the text as it is now, if its redraw was skipped.
    if (refresh_skipped)
        modified_state = true;
    last_refresh_time_us = 0;
    refreshLine(HintAction::Trim);
    history.commitIndex();
    dropTemporaryHistoryEntry();
    return ActionResult::Return;
}

bool Editor::hasNewlines() const
{
    return std::find(data.begin(), data.end(), '\n') != data.end();
}

/// The position of the line feed at the position or before it, or -1.
int Editor::previousNewlinePosition(int position) const
{
    if (position == length())
        --position;
    while (position >= 0 && data[position] != '\n')
        --position;
    return position;
}

/// The position of the line feed at the position or after it, or -1.
int Editor::nextNewlinePosition(int position) const
{
    while (position < length() && data[position] != '\n')
        ++position;
    return position < length() ? position : -1;
}

int Editor::positionInLine() const
{
    if (!hasNewlines())
        return pos;
    return pos - (previousNewlinePosition(pos) + 1);
}

ActionResult Editor::linePrevious(UInt32)
{
    if (hasNewlines())
    {
        int previous_newline = previousNewlinePosition(pos);
        if (previous_newline == pos)
            previous_newline = previousNewlinePosition(pos - 1);
        if (previous_newline >= 0)
        {
            int position_in_line = pos - previous_newline - 1;
            const int previous_line_start = previous_newline > 0 ? previousNewlinePosition(previous_newline - 1) + 1 : 0;
            const int previous_line_length = std::max(previous_newline - previous_line_start, 0);
            /// The first line begins after the prompt, the others at the first column: the column on the screen is kept.
            const int shift = previous_line_start == 0 ? prompt.indentation : 0;
            position_in_line = std::max(std::min(position_in_line, previous_line_length + shift) - shift, 0);
            pos = previous_line_start + position_in_line;
            return ActionResult::Continue;
        }
    }
    /// There is no line above: it is the previous entry of the history.
    return historyMove(true, /*through_lines=*/ hasNewlines());
}

ActionResult Editor::lineNext(UInt32)
{
    if (hasNewlines())
    {
        const int next_newline = nextNewlinePosition(pos);
        if (next_newline >= 0)
        {
            const int next_line_start = next_newline + 1;
            int next_line_end = nextNewlinePosition(next_line_start);
            if (next_line_end < 0)
                next_line_end = length();
            const int next_line_length = next_line_end - next_line_start;

            int previous_newline = previousNewlinePosition(pos);
            if (previous_newline == pos)
                previous_newline = pos > 0 ? previousNewlinePosition(pos - 1) : -1;
            const int line_start = previous_newline + 1;
            int position_in_line = pos - line_start;
            const int shift = line_start == 0 ? prompt.indentation : 0;
            position_in_line = std::max(std::min(position_in_line + shift, next_line_length), 0);
            pos = next_line_start + position_in_line;
            return ActionResult::Continue;
        }
    }
    return historyMove(false);
}

ActionResult Editor::historyNext(UInt32)
{
    return historyMove(false);
}

ActionResult Editor::historyPrevious(UInt32)
{
    return historyMove(true);
}

ActionResult Editor::historyMove(bool previous, bool through_lines)
{
    if (history.empty())
        return ActionResult::Continue;

    /// If no line is recalled yet, the last entry of the history gets the text, so that it is there to return to.
    if (history.isLast())
        history.updateLast(data, pos);
    else
    {
        /// A recalled text that was only passed line by line opens at its end again: from its first line,
        /// the way back would go through all the lines.
        const bool only_passed = through_lines && data == history.currentOriginal();
        history.setCurrentScratch(data, only_passed ? History::END_OF_TEXT : pos);
    }
    if (!history.move(previous))
        return ActionResult::Continue;

    data = history.current();
    pos = std::min(history.currentCursor(), length());
    history_recalled = true;
    hint_context_length = -1;
    refreshLine(HintAction::Regenerate, true);
    return ActionResult::Continue;
}

/// In a multi-line text, goes to its beginning, and from there to the first entry of the history.
ActionResult Editor::historyFirst(UInt32)
{
    if (hasNewlines() && pos != 0)
    {
        pos = 0;
        return ActionResult::Continue;
    }
    return historyJump(true);
}

ActionResult Editor::historyLast(UInt32)
{
    if (hasNewlines() && pos != length())
    {
        pos = length();
        return ActionResult::Continue;
    }
    return historyJump(false);
}

ActionResult Editor::historyRestoreCurrent(UInt32)
{
    /// If no line is recalled, there is nothing to restore.
    if (!history.isLast())
    {
        history.resetCurrentScratch();
        data = history.current();
        pos = length();
        history_recalled = true;
        hint_context_length = -1;
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::historyRestore(UInt32)
{
    history.resetScratches();
    if (!history.isLast())
    {
        data = history.current();
        pos = length();
        history_recalled = true;
        hint_context_length = -1;
        refreshLine();
    }
    return ActionResult::Continue;
}

ActionResult Editor::historyJump(bool to_first)
{
    if (history.empty())
        return ActionResult::Continue;

    if (history.isLast())
        history.updateLast(data, pos);
    else
        history.setCurrentScratch(data, pos);
    const bool moved = history.jump(to_first);

    data = history.current();
    pos = moved ? std::min(history.currentCursor(), length()) : length();
    history_recalled = true;
    hint_context_length = -1;
    refreshLine(HintAction::Regenerate, true);
    return ActionResult::Continue;
}

ActionResult Editor::hintNext(UInt32)
{
    return hintMove(false);
}

ActionResult Editor::hintPrevious(UInt32)
{
    return hintMove(true);
}

ActionResult Editor::hintMove(bool previous)
{
    kill_ring.last_action = KillRing::Action::Other;
    if (previous)
        --hint_selection;
    else
        ++hint_selection;
    refreshLine(HintAction::Repaint);
    return ActionResult::Continue;
}

ActionResult Editor::toggleOverwriteMode(UInt32)
{
    overwrite = !overwrite;
    return ActionResult::Continue;
}

ActionResult Editor::verbatimInsert(UInt32)
{
    const Text text = terminal.readVerbatim();
    insertText(data, pos, text);
    pos += static_cast<int>(text.size());
    return ActionResult::Continue;
}

ActionResult Editor::suspend(UInt32)
{
    /// A process of Windows is not stopped and continued by the one that has started it: the key does nothing there.
#if !defined(OS_WINDOWS)
    if (0 != raise(SIGSTOP))
        return ActionResult::Continue;
    /// The process is continued. The shell could have changed the mode of the terminal in the meantime.
    terminal.reapplyRawMode();
    prompt.write(terminal);
#endif
    return ActionResult::Continue;
}

ActionResult Editor::completeLine(UInt32 key)
{
    if (completion_callback && (complete_on_empty || pos > 0))
        doCompleteLine(key != 0);
    else
        insertCharacter(key);
    return ActionResult::Continue;
}

ActionResult Editor::completeNext(UInt32)
{
    return complete(false);
}

ActionResult Editor::completePrevious(UInt32)
{
    return complete(true);
}

/// Goes over the completions, putting each one into the text in turn.
ActionResult Editor::complete(bool previous)
{
    if (completion_selection != -1)
    {
        /// The completion that was put into the text is taken out of it.
        const Text & selected = completions[completion_selection].text;
        const int old_size = std::max(static_cast<int>(selected.size()) - completion_context_length, 0);
        const bool in_place = old_size == 0
            || (pos >= old_size && equalText(subText(data, pos - old_size, old_size), subText(selected, completion_context_length, old_size)));
        if (in_place)
        {
            pos -= old_size;
            eraseText(data, pos, old_size);
        }
        else
        {
            /// It is not there: the text was changed by something that is not an action of the editor,
            /// such as a function of a key, and the completions are not the ones of this text.
            completions.clear();
            completion_selection = -1;
        }
    }
    if (completions.empty())
        completeLine(0);

    const int count = static_cast<int>(completions.size());
    int new_selection = completion_selection + (previous ? -1 : 1);
    if (new_selection >= count)
        new_selection = -1;
    else if (new_selection == -2)
        new_selection = count - 1;

    if (new_selection != -1)
    {
        const int new_size = std::max(static_cast<int>(completions[new_selection].text.size()) - completion_context_length, 0);
        if (new_size > 0)
            insertText(data, pos, subText(completions[new_selection].text, completion_context_length, new_size));
        pos += new_size;
    }
    completion_selection = new_selection;
    refreshLine();
    return ActionResult::Continue;
}

/// Asks for the completions of the word before the cursor. Puts into the text what all of them have in common,
/// and if there is nothing to add, shows the list of them.
void Editor::doCompleteLine(bool show_completions)
{
    completion_selection = -1;
    completion_context_length = contextLength();
    const Completions candidates = completion_callback(encodeUTF8(subText(data, 0, pos)), completion_context_length);
    completion_context_length = std::clamp(completion_context_length, 0, pos);

    completions.clear();
    completions.reserve(candidates.size());
    for (const auto & candidate : candidates)
        completions.push_back(InternalCompletion{decodeUTF8(candidate.text), candidate.color});

    if (completions.empty())
    {
        terminal.beep();
        return;
    }

    int completions_count = static_cast<int>(completions.size());
    int selected_completion = 0;
    /// A hint that is selected in the list of hints is the completion to take.
    if (completions_count > 1 && hint_selection >= 0 && hint_selection < completions_count)
    {
        selected_completion = hint_selection;
        completions_count = 1;
    }

    int longest_common_prefix = 0;
    if (completions_count == 1)
    {
        longest_common_prefix = static_cast<int>(completions[selected_completion].text.size());
    }
    else
    {
        const TextView context = subText(data, pos - completion_context_length, completion_context_length);
        const bool case_insensitive = ignore_case && !hasUpperCase(context);

        const Text & sample = completions.front().text;
        bool common = true;
        while (common && longest_common_prefix < static_cast<int>(sample.size()))
        {
            const UInt32 sample_character = sample[longest_common_prefix];
            for (int i = 1; i < completions_count; ++i)
            {
                const Text & candidate = completions[i].text;
                if (longest_common_prefix >= static_cast<int>(candidate.size())
                    || (case_insensitive
                        ? !equalIgnoringCase(candidate[longest_common_prefix], sample_character)
                        : candidate[longest_common_prefix] != sample_character))
                {
                    common = false;
                    break;
                }
            }
            if (common)
                ++longest_common_prefix;
        }
    }

    /// If the word can be extended, it is.
    if (longest_common_prefix > completion_context_length || completions_count == 1)
    {
        const Text * candidate = nullptr;
        if (ignore_case && hint_selection == -1)
        {
            /// The completions can differ in the case of their common part. It is put into the text if it is
            /// the same in all of them, or if one of them has it in the lower case (an extension in the upper case
            /// would turn off the case insensitive completion of what follows). Otherwise, as with `format` and
            /// `FORMAT`, it is for the user to tell which one is meant.
            MapWithMemoryTracking<Text, int> candidate_prefixes;
            for (int i = 0; i < completions_count; ++i)
            {
                candidate_prefixes.emplace(toText(subText(completions[i].text, 0, longest_common_prefix)), i);
                const auto & greatest = *candidate_prefixes.rbegin();
                if (candidate_prefixes.size() == 1 || !hasUpperCase(greatest.first))
                    candidate = &completions[greatest.second].text;
            }
        }
        else
        {
            candidate = &completions[selected_completion].text;
        }

        if (candidate)
        {
            pos -= completion_context_length;
            eraseText(data, pos, completion_context_length);
            insertText(data, pos, subText(*candidate, 0, longest_common_prefix));
            completion_context_length = longest_common_prefix;
            pos += completion_context_length;
            refreshLine();
            return;
        }
    }

    if (show_completions)
        showCompletions(longest_common_prefix);
}

/// Shows the list of the completions the way `readline` does it: in columns, a screen at a time.
void Editor::showCompletions(int longest_common_prefix)
{
    UInt32 c = 0;
    bool show = true;
    bool on_new_line = false;

    if (completions.size() > COMPLETION_COUNT_CUTOFF)
    {
        /// The cursor goes to the end of the text, so that the question does not overwrite it.
        const int saved_position = pos;
        pos = length();
        refreshLine();
        pos = saved_position;

        terminal.write(std::string_view(fmt::format("\nDisplay all {} possibilities? (y or n)", completions.size())));
        on_new_line = true;
        while (c != 'y' && c != 'Y' && c != 'n' && c != 'N' && c != Key::control('C'))
        {
            const auto key = readKey(false);
            c = key ? *key : 'n';
        }
        if (c == 'n' || c == 'N')
        {
            show = false;
        }
        else if (c == Key::control('C'))
        {
            show = false;
            terminal.write(std::string_view("^C"));
            c = 0;
        }
    }

    bool stop_list = false;
    if (show)
    {
        size_t longest_completion = 0;
        for (const auto & completion : completions)
            longest_completion = std::max(longest_completion, completion.text.size());
        longest_completion += 2;
        const size_t column_count = std::max<size_t>(prompt.screen_columns / longest_completion, 1);

        if (!on_new_line)
        {
            const int saved_position = pos;
            pos = length();
            refreshLine(HintAction::Trim);
            pos = saved_position;
        }
        else
        {
            terminal.clearToEndOfScreen();
        }

        static constexpr std::string_view erase_pause = "\r        \r";
        const std::string highlight = colorSequence(Color::BrightMagenta);
        const std::string reset = colorSequence(Color::Default);

        size_t pause_row = terminal.getScreenRows() - 1;
        const size_t row_count = (completions.size() + column_count - 1) / column_count;
        for (size_t row = 0; row < row_count; ++row)
        {
            if (row == pause_row)
            {
                terminal.write(std::string_view("\n--More--"));
                c = 0;
                bool do_beep = false;
                while (c != ' ' && c != Key::ENTER && c != 'y' && c != 'Y' && c != 'n' && c != 'N' && c != 'q' && c != 'Q'
                    && c != Key::control('C'))
                {
                    if (do_beep)
                        terminal.beep();
                    do_beep = true;
                    const auto key = readKey(false);
                    c = key ? *key : 'q';
                }

                if (c == ' ' || c == 'y' || c == 'Y')
                {
                    terminal.write(erase_pause);
                    pause_row += terminal.getScreenRows() - 1;
                }
                else if (c == Key::ENTER)
                {
                    terminal.write(erase_pause);
                    ++pause_row;
                }
                else if (c == Key::control('C'))
                {
                    terminal.write(std::string_view("^C"));
                    stop_list = true;
                }
                else
                {
                    terminal.write(erase_pause);
                    stop_list = true;
                }
            }
            else
            {
                terminal.write(std::string_view("\n"));
            }
            if (stop_list)
                break;

            std::string line;
            for (size_t column = 0; column < column_count; ++column)
            {
                const size_t index = column * row_count + row;
                if (index >= completions.size())
                    continue;

                const InternalCompletion & completion = completions[index];
                const TextView text(completion.text);
                Text printable;

                /// What is typed already is shown in another color.
                if (longest_common_prefix > 0)
                {
                    line += highlight;
                    appendPrintable(printable, subText(text, 0, longest_common_prefix));
                    appendUTF8(line, printable);
                    line += reset;
                }

                if (completion.color != Color::Default)
                    appendColorSequence(line, completion.color);
                printable.clear();
                appendPrintable(printable, subText(text, longest_common_prefix));
                appendUTF8(line, printable);
                if (completion.color != Color::Default)
                    line += reset;

                if ((column + 1) * row_count + row < completions.size())
                    line.append(longest_completion - text.size(), ' ');
            }
            terminal.write(std::string_view(line));
        }
    }

    /// The prompt and the text are drawn again below the list.
    Terminal::Frame frame(terminal);
    if (!stop_list || c == Key::control('C'))
        terminal.write(std::string_view("\n"));
    prompt.write(terminal);
    prompt.cursor_row_offset = prompt.extra_lines;
    refreshLine();
}

ActionResult Editor::commonPrefixSearch(UInt32 key)
{
    const bool backward = key == Key::meta('p') || key == Key::meta('P');
    const size_t prefix_size = static_cast<size_t>(std::clamp(prefix, 0, length()));
    if (history.commonPrefixSearch(data, prefix_size, backward, ignore_case))
    {
        data = history.current();
        pos = length();
        history_recalled = true;
        hint_context_length = -1;
        refreshLine();
    }
    return ActionResult::Continue;
}

/// The incremental search of the history: takes over the prompt and the keyboard while the user types
/// what to search for, and shows the line that is found. A key that is not a part of the search ends it
/// and is processed as usual, with the found line as the text.
ActionResult Editor::incrementalHistorySearch(UInt32 start_key)
{
    if (history.empty())
        return ActionResult::Continue;

    /// The text that is edited is a part of the history, so that the search covers it too.
    if (history.isLast())
        history.updateLast(data, pos);
    else
        history.setCurrentScratch(data, pos);
    history.savePosition();
    int history_line_position = pos;

    bool seeded = start_key == Key::meta('r');
    SearchPrompt search_prompt;
    search_prompt.direction = (start_key == Key::control('R') || seeded) ? -1 : 1;
    if (seeded)
        search_prompt.search_text = data;
    search_prompt.update(terminal);

    dynamicRefresh(prompt, search_prompt, data, history_line_position);

    /// The key that has ended the search, if it is to be processed after it.
    std::optional<UInt32> last_key;
    bool keep_looping = true;
    bool use_searched_line = true;
    bool selected_history_entry = false;
    bool search_again = false;
    Text active_history_line;

    while (keep_looping)
    {
        UInt32 c = 0;
        if (!seeded)
        {
            const auto key = readKey(false);
            if (!key)
            {
                /// The end of the input: the loop that reads the keys finds it out as well.
                use_searched_line = false;
                break;
            }
            c = *key;
        }

        switch (c)
        {
            case 0:
                break;

            /// These keys keep the found line, and do with it what they usually do.
            case Key::control('A'):
            case Key::HOME:
            case Key::control('B'):
            case Key::LEFT:
            case Key::meta('b'):
            case Key::meta('B'):
            case Key::control(Key::LEFT):
            case Key::meta(Key::LEFT):
            case Key::control('D'):
            case Key::meta('d'):
            case Key::meta('D'):
            case Key::control('E'):
            case Key::END:
            case Key::control('F'):
            case Key::RIGHT:
            case Key::meta('f'):
            case Key::meta('F'):
            case Key::control(Key::RIGHT):
            case Key::meta(Key::RIGHT):
            case Key::meta(Key::BACKSPACE):
            case Key::control('J'):
            case Key::control('K'):
            case Key::ENTER:
            case Key::control('N'):
            case Key::control('P'):
            case Key::DOWN:
            case Key::UP:
            case Key::control('T'):
            case Key::control('U'):
            case Key::control('W'):
            case Key::meta('y'):
            case Key::meta('Y'):
            case Key::DELETE:
            case Key::meta('<'):
            case Key::PAGE_UP:
            case Key::meta('>'):
            case Key::PAGE_DOWN:
            /// The key of the job control goes through its binding, which may have it turned off.
            case Key::control('Z'):
                keep_looping = false;
                last_key = c;
                break;

            /// These keys return the text that was there before the search.
            case Key::control('C'):
            case Key::control('G'):
                keep_looping = false;
                use_searched_line = false;
                break;
            case Key::control('L'):
                keep_looping = false;
                use_searched_line = false;
                last_key = c;
                break;

            /// These keys search for the next match, or change the direction of the search.
            case Key::control('S'):
            case Key::control('R'):
            case Key::meta('r'):
                /// Without a text to search for, it is the text of the previous search.
                if (search_prompt.search_text.empty() && !previous_search_text.empty())
                    search_prompt.search_text = previous_search_text;
                if ((search_prompt.direction == 1 && (c == Key::control('R') || c == Key::meta('r')))
                    || (search_prompt.direction == -1 && c == Key::control('S')))
                {
                    search_prompt.direction = -search_prompt.direction;
                    search_prompt.update(terminal);
                }
                else
                {
                    search_again = true;
                }
                break;

            case Key::BACKSPACE:
                if (!search_prompt.search_text.empty())
                {
                    search_prompt.search_text.pop_back();
                    search_prompt.update(terminal);
                    history.restorePosition();
                    history_line_position = pos;
                }
                else
                {
                    terminal.beep();
                }
                break;

            case Key::control('Y'):
                break;

            default:
                if (!isControlCode(c) && c < Key::BASE)
                {
                    search_prompt.search_text.push_back(c);
                    search_prompt.update(terminal);
                }
                else
                {
                    terminal.beep();
                }
        }

        if (!keep_looping)
            break;

        active_history_line = history.current();
        const Text & search_text = search_prompt.search_text;
        if (!search_text.empty())
        {
            const int search_size = static_cast<int>(search_text.size());
            const bool case_insensitive = ignore_case && !hasUpperCase(search_text);
            bool found = false;
            int line_search_position = history_line_position;
            if (search_again)
                line_search_position += search_prompt.direction;
            search_again = false;

            while (true)
            {
                const int line_size = static_cast<int>(active_history_line.size());
                while (search_prompt.direction < 0 ? line_search_position >= 0 : line_search_position + search_size <= line_size)
                {
                    if (line_search_position >= 0 && line_search_position + search_size <= line_size)
                    {
                        const auto candidate = active_history_line.begin() + line_search_position;
                        const bool matches = case_insensitive
                            ? std::equal(search_text.begin(), search_text.end(), candidate, equalIgnoringCase)
                            : std::equal(search_text.begin(), search_text.end(), candidate);
                        if (matches)
                        {
                            /// A search that starts with the text of the line skips this very line.
                            if (!seeded)
                            {
                                found = true;
                                break;
                            }
                            seeded = false;
                        }
                    }
                    line_search_position += search_prompt.direction;
                }

                if (found)
                {
                    history_line_position = line_search_position;
                    break;
                }
                if (history.move(search_prompt.direction < 0))
                {
                    active_history_line = history.current();
                    line_search_position = search_prompt.direction > 0 ? 0 : static_cast<int>(active_history_line.size()) - search_size;
                }
                else
                {
                    history_line_position = pos;
                    terminal.beep();
                    break;
                }
            }

            if (!found)
                history.restorePosition();
            selected_history_entry = found;
        }
        else
        {
            history.restorePosition();
            history_line_position = pos;
            selected_history_entry = false;
        }

        active_history_line = history.current();
        dynamicRefresh(search_prompt, search_prompt, active_history_line, history_line_position);
        seeded = false;
    }

    /// The search is over: the prompt comes back, and the found line may become the text.
    if (use_searched_line && !active_history_line.empty())
    {
        history.commitIndex();
        data = active_history_line;
        pos = std::clamp(history_line_position, 0, length());
        if (selected_history_entry)
        {
            history_recalled = true;
            hint_context_length = -1;
        }
    }
    else if (!use_searched_line)
    {
        history.restorePosition();
    }

    prompt.updateScreenColumns(terminal);
    dynamicRefresh(search_prompt, prompt, data, pos);
    previous_search_text = search_prompt.search_text;
    pending_key = last_key;
    /// The text can be another one: what was yanked into the previous one is not to be replaced in it.
    kill_ring.last_action = KillRing::Action::Other;
    /// What is on the screen now has neither colors nor hints.
    modified_state = true;
    return ActionResult::Continue;
}

ActionResult Editor::clearScreen(UInt32 key)
{
    terminal.clearScreen();
    if (key)
    {
        prompt.write(terminal);
        prompt.cursor_row_offset = prompt.extra_lines;
        refreshLine();
    }
    return ActionResult::Continue;
}

/// Reads what the terminal sends between the markers of a paste. The text is inserted as it is:
/// the keys in it do nothing, and a line feed does not enter the line.
ActionResult Editor::bracketedPaste(UInt32)
{
    /// `ESC [ 201 ~`
    static constexpr UInt32 paste_finish[] {0x1B, '[', '2', '0', '1', '~'};

    Text pasted;
    while (const auto next = terminal.readCharacter())
    {
        UInt32 c = *next;
        if (c == '\r')
            c = '\n';
        pasted.push_back(c);
        if (c == '~' && endsWith(pasted, paste_finish))
        {
            pasted.resize(pasted.size() - std::size(paste_finish));
            break;
        }
    }
    insertText(data, pos, pasted);
    pos += static_cast<int>(pasted.size());
    return ActionResult::Continue;
}

template <bool subword>
bool Editor::isWordBreakCharacter(UInt32 c) const
{
    if (c >= 128)
        return false;
    const std::string & characters = subword ? subword_break_characters : word_break_characters;
    return characters.contains(static_cast<char>(c));
}

}
