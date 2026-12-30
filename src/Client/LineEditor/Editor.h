#pragma once

#include <Client/LineEditor/Color.h>
#include <Client/LineEditor/History.h>
#include <Client/LineEditor/Key.h>
#include <Client/LineEditor/KillRing.h>
#include <Client/LineEditor/Terminal.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/LinesFromFileDescriptor.h>

#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace DB::LineEditor
{

/// What a key can do. A key is bound to a function (see `Editor::bindKey`), and the function
/// usually calls `Editor::invoke` with one of these.
enum class Action
{
    InsertCharacter,
    NewLine,
    DeleteCharacterUnderCursor,
    DeleteCharacterLeftOfCursor,
    KillToEndOfLine,
    KillToBeginningOfLine,
    KillToEndOfWord,
    KillToBeginningOfWord,
    KillToEndOfSubword,
    KillToBeginningOfSubword,
    KillToWhitespaceOnLeft,
    Yank,
    YankCycle,
    YankLastArgument,
    MoveCursorToBeginningOfLine,
    MoveCursorToEndOfLine,
    MoveCursorOneWordLeft,
    MoveCursorOneWordRight,
    MoveCursorOneSubwordLeft,
    MoveCursorOneSubwordRight,
    MoveCursorLeft,
    MoveCursorRight,
    /// Move to the next or the previous line of a multi-line text, or of the history if there is no such line.
    LineNext,
    LinePrevious,
    HistoryNext,
    HistoryPrevious,
    HistoryFirst,
    HistoryLast,
    /// Drop the changes made to the recalled lines of the history: to all of them, or to the current one.
    HistoryRestore,
    HistoryRestoreCurrent,
    HistoryIncrementalSearch,
    /// The incremental search that starts with the current text as what to search for.
    HistorySeededIncrementalSearch,
    HistoryCommonPrefixSearch,
    HintNext,
    HintPrevious,
    CapitalizeWord,
    LowercaseWord,
    UppercaseWord,
    CapitalizeSubword,
    LowercaseSubword,
    UppercaseSubword,
    TransposeCharacters,
    ToggleOverwriteMode,
    /// Insert the next key as it is, e.g. a tab or a control character.
    VerbatimInsert,
    /// Stop the process, as the shell does on `Ctrl-Z`.
    Suspend,
    /// Read the text that the terminal sends between the markers of a paste.
    BracketedPaste,
    ClearScreen,
    /// Erase the prompt and the line from the screen, to print something in their place.
    ClearSelf,
    /// Draw the prompt and the line again.
    Repaint,
    CompleteLine,
    CompleteNext,
    CompletePrevious,
    CommitLine,
    AbortLine,
    SendEOF,
};

/// What the editor does after the function of a key.
enum class ActionResult
{
    /// Reads the next key.
    Continue,
    /// Returns the line.
    Return,
    /// Returns without a line.
    Bail,
};

enum class InputResult
{
    Line,
    /// The line was abandoned (`Ctrl-C`).
    Aborted,
    /// There will be no more input: `Ctrl-D` on an empty line, or the end of the redirected input.
    EndOfInput,
    /// The terminal is gone. There will be no more input as well, but nobody has said that the input is over:
    /// what was entered before as the beginning of a longer text is not to be taken without the rest.
    TerminalLost,
};

struct Completion
{
    std::string text;
    Color color = Color::Default;

    Completion(std::string text_) /// NOLINT(google-explicit-constructor)
        : text(std::move(text_))
    {
    }

    Completion(std::string text_, Color color_)
        : text(std::move(text_)), color(color_)
    {
    }
};

using Completions = std::vector<Completion>;
using Hints = std::vector<std::string>;
using Colors = std::vector<Color>;

/// Gets the code of the key that was pressed.
using KeyHandler = std::function<ActionResult(UInt32)>;
/// Gets the text before the cursor, and how many of its last characters are to be replaced with a completion:
/// by default the last word. Can change this number. Returns the candidates, each one with the replaced part.
using CompletionCallback = std::function<Completions(const std::string & input, int & context_length)>;
/// Gets the text, the colors of its characters to fill, and the position of the cursor. The positions are in characters.
using HighlighterCallback = std::function<void(const std::string & input, Colors & colors, int cursor_position)>;
/// The same as for completions, for the hints that are shown after the cursor while typing.
using HintCallback = std::function<Hints(const std::string & input, int & context_length, Color & color)>;
/// Called after every action with the text and the position of the cursor, and can change both.
using ModifyCallback = std::function<void(std::string & line, int & cursor_position)>;

/// Reads a line from a terminal, letting the user edit it: a replacement of `readline`,
/// written after the `replxx` library, and compatible with it in the keys and in the file of the history.
///
/// It has the history with its searches, the completion, the hints shown while typing, the highlighting,
/// the kill ring, the bracketed paste, multi-line texts. Every key can be bound to a function,
/// separately for every "editing mode" - a number that the caller gives a meaning to (it is how the `vim` mode is made).
///
/// The text is a sequence of Unicode code points, and all positions are counted in them.
///
/// An object is used from one thread at a time. Different objects are independent, so that several
/// of them can work in one process at once, each one with its own terminal.
class Editor
{
public:
    /// When the input is not a terminal, or the terminal cannot edit a line, the lines are read from `in_fd` as they are.
    Editor(int in_fd, int out_fd, int err_fd);
    ~Editor();

    Editor(const Editor &) = delete;
    Editor & operator=(const Editor &) = delete;

    /// Shows the prompt and reads a line.
    InputResult readLine(const std::string & prompt_text, std::string & line);

    /// Changes the prompt of the line that is being read. For a function of a key.
    void setPrompt(const std::string & prompt_text);

    /// Writes a text to the terminal.
    void print(std::string_view text);

    void setCompletionCallback(CompletionCallback callback) { completion_callback = std::move(callback); }
    void setHighlighterCallback(HighlighterCallback callback) { highlighter_callback = std::move(callback); }
    void setHintCallback(HintCallback callback) { hint_callback = std::move(callback); }
    void setModifyCallback(ModifyCallback callback) { modify_callback = std::move(callback); }

    /// The ASCII characters that separate words, for the movements by a word and for the completion.
    void setWordBreakCharacters(std::string characters) { word_break_characters = std::move(characters); }
    /// How many hints are shown below the line when there are several of them. Zero: only a single hint is shown.
    void setMaxHintRows(int rows) { max_hint_rows = rows; }
    /// Whether the key of the completion completes when there is nothing before the cursor (otherwise it inserts itself).
    void setCompleteOnEmpty(bool value) { complete_on_empty = value; }
    /// Whether the completion and the searches of the history ignore the case of a text without upper case letters.
    void setIgnoreCase(bool value) { ignore_case = value; }
    void setEscapeDelay(int milliseconds) { terminal.setEscapeDelay(milliseconds); }
    void pushPendingInput(std::string_view bytes) { terminal.pushPendingInput(bytes); }
    /// Whether bytes queued by `pushPendingInput` (typeahead replayed into the next prompt) are
    /// still unread: they count as input waiting, like bytes queued in the TTY itself.
    [[nodiscard]] bool hasPendingInput() const { return terminal.hasPendingInput(); }
    void installWindowChangeHandler() { terminal.installWindowChangeHandler(); }
    void enableBracketedPaste();
    void disableBracketedPaste();

    /// The keys are looked up among the ones bound for the current editing mode. A key without a function
    /// goes to the default function of the mode, and if there is none, the mode zero inserts the character.
    void setEditingMode(int mode) { editing_mode = mode; }
    void bindKey(UInt32 key, KeyHandler handler, int mode = 0);
    void bindDefaultKey(KeyHandler handler, int mode = 0);

    ActionResult invoke(Action action, UInt32 key);

    /// The text that is being edited, and the position of the cursor in it.
    [[nodiscard]] std::string getText() const;
    [[nodiscard]] const Text & getCodePoints() const { return data; }
    [[nodiscard]] int getCursorPosition() const { return pos; }
    /// A negative position leaves the cursor where it is.
    void setText(std::string_view text, int cursor_position = -1);
    void setCodePoints(Text text, int cursor_position);

    /// The hints are asked for only when the text changes. This makes the editor ask for them again
    /// when something else that they depend on has changed.
    void invalidateHints();

    /// Whether the text was taken from the history by the last action that could do it.
    [[nodiscard]] bool historyRecalled() const { return history_recalled; }

    void setMaxHistorySize(size_t size) { history.setMaxSize(size); }
    void historyAdd(const std::string & line);
    void historyLoad(const std::string & path) { history.load(path); }
    void historySave(const std::string & path) { history.save(path); }
    /// The lines of the history, the oldest one first.
    [[nodiscard]] std::vector<std::string> getHistoryLines() const;

private:
    using Handler = ActionResult (Editor::*)(UInt32);

    /// What a redraw of the line does with the hints.
    enum class HintAction
    {
        /// The hints of the text as it is now, none of them selected.
        Regenerate,
        /// The same hints, with the one that is selected.
        Repaint,
        /// The text without the hints.
        Trim,
        /// What was drawn before, as it is.
        Skip,
    };

    struct Prompt
    {
        /// The text as it is written to the terminal.
        Text text;
        /// The rows that the prompt takes besides the first one.
        int extra_lines = 0;
        /// The column where the edited text begins.
        int indentation = 0;
        /// The row where the cursor is, counted from the first row of the prompt.
        int cursor_row_offset = 0;
        int screen_columns = 0;
        /// The text fills its last row up to the last column: the terminal moves the cursor
        /// to the next row only with the next character, so `write` moves it there by itself.
        bool wrap_pending = false;
        /// The text as it was given, to calculate where it ends on a screen of another width.
        Text source;

        void setText(Text text_, const Terminal & terminal_);
        /// Calculates where the text ends anew if the width of the screen has changed, and returns whether it has.
        /// The row of the cursor is left as it is: it is where the cursor was moved to, with what was drawn before.
        bool updateScreenColumns(const Terminal & terminal_);
        void write(Terminal & terminal_) const;
    };

    /// The prompt of the incremental search of the history.
    struct SearchPrompt : Prompt
    {
        Text search_text;
        /// 1 for the search forward, -1 for the search backward.
        int direction = -1;

        void update(const Terminal & terminal_);
    };

    struct InternalCompletion
    {
        Text text;
        Color color;
    };

    [[nodiscard]] int length() const { return static_cast<int>(data.size()); }

    InputResult readFromStream(std::string & line);
    InputResult editLine();
    /// `line_on_screen`: the prompt and the line are what is on the screen, so they can be redrawn while waiting for a key.
    std::optional<UInt32> readKey(bool line_on_screen = true);
    void dropTemporaryHistoryEntry();
    void clear();
    void callModifyCallback();

    ActionResult action(UInt64 traits, Handler handler, UInt32 key);
    ActionResult insertCharacter(UInt32 c);
    ActionResult newLine(UInt32);
    ActionResult goToBeginningOfLine(UInt32 key);
    ActionResult goToEndOfLine(UInt32 key);
    ActionResult moveOneCharLeft(UInt32);
    ActionResult moveOneCharRight(UInt32);
    template <bool subword> ActionResult moveOneWordLeft(UInt32);
    template <bool subword> ActionResult moveOneWordRight(UInt32);
    template <bool subword> ActionResult killWordToLeft(UInt32);
    template <bool subword> ActionResult killWordToRight(UInt32);
    ActionResult killToWhitespaceToLeft(UInt32);
    ActionResult killToBeginningOfLine(UInt32);
    ActionResult killToEndOfLine(UInt32);
    ActionResult yank(UInt32);
    ActionResult yankCycle(UInt32);
    ActionResult yankLastArgument(UInt32);
    bool removeLastYank();
    template <bool subword> ActionResult capitalizeWord(UInt32);
    template <bool subword> ActionResult lowercaseWord(UInt32);
    template <bool subword> ActionResult uppercaseWord(UInt32);
    ActionResult transposeCharacters(UInt32);
    ActionResult abortLine(UInt32 key);
    ActionResult sendEOF(UInt32 key);
    ActionResult deleteCharacter(UInt32);
    ActionResult backspaceCharacter(UInt32);
    ActionResult commitLine(UInt32);
    ActionResult lineNext(UInt32);
    ActionResult linePrevious(UInt32);
    ActionResult historyNext(UInt32);
    ActionResult historyPrevious(UInt32);
    /// `through_lines`: the key has gone through the lines of the text before leaving it.
    ActionResult historyMove(bool previous, bool through_lines = false);
    ActionResult historyFirst(UInt32);
    ActionResult historyLast(UInt32);
    ActionResult historyRestore(UInt32);
    ActionResult historyRestoreCurrent(UInt32);
    ActionResult historyJump(bool to_first);
    ActionResult hintNext(UInt32);
    ActionResult hintPrevious(UInt32);
    ActionResult hintMove(bool previous);
    ActionResult toggleOverwriteMode(UInt32);
    ActionResult verbatimInsert(UInt32);
    ActionResult suspend(UInt32);
    ActionResult completeLine(UInt32 key);
    ActionResult completeNext(UInt32);
    ActionResult completePrevious(UInt32);
    ActionResult complete(bool previous);
    ActionResult incrementalHistorySearch(UInt32 key);
    ActionResult commonPrefixSearch(UInt32 key);
    ActionResult bracketedPaste(UInt32);
    ActionResult clearScreen(UInt32 key);

    void doCompleteLine(bool show_completions);
    void showCompletions(int longest_common_prefix);

    void refreshLine(HintAction hint_action = HintAction::Regenerate, bool refresh_prompt = false);
    void render(HintAction hint_action);
    void handleHints(HintAction hint_action);
    void appendColor(Color color);
    void repaint();
    void clearSelfToEndOfScreen(const Prompt & drawn_prompt);
    void dynamicRefresh(const Prompt & old_prompt, Prompt & new_prompt, TextView text, int position);

    [[nodiscard]] int contextLength() const;
    /// Whether the text has several lines. It is asked from the text and not remembered from the last redraw:
    /// a redraw is skipped when the keys come fast, and the keys that follow act on the text as it is.
    [[nodiscard]] bool hasNewlines() const;
    [[nodiscard]] int previousNewlinePosition(int position) const;
    [[nodiscard]] int nextNewlinePosition(int position) const;
    [[nodiscard]] int positionInLine() const;
    template <bool subword> [[nodiscard]] bool isWordBreakCharacter(UInt32 c) const;
    /// The position of the bracket that pairs with the one under the cursor, and whether the brackets between them do not match.
    [[nodiscard]] std::optional<std::pair<int, bool>> findMatchingBracket() const;

    Terminal terminal;
    /// For the lines that are read without editing. Created on the first of them: it reads the input in portions,
    /// and a terminal where the lines are edited is read by `terminal`.
    const int input_fd;
    std::optional<LinesFromFileDescriptor> input_lines;

    /// The text that is being edited, and the position of the cursor in it.
    Text data;
    int pos = 0;

    /// What is on the screen after the prompt: the text with its colors, and then the hints.
    Text display;
    size_t display_input_size = 0;
    bool display_has_newlines = false;

    Prompt prompt;
    /// Whether a line is being read: the prompt and the line are on the screen.
    bool reading = false;
    /// Whether the input was a terminal when a line was read before. If it is not one anymore, the terminal is gone.
    bool input_was_interactive = false;
    /// What `readLine` returns when the function of a key tells to return without a line.
    InputResult bail_result = InputResult::EndOfInput;

    History history;
    /// While a line is edited, the last entry of the history is that line.
    bool temporary_history_entry = false;
    KillRing kill_ring;
    /// The text that the previous yank has put before the cursor: the next one replaces it.
    Text last_yank;

    /// When keys come faster than the terminal can redraw the line (a text is pasted, a key is held),
    /// the redraws are skipped, and the line is drawn once after the last key.
    Int64 last_refresh_time_us = 0;
    bool refresh_skipped = false;

    std::string word_break_characters;
    std::string subword_break_characters;
    int max_hint_rows = 4;
    bool overwrite = false;
    bool complete_on_empty = true;
    bool bracketed_paste = false;
    bool ignore_case = false;

    int editing_mode = 0;
    UnorderedMapWithMemoryTracking<int, UnorderedMapWithMemoryTracking<UInt32, KeyHandler>> key_handlers;
    UnorderedMapWithMemoryTracking<int, KeyHandler> default_key_handlers;
    /// A key that an action has read but has not used: the next one to process.
    std::optional<UInt32> pending_key;

    CompletionCallback completion_callback;
    HighlighterCallback highlighter_callback;
    HintCallback hint_callback;
    ModifyCallback modify_callback;

    VectorWithMemoryTracking<InternalCompletion> completions;
    int completion_context_length = 0;
    int completion_selection = -1;

    /// The hints are asked for again only when the text before the cursor changes.
    VectorWithMemoryTracking<Text> hints_cache;
    std::string hint_seed;
    int hint_context_length = -1;
    Color hint_color = Color::Gray;
    int hint_selection = -1;

    /// The length of the beginning of the text that the search by a common prefix looks for.
    int prefix = 0;
    /// What the previous incremental search looked for.
    Text previous_search_text;

    /// The text or the position of the cursor has changed since the line was drawn.
    bool modified_state = false;
    /// The position of the cursor when the line was drawn.
    int old_pos = 0;
    bool history_recalled = false;
};

}
