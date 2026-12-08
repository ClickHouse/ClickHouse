#pragma once

#include <functional>
#include <span>
#include <unordered_set>

#include <Client/LineReader.h>
#include <base/strong_typedef.h>
#include <replxx.hxx>

namespace DB
{

class ReplxxLineReader : public LineReader
{
public:
    /// The highlighter callback of replxx, which also reports whether the last token of the
    /// query is a delimiter: it sets `last_is_delimiter` to true or false, or leaves it intact
    /// when this cannot be determined (e.g. the query ends with whitespace).
    using Highlighter = std::function<void(const String & query, std::vector<replxx::Replxx::Color> & colors, int cursor_position, bool & last_is_delimiter)>;

    struct Options
    {
        Suggest & suggest;
        String history_file_path;
        UInt32 history_max_entries;
        bool multiline = false;
        bool ignore_shell_suspend = false;
        bool embedded_mode = false;
        bool interactive_history_legacy_keymap = false;
        /// Show as-you-type autocompletion hints (ghost text). Requires color (highlighting).
        bool enable_hints = true;
        /// Use the asynchronously loaded suggestion dictionary for as-you-type hints. Client
        /// slash commands are static and remain available when this is disabled.
        bool enable_suggestion_hints = true;
        /// Offer the `/`-commands of the client (`/help`, `/clear`, ...) at the beginning of the
        /// input, as hints and as Tab completions. Off by default: `keeper-client` and
        /// `clickhouse-disks` reuse this reader and have commands of their own, so a leading `/`
        /// means something else there (the beginning of a path).
        bool enable_slash_commands = false;
        /// Enter the AI-chat mode on a leading `?` and recall the `? `-prefixed history entries into
        /// it. Off by default: the line of the mode reaches the caller without its `?`, so only a
        /// caller that checks `inAIMode` and dispatches the line to the AI agent may enable it -
        /// `keeper-client` and `clickhouse-disks` would run `? rm /path` as the command `rm /path`.
        bool enable_ai_chat = false;
        /// Suggest `login` as a hint on the empty line of the AI-chat mode, the first time the
        /// mode is entered with the `?` key. Set by a caller whose AI agent has no provider chosen
        /// for it yet, so that the command which chooses one is the first thing the user sees.
        /// Needs `enable_hints`.
        bool suggest_ai_login = false;
        bool vim = false;
        Patterns extenders;
        Patterns delimiters;
        std::span<char> word_break_characters;
        Highlighter highlighter;
        std::istream & input_stream = std::cin;
        std::ostream & output_stream = std::cout;
        int in_fd = STDIN_FILENO;
        int out_fd = STDOUT_FILENO;
        int err_fd = STDERR_FILENO;
    };

    explicit ReplxxLineReader(Options && options);
    ~ReplxxLineReader() override;

    /// Whether this reader can render to `out_fd`. The Windows backend of replxx renders through
    /// the console screen buffer of the output handle and does not check that it is one, so with
    /// the output redirected to a file or a pipe it would work with garbage geometry. Every user of
    /// this reader has to fall back to the basic `LineReader` when this is false.
    static bool canRenderTo(int out_fd);

    void enableBracketedPaste() override;
    void disableBracketedPaste() override;

    [[nodiscard]] bool inAIMode() const override { return ai_mode; }

    void addQueryToHistory(const String & query) override;

    void addTypedInput(const String & bytes) override;

private:
    InputStatus readOneLine(const String & prompt) override;

    /// The prompt shown while in AI-chat mode: the display name plus a magenta `:?`.
    [[nodiscard]] std::string aiModePrompt() const;

    /// Complete the incomplete UTF-8 character held back in `pending_typed_input` from the terminal,
    /// replaying it as keys. Shows the prompt before waiting for the continuation bytes; the prompt
    /// stays on screen, so `readOneLine` passes an empty prompt to the line reader for this line.
    void completePendingTypedInput(const String & display_prompt);

    /// Run a history-recall action (navigation, search, restore) while keeping AI-chat mode in
    /// sync with the entries. Entries for AI questions are stored with a `? ` prefix; the
    /// editable line shows the question without it. Before the action, the prefix is restored on
    /// the current line so replxx saves the entry in its stored form; after it, the recalled
    /// entry sets the mode (AI vs SQL) and the prefix is stripped from the editable line again.
    /// The hint suppression is armed around the action as well (see `suppress_hints_once`): the
    /// entry it recalls is a line displayed programmatically and must not pop hints by itself.
    replxx::Replxx::ACTION_RESULT historyNavigate(replxx::Replxx::ACTION action, char32_t code);
    void restoreHistoryPrefix();
    void syncModeFromHistory();

    /// After a line was displayed programmatically, pin its text so that any hint regeneration
    /// for it shows nothing (see `suppress_hints_for_text`).
    void suppressHintsForDisplayedLine();
    void addToHistory(const String & line) override;

    /// Add one entry to the history in the form it is stored in (`? `-prefixed for an AI question)
    /// and persist it. `is_sql` also feeds the identifiers of the entry to the completion.
    void appendHistoryEntry(const String & entry, bool is_sql);

    int executeEditor(const std::string & path);
    void openEditor(bool format_query);

    /// Run a history-search action: a selected entry needs exactly the treatment a recalled one
    /// gets, so this goes through `historyNavigate`. C-R, C-S, Meta-R and the ClickHouse regular
    /// history-search binding all use this wrapper.
    replxx::Replxx::ACTION_RESULT historySearch(replxx::Replxx::ACTION action, char32_t code);

    /// Bind the vim-style normal/operator/motion keymap. Defined in VimMode.cpp.
    void setupVimKeybindings(bool allow_editor);
    /// Run `func` on the cursor position and text of the input, both in code points.
    void withVimState(const std::function<void(int &, std::u32string &)> & func);
    /// Clear any pending vim command and start the next input in insert mode.
    void resetVimForNewInput();
    void vimCharwise(int & pos, std::u32string & text, int oldpos, bool allow_empty = false);
    void vimLinewise(int & pos, std::u32string & text, int oldpos);
    /// If a characterwise delete of `[start, end)` becomes linewise, like in vim, delete the lines and return true.
    bool vimDeleteLinewise(int & pos, std::u32string & text, int start, int end);
    /// `dvd` and `cvc`.
    void vimForcedDoubledOperator(int & pos, std::u32string & text);
    /// `cc`, also used by `S`.
    void vimChangeLines(int & pos, std::u32string & text);
    /// The `$` motion, also used by `D` and `C`.
    void vimDollar(int & pos, std::u32string & text);
    void fixTrailingNewline(int * pos, std::u32string * text);
    void resetVim(int * pos = nullptr, std::u32string * text = nullptr);
    template <typename T>
    replxx::Replxx::key_press_handler_t vimHandler(T && func);
    template <typename T>
    void bindKey(char32_t key, T && func, int mode);
    /// Bind `func` to every key without its own binding in `mode`.
    template <typename T>
    void bindDefaultKey(T && func, int mode);
    void recomputeCurswant(int pos, std::u32string & text);
    int vimReps() const;
    void vimWordMotion(int & pos, std::u32string & text, char motion);
    void vimWordObject(int & pos, std::u32string & text, bool bigword);
    void vimBracketObject(int & pos, std::u32string & text, char32_t open_char, char32_t close_char);
    void vimForcedBracketObject(int & pos, std::u32string & text, int open, int close, bool around);
    void find(std::u32string & text, int & pos, char direction, char32_t c, bool repeat);

    /// Whether the text cursor is at the very end of the input (where as-you-type hints render).
    bool isCursorAtEndOfInput();
    /// Whether the as-you-type hint "popup" is currently navigable here: hints are shown and the
    /// cursor is at the end of the input (including the last line of a multi-line query). When it
    /// is not, Up/Down keep moving between lines and through history.
    bool hintPopupActive();
    /// Whether a specific hint is currently chosen, so Right/Enter accept it (and Tab too). This
    /// is the single shown hint, or one the user has selected by navigating. When no hint is
    /// chosen, only Tab triggers the (old-style) completion list; Right/Enter do nothing special.
    bool hintChosen();

    /// Whether the `login` hint of the AI-chat mode is to be shown for the current input (see
    /// `ai_login_hint_active`). An input that is not the beginning of the command ends the hint.
    bool updateAILoginHint();
    /// If the `login` hint is shown, replace the input with the command and return true.
    bool acceptAILoginHint();

    replxx::Replxx rx;
    Highlighter highlighter;

    /// If highlight is on, the highlighter reports whether the last token is a delimiter.
    /// This is used to determine the behavior of <ENTER> key when multiline is enabled.
    /// It is a member rather than a global, because several readers can work concurrently
    /// in one process (client sessions embedded into the server).
    bool last_is_delimiter = false;

    /// Suggestion dictionary; used both for Tab completion and as-you-type hints, and updated
    /// with identifiers from committed queries to prioritize recently-used words.
    Suggest & suggest;

    const char * word_break_characters;

    /// Whether the `/`-commands of the client are offered as hints and completions (see Options).
    const bool enable_slash_commands;
    /// Whether the AI-chat mode is available (see Options).
    const bool enable_ai_chat;
    /// Whether ordinary as-you-type hints may query the asynchronously loaded suggestion dictionary.
    const bool enable_suggestion_hints;

    // used to call flock() to synchronize multiple clients using same history file
    int history_file_fd = -1;
    bool bracketed_paste_enabled = false;

    std::string editor;
    bool overwrite_mode = false;

    /// The keys whose actions read the terminal themselves (verbatim insert, the history picker, the editor):
    /// `addTypedInput` cannot replay them, because the keys typed after them were meant for those actions.
    std::unordered_set<char32_t> keys_reading_terminal{replxx::Replxx::KEY::control('V')};

    /// The captured input that ends with an incomplete UTF-8 character whose continuation bytes are
    /// still in the terminal: `addTypedInput` holds it back instead of decoding it into nothing, and
    /// `readOneLine` completes it from the terminal before the line reader takes over.
    String pending_typed_input;

    /// AI-chat mode state. Entered by typing a leading `?` on an empty line (which switches the
    /// prompt to `:?` instead of inserting the character) and left by pressing Backspace on the
    /// empty `:?` line. Persists across readLine() calls until left. `sql_prompt` remembers the
    /// normal prompt so it can be restored when leaving the mode.
    bool ai_mode = false;
    std::string sql_prompt;

    /// The `login` hint of the AI-chat mode (see `Options::suggest_ai_login`). It is pending until
    /// the mode is entered with the `?` key for the first time, and then active on that line of
    /// the mode only, while the line is empty or the beginning of the command: a hint that came
    /// back on every empty line would be noise for a user who has seen it.
    bool ai_login_hint_pending = false;
    bool ai_login_hint_active = false;

    /// As-you-type hint state (input-thread only). `hints_visible` is whether a hint with
    /// something to complete is currently shown. `hint_count` is how many hints are shown and
    /// `hint_selection` which one is selected (0-based, -1 = none) — kept in sync with replxx's
    /// internal selection so Right/Enter can tell whether a specific hint is chosen. All three
    /// are refreshed when the input changes (the hint callback regenerates); `hint_selection` is
    /// additionally reset by the modify callback on every action, to track replxx's own reset.
    bool hints_visible = false;
    int hint_count = 0;
    int hint_selection = -1;

    /// Suppression of the as-you-type hints for a line that is displayed programmatically -
    /// recalled from history, found by a history search, pasted, brought back from the editor.
    /// Such a display must not pop hints by itself: with hints visible, the next Up/Down press
    /// would navigate the hints instead of the history. An edit shows the hints again.
    /// `suppress_hints_once` is armed before the action that displays the line (the action
    /// repaints, and regenerates the hints, inside itself) and consumed by the next run of the
    /// hint callback. `suppress_hints_for_text` then pins the displayed text after the action,
    /// because the same display can regenerate the hints again later - replxx replays a
    /// throttled refresh after the key handler returns (its "rapid refresh" of e.g. a held-down
    /// Up key) - so any later callback run for exactly this text shows no hints either; the
    /// first run for an edited text clears the pin.
    bool suppress_hints_once = false;
    std::string suppress_hints_for_text;

    /// Snapshot of the completion words computed when the hints were last displayed, plus the
    /// context (prefix and its length) they were computed for. The completion callback reuses it
    /// so that accepting a hint inserts exactly the word that was shown: replxx accepts a hint by
    /// indexing the *completion* list with the hint selection, and the background `Suggest::load`
    /// thread can otherwise insert a word that sorts before the displayed one between display and
    /// acceptance. Input-thread only, like the rest of the hint state.
    replxx::Replxx::completions_t hint_completions;
    std::string hint_completions_context;
    int hint_completions_context_size = 0;

    /// Vim keymap state. `vimbuffer` accumulates the count typed before an operator (e.g. the 3 in
    /// `3w`), `vimbufferinner` the count typed after an operator (the 2 in `d2w`); the effective
    /// repeat is their product. The editing mode itself is stored in replxx (see set_editing_mode)
    /// and encodes the pending operator and motion prefix as a bitfield of the flags below.
    enum
    {
        MODE_INSERT,
        MODE_NORMAL,
        MODE_FIND,
        MODE_REPLACE,
        MODE_G,
        MODE_END,
    };

    enum
    {
        OPERATOR_C = 1,
        OPERATOR_D,
    };

    enum
    {
        FLAG_INSIDE = 0x1,
        FLAG_AROUND = 0x2,
    };

    uint64_t vimbuffer = 0;
    uint64_t vimbufferinner = 0;
    int32_t flag = 0;
    char find_direction = 0;
    int32_t op = 0;
    int curswant = 0;
    /* The sought-for column after `$`: the end of any line. Small enough that adding a position does not overflow. */
    static constexpr int CURSWANT_LINE_END = 1 << 29;
    int inclusivity_flip = 0;

    bool vim = false;
    char32_t last_find_char = 0;
    char last_find_direction = 0;
};

}
