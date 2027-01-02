#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <string_view>
#include <unordered_set>
#include <vector>
#include <unistd.h>

#include <Client/LineEditor/Editor.h>
#include <base/defines.h>
#include <base/types.h>

namespace DB
{

class Autocomplete;

/// Reads the queries of an interactive client from the terminal with the line editor: one query can take several lines,
/// there are completions and as-you-type hints, the history with its file, the AI-chat mode, an external editor,
/// and the `vim` keys. It is the only reader of lines: `clickhouse-client`, `clickhouse-local`, the client that is
/// embedded into the server, `clickhouse-keeper-client` and `clickhouse-disks` use it.
class LineReader
{
public:
    struct Suggest
    {
        using Words = std::vector<std::string>;

        /// Supplies additional completion candidates for the current input (e.g. the predictions of
        /// the autocomplete model), unique and ordered by relevance, most relevant first. Candidates
        /// matching the typed prefix are ranked above everything else, in the returned order.
        /// `prefix` is the text up to the cursor, and its last `prefix_length` bytes are the word
        /// being typed.
        using Callback = std::function<Words(const String & prefix, size_t prefix_length)>;

        /// Get vector for the matched range of words if any. Words supplied by the completions
        /// callback are ranked first, then words used earlier in this session, then
        /// `priority_words` (identifiers present in the current input line), so the most relevant
        /// completions come first. `prefix_length` is the length of the word being typed as the
        /// line editor counts it, in code points.
        LineEditor::Completions getCompletions(
            const String & prefix, size_t prefix_length, const char * break_characters,
            const Words & priority_words = {});

        void addWords(Words && new_words);

        /// Record identifier-like words used in a committed query so that they are prioritized
        /// in subsequent completions/hints during this session.
        void addUsedWords(const Words & used);

        void setCompletionsCallback(Callback && callback) { custom_completions_callback = callback; }

    private:
        /// Core of `getCompletions`: returns the matched words ordered by priority — words from the
        /// completions callback (in its relevance order), then words used earlier this session,
        /// then `priority_words`, then the rest in the existing sorted order. Sets
        /// `last_word_empty` when there is nothing to complete.
        Words getMatchingWords(
            const String & prefix, size_t prefix_length, const char * break_characters,
            const Words & priority_words, bool & last_word_empty);

        Words words TSA_GUARDED_BY(mutex);
        Words words_no_case TSA_GUARDED_BY(mutex);

        /// Identifiers used in queries run this session (the "previously accepted" tier).
        std::unordered_set<std::string> recently_used TSA_GUARDED_BY(mutex);

        Callback custom_completions_callback = nullptr;

        std::mutex mutex;
    };

    using Patterns = std::vector<const char *>;

    /// The highlighter callback of the line editor, which also reports whether the last token of the
    /// query is a delimiter: it sets `last_is_delimiter` to true or false, or leaves it intact
    /// when this cannot be determined (e.g. the query ends with whitespace).
    using Highlighter = std::function<void(const String & query, std::vector<LineEditor::Color> & colors, int cursor_position, bool & last_is_delimiter)>;

    struct Options
    {
        Suggest & suggest;
        /// Optional predictive next-token model layered on top of `suggest`. When set, its
        /// history-seeded predictions are offered as higher-priority completions and inline hints.
        Autocomplete * autocomplete = nullptr;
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
        /// Called on <ENTER> in single-line mode with the current edit buffer.
        /// If it returns true, the query is considered incomplete and a newline
        /// is inserted into the same buffer instead of committing the query.
        /// Optional: when unset (e.g. for keeper-client and disks, which do not
        /// process SQL queries), no continuation is performed.
        std::function<bool(const String &)> query_needs_continuation = nullptr;
        /// When `in_fd` is not a terminal, the lines are read from it as they are.
        int in_fd = STDIN_FILENO;
        int out_fd = STDOUT_FILENO;
        int err_fd = STDERR_FILENO;
    };

    explicit LineReader(Options && options);
    ~LineReader();

    /// Reads the whole line until delimiter (in multiline mode) or until the last line without extender.
    /// If resulting line is empty, it means the user interrupted the input.
    /// Non-empty line is appended to history - without duplication.
    /// Typical delimiter is ';' (semicolon) and typical extender is '\' (backslash).
    String readLine(const String & first_prompt, const String & second_prompt);

    /// When bracketed paste mode is set, pasted text is bracketed with control sequences so
    /// that the program can differentiate pasted text from typed-in text. This helps
    /// clickhouse-client so that without -m flag, one can still paste multiline queries, and
    /// possibly get better pasting performance. See https://cirw.in/blog/bracketed-paste for
    /// more details.
    /// These methods emit the control sequences immediately, without waiting for the next call of `readLine`.
    void enableBracketedPaste();
    void disableBracketedPaste();

    /// Whether the reader is currently in AI-chat mode (entered by a leading `?`): the next
    /// line read should be sent to the AI agent rather than executed as SQL.
    [[nodiscard]] bool inAIMode() const { return ai_mode; }

    /// Whether the input is an inline AI-chat line (the interactive `?` / `??` command). Such a
    /// line is a natural-language question, not SQL: it has no SQL delimiter, and SQL identifier
    /// hints and completions are noise for it.
    static bool isAIChatLine(std::string_view text);

    /// Append a query to the history as if the user had typed it. Used for the queries the AI
    /// agent runs on the user's connection: they are echoed like typed ones, and the user may
    /// want to recall one with the history navigation and edit it into their own query.
    void addQueryToHistory(const String & query);

    [[nodiscard]] bool hasInputData() const;

private:
    enum InputStatus
    {
        ABORT = 0,
        RESET_LINE,
        INPUT_LINE,
        /// The terminal is gone while the input was not finished.
        INPUT_LOST,
    };

    const String history_file_path;

    String input;

    /// The lines of the query that `readLine` has already accumulated while it is reading
    /// the next one: the lines before an explicit extender (`\`), without the extender.
    /// The current line continues this text, so whoever judges the query being typed
    /// (see `query_needs_continuation`) has to look at both.
    String pending_line;

    bool multiline;

    Patterns extenders;
    Patterns delimiters;

    String prev_line;

    /// The prompt of the first line of the input being read by `readLine`: `readOneLine` is also
    /// called with the continuation prompt, and it needs the normal one to come back from the AI-chat mode.
    String first_line_prompt;

    /// Whether `readLine` is reading a continuation line of an input it has already started. The
    /// input is SQL or a question for the AI agent as decided by its first line, and the caller
    /// dispatches it by `inAIMode` after it is read, so nothing may switch the mode
    /// while this is set: a SQL input would otherwise be sent to the AI agent, or a question run
    /// as SQL.
    bool reading_continuation_line = false;

    /// The lines of the input that were entered before the line that is being typed (see
    /// `readLine`), each with its line feed. The predictive model predicts the next token of the
    /// query, not of its last line, and the parser checks its predictions as the continuation of
    /// the whole query. The string is shared with the callback of the completions that `suggest`
    /// keeps: `suggest` outlives this reader.
    std::shared_ptr<String> previous_lines = std::make_shared<String>();

    const int in_fd;

    InputStatus readOneLine(const String & prompt);

    /// The prompt shown while in AI-chat mode: the display name plus a magenta `:?`.
    [[nodiscard]] std::string aiModePrompt() const;

    /// Run a history-recall action (navigation, search, restore) while keeping AI-chat mode in
    /// sync with the entries. Entries for AI questions are stored with a `? ` prefix; the
    /// editable line shows the question without it. Before the action, the prefix is restored on
    /// the current line so the line editor saves the entry in its stored form; after it, the recalled
    /// entry sets the mode (AI vs SQL) and the prefix is stripped from the editable line again.
    /// The hint suppression is armed around the action as well (see `suppress_hints_once`): the
    /// entry it recalls is a line displayed programmatically and must not pop hints by itself.
    LineEditor::ActionResult historyNavigate(LineEditor::Action action, UInt32 code);
    void restoreHistoryPrefix();
    void syncModeFromHistory();

    /// After a line was displayed programmatically, pin its text so that any hint regeneration
    /// for it shows nothing (see `suppress_hints_for_text`).
    void suppressHintsForDisplayedLine();
    void addToHistory(const String & line);

    /// Add one entry to the history in the form it is stored in (`? `-prefixed for an AI question)
    /// and persist it. `is_sql` also feeds the identifiers of the entry to the completion.
    void appendHistoryEntry(const String & entry, bool is_sql);

    int executeEditor(const std::string & path);
    void openEditor(bool format_query);

    /// Run a history-search action: a selected entry needs exactly the treatment a recalled one
    /// gets, so this goes through `historyNavigate`. C-R, C-S, Meta-R and the ClickHouse regular
    /// history-search binding all use this wrapper.
    LineEditor::ActionResult historySearch(LineEditor::Action action, UInt32 code);

    /// Bind the vim-style normal/operator/motion keymap. Defined in VimMode.cpp.
    void setupVimKeybindings(bool allow_editor);
    /// Run `func` on the cursor position and text of the input, both in code points.
    void withVimState(const std::function<void(int &, LineEditor::Text &)> & func);
    /// Clear any pending vim command and start the next input in insert mode.
    void resetVimForNewInput();
    void vimCharwise(int & pos, LineEditor::Text & text, int oldpos, bool allow_empty = false);
    void vimLinewise(int & pos, LineEditor::Text & text, int oldpos);
    /// If a characterwise delete of `[start, end)` becomes linewise, like in vim, delete the lines and return true.
    bool vimDeleteLinewise(int & pos, LineEditor::Text & text, int start, int end);
    /// `dvd` and `cvc`.
    void vimForcedDoubledOperator(int & pos, LineEditor::Text & text);
    /// `cc`, also used by `S`.
    void vimChangeLines(int & pos, LineEditor::Text & text);
    /// The `$` motion, also used by `D` and `C`.
    void vimDollar(int & pos, LineEditor::Text & text);
    void fixTrailingNewline(int * pos, LineEditor::Text * text);
    void resetVim(int * pos = nullptr, LineEditor::Text * text = nullptr);
    template <typename T>
    LineEditor::KeyHandler vimHandler(T && func);
    template <typename T>
    void bindKey(UInt32 key, T && func, int mode);
    /// Bind `func` to every key without its own binding in `mode`.
    template <typename T>
    void bindDefaultKey(T && func, int mode);
    void recomputeCurswant(int pos, LineEditor::Text & text);
    int vimReps() const;
    void vimWordMotion(int & pos, LineEditor::Text & text, char motion);
    void vimWordObject(int & pos, LineEditor::Text & text, bool bigword);
    void vimBracketObject(int & pos, LineEditor::Text & text, UInt32 open_char, UInt32 close_char);
    void vimForcedBracketObject(int & pos, LineEditor::Text & text, int open, int close, bool around);
    void find(LineEditor::Text & text, int & pos, char direction, UInt32 c, bool repeat);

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

    LineEditor::Editor line_editor;
    Highlighter highlighter;
    std::function<bool(const String &)> query_needs_continuation;

    /// If highlight is on, the highlighter reports whether the last token is a delimiter.
    /// This is used to determine the behavior of <ENTER> key when multiline is enabled.
    /// It is a member rather than a global, because several readers can work concurrently
    /// in one process (client sessions embedded into the server).
    bool last_is_delimiter = false;

    /// Suggestion dictionary; used both for Tab completion and as-you-type hints, and updated
    /// with identifiers from committed queries to prioritize recently-used words.
    Suggest & suggest;

    /// Optional predictive next-token model (see `Options::autocomplete`). Not owned.
    Autocomplete * autocomplete = nullptr;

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
    /// `hint_selection` which one is selected (0-based, -1 = none) — kept in sync with the line editor's
    /// internal selection so Right/Enter can tell whether a specific hint is chosen. All three
    /// are refreshed when the input changes (the hint callback regenerates); `hint_selection` is
    /// additionally reset by the modify callback on every action, to track the line editor's own reset.
    bool hints_visible = false;
    int hint_count = 0;
    int hint_selection = -1;

    /// The text that `hints_visible` and `hint_count` were computed for. The hint callback runs
    /// when the line is drawn, and the keys that arrive in one burst with a change of the text
    /// are handled before that: for them the state above still describes the hints of an earlier
    /// text, and a key must not act on it (see `hintPopupActive`).
    std::string hint_state_text;

    /// Suppression of the as-you-type hints for a line that is displayed programmatically -
    /// recalled from history, found by a history search, pasted, brought back from the editor.
    /// Such a display must not pop hints by itself: with hints visible, the next Up/Down press
    /// would navigate the hints instead of the history. An edit shows the hints again.
    /// `suppress_hints_once` is armed before the action that displays the line (the action
    /// repaints, and regenerates the hints, inside itself) and consumed by the next run of the
    /// hint callback. `suppress_hints_for_text` then pins the displayed text after the action,
    /// because the same display can regenerate the hints again later - the line editor replays a
    /// throttled refresh after the key handler returns (its "rapid refresh" of e.g. a held-down
    /// Up key) - so any later callback run for exactly this text shows no hints either; the
    /// first run for an edited text clears the pin.
    bool suppress_hints_once = false;
    std::string suppress_hints_for_text;

    /// Snapshot of the completion words computed when the hints were last displayed, plus the
    /// context (prefix and its length) they were computed for. The completion callback reuses it
    /// so that accepting a hint inserts exactly the word that was shown: the line editor accepts a hint by
    /// indexing the *completion* list with the hint selection, and the background `Suggest::load`
    /// thread can otherwise insert a word that sorts before the displayed one between display and
    /// acceptance. Input-thread only, like the rest of the hint state.
    LineEditor::Completions hint_completions;
    std::string hint_completions_context;
    int hint_completions_context_size = 0;

    /// Vim keymap state. `vimbuffer` accumulates the count typed before an operator (e.g. the 3 in
    /// `3w`), `vimbufferinner` the count typed after an operator (the 2 in `d2w`); the effective
    /// repeat is their product. The editing mode itself is stored in the line editor (see `setEditingMode`)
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
    UInt32 last_find_char = 0;
    char last_find_direction = 0;
};

}
