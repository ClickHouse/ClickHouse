#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <optional>
#include <string_view>

namespace DB
{

class WriteBuffer;

/// A menu in a terminal: the lines to choose from are on the screen, the arrow keys move the
/// selection between them, and Enter takes the selected one.
struct TerminalMenu
{
    struct Item
    {
        /// One line of text, shown as it is.
        String text;
        /// What is shown under the menu while the item is selected: a sentence or two, without
        /// line feeds. May be empty.
        String description;
    };

    /// The texts are printed as they are: the caller makes them safe for a terminal.
    VectorWithMemoryTracking<Item> items;

    /// The index of the item that is selected when the menu opens.
    size_t selected = 0;

    /// Whether what the user types narrows the items down to the ones that have it in their
    /// texts, whatever the case of the letters. For a list that is too long to walk through.
    bool search = false;
};

/// Show `menu` and let the user choose one of its items. The keys are read from the terminal
/// `in_fd` as they are pressed, and the menu is drawn to `out`, starting from the line where the
/// cursor is, which must be empty. Once an item is chosen, only its line stays on the screen.
///
/// The keys: Up and Down (or Ctrl+P and Ctrl+N), Page Up, Page Down, Home and End move the
/// selection, Enter takes it, Esc, Ctrl+C and Ctrl+D give the menu up. What was typed before the
/// menu showed up is discarded, so that it is not taken for an answer.
///
/// Returns the index of the chosen item, or nothing if the user gave the menu up or the terminal
/// is gone.
std::optional<size_t> chooseInTerminal(int in_fd, WriteBuffer & out, const TerminalMenu & menu);

/// Show `prompt` and read a line that must not be seen on the screen, such as a password or an
/// API key: a bullet is echoed for every character that is typed or pasted, so that the user sees
/// that the characters arrive, and how many. The keys are read from the terminal `in_fd`, and the
/// prompt is one line that starts where the cursor is, at the beginning of a line.
///
/// The keys: Backspace erases a character, Ctrl+U erases all of them, Ctrl+V inserts the next
/// byte literally, Enter (or Ctrl+D on a non-empty line) ends the line, and Esc, Ctrl+C, or
/// Ctrl+D on an empty line give the prompt up. The keys that are not characters (the arrows, for
/// example) are not a part of the line.
///
/// Returns the line, or nothing if the user gave the prompt up or the terminal is gone.
std::optional<String> readSecretInTerminal(int in_fd, WriteBuffer & out, std::string_view prompt);

/// Escape bytes outside printable ASCII (`0x20`..`0x7E`) as `\xNN` so that dynamic prompt
/// fragments (such as user names or file paths) stay on one line, cannot inject terminal
/// control sequences, and have a terminal column width equal to their byte length.
String escapeForPrompt(std::string_view text);

/// Read a password or passphrase from the controlling terminal (`/dev/tty` on POSIX, `CONIN$` and
/// `CONOUT$` on Windows) or `stdin` if it is a terminal, masking each typed character with `●`
/// (or `*`). If no terminal is available, falls back to reading a line from `stdin` without echo
/// via `readpassphrase`.
///
/// If `used_terminal` is non-null, sets `*used_terminal` to `true` when read from a terminal and
/// `false` when read from non-terminal `stdin`.
/// Returns `std::nullopt` if the user cancelled the prompt (`Esc`, `Ctrl+C`, or `Ctrl+D` on an
/// empty line) or if terminal input ended. Throws on unexpected terminal or read errors.
std::optional<String> readPassword(std::string_view prompt, bool * used_terminal = nullptr);

}
