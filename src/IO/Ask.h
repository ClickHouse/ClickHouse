#pragma once

#include <initializer_list>
#include <optional>
#include <string>
#include <string_view>

#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>

namespace DB
{

/// Ask a question in the terminal and expect either 'y' or 'n' as an answer.
/// `default_yes` selects the answer for an empty reply (the user just pressing Enter):
/// `false` (the default) means Enter is "no" (for a `[y/N]` prompt), `true` means Enter
/// is "yes" (for a `[Y/n]` prompt).
/// There are two implementations: use each of them where appropriate.
/// The one with ReadBuffer/WriteBuffer is for Client application while
/// the one with std::cin/std::cout is for helper scripts mostly.
[[nodiscard]] bool ask(const std::string & question, ReadBuffer & in, WriteBuffer & out, bool default_yes = false);
[[nodiscard]] bool ask(const std::string & question, bool default_yes = false);

/// Like `ask`, for a question with other answers than 'y' and 'n'. Returns the entry of `answers` that was typed (in any letter case),
/// an empty string for an empty reply (the user just pressing Enter), or nullopt when the input has ended.
[[nodiscard]] std::optional<std::string> askOneOf(
    const std::string & question, std::initializer_list<std::string_view> answers, ReadBuffer & in, WriteBuffer & out);
}
