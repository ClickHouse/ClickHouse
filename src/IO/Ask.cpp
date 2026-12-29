#include <iostream>

#include <IO/Ask.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/StringUtils.h>

namespace DB
{

std::optional<std::string> askOneOf(
    const std::string & question, std::initializer_list<std::string_view> answers, ReadBuffer & in, WriteBuffer & out)
{
    /// A failed read cancels `in`, and nothing can be read from it after that.
    if (in.isCanceled())
        return {};

    while (true)
    {
        std::string answer;
        writeText(question, out);
        out.next();
        readStringUntilNewlineInto(answer, in);
        /// Checked before the newline itself is consumed below, so pressing Enter (an empty
        /// answer, but a completed line) is distinguishable from terminating the input.
        const bool input_ended = in.eof();
        skipToNextLineOrEOF(in);

        /// EOF (e.g. Ctrl+D) means the input was aborted, not answered, also after an unfinished line: fail closed
        /// instead of acting on the default, like the `std::getline` overload below. Otherwise a prompt
        /// with `default_yes` would treat aborted input as an approval.
        if (input_ended)
            return {};

        if (answer.empty())
            return answer;
        for (const auto & expected : answers)
            if (equalsCaseInsensitive(answer, expected))
                return std::string(expected);
    }
}

bool ask(const std::string & question, ReadBuffer & in, WriteBuffer & out, bool default_yes)
{
    const auto answer = askOneOf(question, {"y", "n"}, in, out);
    if (!answer)
        return false;
    if (answer->empty())
        return default_yes;
    return *answer == "y";
}

bool ask(const std::string & question, bool default_yes)
{
    while (true)
    {
        std::string answer;
        std::cout << question;
        std::getline(std::cin, answer);
        if (!std::cin.good())
            return false;

        if (answer.empty())
            return default_yes;
        if (answer == "n" || answer == "N")
            return false;
        if (answer == "y" || answer == "Y")
            return true;
    }
}

}
