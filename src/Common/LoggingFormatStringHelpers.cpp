#include <Common/LoggingFormatStringHelpers.h>

#include <fmt/format.h>

[[noreturn]] void functionThatFailsCompilationOfConstevalFunctions(const char * error)
{
    throw std::runtime_error(error);
}

std::string formatMessageAndArgs(std::vector<std::string> & out_format_string_args, fmt::string_view fmt_str, fmt::format_args args, size_t num_args)
{
    out_format_string_args.reserve(out_format_string_args.size() + num_args);
    for (size_t i = 0; i < num_args; ++i)
    {
        const auto arg = args.get(static_cast<int>(i));
        out_format_string_args.push_back(fmt::vformat("{}", fmt::format_args(&arg, 1)));
    }

    return fmt::vformat(fmt_str, args);
}

PreformattedMessage PreformattedMessage::format(std::string_view message_format_string, fmt::string_view fmt_str, fmt::format_args args, size_t num_args)
{
    PreformattedMessage res;
    res.format_string = message_format_string;
    res.text = formatMessageAndArgs(res.format_string_args, fmt_str, args, num_args);
    return res;
}
