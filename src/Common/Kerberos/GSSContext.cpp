#include <Common/Kerberos/GSSContext.h>

#include <fmt/format.h>

#include <array>
#include <utility>

namespace DB::Kerberos
{

String gssFlagsToString(UInt32 flags)
{
    static constexpr std::array<std::pair<UInt32, std::string_view>, 12> names{{
        {GSSFlag::DELEGATION, "delegation"},
        {GSSFlag::MUTUAL, "mutual"},
        {GSSFlag::REPLAY, "replay"},
        {GSSFlag::SEQUENCE, "sequence"},
        {GSSFlag::CONFIDENTIALITY, "confidentiality"},
        {GSSFlag::INTEGRITY, "integrity"},
        {GSSFlag::ANONYMOUS, "anonymous"},
        {GSSFlag::PROTECTION_READY, "protection ready"},
        {GSSFlag::TRANSFER, "transfer"},
        {GSSFlag::DCE_STYLE, "DCE style"},
        {GSSFlag::IDENTIFY, "identify"},
        {GSSFlag::EXTENDED_ERROR, "extended error"},
    }};

    String result;
    UInt32 known = 0;
    for (const auto & [flag, name] : names)
    {
        known |= flag;
        if (flags & flag)
        {
            if (!result.empty())
                result += ", ";
            result += name;
        }
    }
    if (flags & ~known)
    {
        if (!result.empty())
            result += ", ";
        result += fmt::format("unknown 0x{:x}", flags & ~known);
    }
    return result.empty() ? String("none") : result;
}

}
