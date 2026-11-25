#pragma once

#include <functional>
struct PreformattedMessage;

namespace DB
{

void assertProcessUserMatchesDataOwner(
    const std::string & path, std::function<void(const PreformattedMessage &)> on_warning);

}
