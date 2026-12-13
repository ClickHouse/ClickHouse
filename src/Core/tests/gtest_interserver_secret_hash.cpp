#include "config.h"

#if USE_SSL

#include <gtest/gtest.h>

#include <Core/InterserverSecretHash.h>
#include <Core/ProtocolDefines.h>
#include <Common/OpenSSLHelpers.h>

using namespace DB;
using namespace std::string_literals;

namespace
{

constexpr UInt64 legacy = DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3 - 1;
constexpr UInt64 framed = DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3;

struct Fields
{
    std::string salt = "salt";
    UInt64 nonce = 7;
    std::string query = "SELECT 1";
    std::string query_id = "qid";
    std::string initial_user = "alice";
    std::string external_roles = "\x00"s;
    std::optional<std::vector<String>> current_roles;
};

std::string hash(UInt64 revision, const Fields & f)
{
    return calculateInterserverQueryHash(
        revision, f.salt, f.nonce, "secret", f.query, f.query_id, f.initial_user, f.external_roles, f.current_roles);
}

/// Pairs of field values whose concatenation is the same, so only a framed hash tells them apart.
std::vector<std::pair<Fields, Fields>> resplitPairs()
{
    std::vector<std::pair<Fields, Fields>> pairs;
    auto add = [&](auto modify_first, auto modify_second)
    {
        Fields first;
        Fields second;
        modify_first(first);
        modify_second(second);
        pairs.emplace_back(std::move(first), std::move(second));
    };

    /// `initial_user` moved into `query_id`, which leaves an empty user.
    add([](Fields & f) { f.query_id = "q1"; f.initial_user = "alice"; },
        [](Fields & f) { f.query_id = "q1alice"; f.initial_user = ""; });
    add([](Fields & f) { f.query = "SELECT 1"; f.query_id = "q"; },
        [](Fields & f) { f.query = "SELECT "; f.query_id = "1q"; });
    add([](Fields & f) { f.initial_user = "alice"; f.external_roles = "\x00"s; },
        [](Fields & f) { f.initial_user = "alic"; f.external_roles = "e\x00"s; });
    /// The current roles moved into the external roles.
    add([](Fields & f) { f.external_roles = "\x01\x01" "a"s; f.current_roles = std::vector<String>{"b"}; },
        [](Fields & f) { f.external_roles = "\x01\x01" "a" "\x01\x01" "b"s; f.current_roles.reset(); });
    /// An empty list of current roles against an absent one, with its byte moved into the external roles.
    add([](Fields & f) { f.external_roles = ""; f.current_roles = std::vector<String>{}; },
        [](Fields & f) { f.external_roles = "\x00"s; f.current_roles.reset(); });
    add([](Fields & f) { f.salt = "s1"; f.nonce = 2; },
        [](Fields & f) { f.salt = "s"; f.nonce = 12; });
    return pairs;
}

}

/// Peers older than `DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3` compute this hash, so it must not change.
TEST(InterserverSecretHash, LegacyHashIsUnchanged)
{
    Fields f;
    f.external_roles = "\x01\x01" "x"s;
    const std::string prefix = "salt" "7" "secret" "SELECT 1" "qid" "alice";

    EXPECT_EQ(hash(legacy, f), encodeSHA256(prefix + f.external_roles));

    f.current_roles = std::vector<String>{"r"};
    EXPECT_EQ(hash(legacy, f), encodeSHA256(prefix + f.external_roles + "\x01\x01" "r"s));

    /// Below these revisions the external and the current roles were not part of the hash.
    EXPECT_EQ(hash(DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES - 1, f), encodeSHA256(prefix + f.external_roles));
    EXPECT_EQ(hash(DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES - 1, f), encodeSHA256(prefix));
}

TEST(InterserverSecretHash, LegacyHashDoesNotSeparateFields)
{
    for (const auto & [first, second] : resplitPairs())
        EXPECT_EQ(hash(legacy, first), hash(legacy, second));
}

TEST(InterserverSecretHash, FramedHashSeparatesFields)
{
    for (const auto & [first, second] : resplitPairs())
        EXPECT_NE(hash(framed, first), hash(framed, second));
}

/// Each field is prefixed with its size in decimal and `:`, and the current roles are always a field.
TEST(InterserverSecretHash, FramedHashLayout)
{
    Fields f;
    EXPECT_EQ(
        hash(framed, f),
        encodeSHA256("4:salt" "1:7" "6:secret" "8:SELECT 1" "3:qid" "5:alice" "1:\x00" "0:"s));

    f.current_roles = std::vector<String>{"r"};
    EXPECT_EQ(
        hash(framed, f),
        encodeSHA256("4:salt" "1:7" "6:secret" "8:SELECT 1" "3:qid" "5:alice" "1:\x00" "3:\x01\x01r"s));
}

#endif
