#include <Storages/MergeTree/TextIndexDictionaryDFA.h>

#include <Common/re2.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <random>
#include <set>

using namespace DB;

namespace
{

using DFA = TextIndexDictionaryDFA;

std::vector<std::string> intersect(const DFA & automaton, const std::vector<std::string> & dictionary, size_t * visited = nullptr)
{
    DFA::Cursor cursor(automaton);
    std::vector<std::string> result;
    std::string target;
    auto it = dictionary.begin();
    while (it != dictionary.end())
    {
        if (visited)
            ++*visited;
        switch (cursor.next(*it, target))
        {
            case DFA::Cursor::Result::Match:
                result.push_back(*it++);
                break;
            case DFA::Cursor::Result::Seek:
                EXPECT_GT(target, *it);
                it = std::lower_bound(it + 1, dictionary.end(), target);
                break;
            case DFA::Cursor::Result::Exhausted:
                return result;
        }
    }
    return result;
}

void compareWithRE2(const std::string & pattern, const std::vector<std::string> & dictionary, const re2::RE2::Options & options = {})
{
    SCOPED_TRACE(pattern);
    re2::RE2 regexp(pattern, options);
    ASSERT_TRUE(regexp.ok());
    auto automaton = DFA::fromRegexp(regexp, 16 << 20);
    ASSERT_TRUE(automaton);
    std::vector<std::string> expected;
    DFA::Cursor cursor(*automaton);
    std::string target;
    for (const auto & token : dictionary)
    {
        const bool matches = re2::RE2::PartialMatch(token, regexp);
        if (matches)
            expected.push_back(token);
        EXPECT_EQ(cursor.next(token, target) == DFA::Cursor::Result::Match, matches) << token;
    }
    EXPECT_EQ(intersect(*automaton, dictionary), expected);
}

}

TEST(TextIndexDictionaryDFA, LiteralAndUnsignedByteOrder)
{
    std::vector<std::string> dictionary{"", "a", "aa", "ab", "b", std::string("a\0", 2), std::string("a\xff", 2), "\xff"};
    std::sort(dictionary.begin(), dictionary.end());
    for (const auto & literal : dictionary)
    {
        EXPECT_EQ(intersect(*DFA::literal(literal, false), dictionary), std::vector<std::string>{literal});
        std::vector<std::string> expected;
        std::copy_if(dictionary.begin(), dictionary.end(), std::back_inserter(expected),
            [&](const auto & token) { return token.starts_with(literal); });
        EXPECT_EQ(intersect(*DFA::literal(literal, true), dictionary), expected);
    }
}

TEST(TextIndexDictionaryDFA, RegexSemanticsAndSeekSoundness)
{
    std::set<std::string> words{"", "a", "ab", "abc", "bar", "foo", "foobar", "FOO", "food", "\nfoo\n", "é", "éclair", "Ж", "K", "k"};
    std::mt19937 random(123); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic seed for reproducible test failures
    const std::string alphabet = std::string("abfoxyz012 \n_") + '\0' + '\xff';
    for (size_t i = 0; i < 3000; ++i)
    {
        std::string word;
        size_t length = random() % 16;
        while (word.size() < length)
            word.push_back(alphabet[random() % alphabet.size()]);
        words.insert(std::move(word));
    }
    std::vector<std::string> dictionary(words.begin(), words.end());
    for (const auto * pattern : {"", "a", "^a", "a$", "^a$", "a.*b", "^(foo|bar)[a-z]*$", "^a*b$", "^a?b$",
             "^a{1,3}b$", "(?m)^foo$", "\\bfoo\\b", "\\Bfoo", "(?i)^foo", "(?i)^k$", "^[^a-z]*$", "^é.*$",
             "\\p{L}+", "^\\C*$", "^a\\x00.*$", "(?s)^.*$", "^$", "a^"})
        compareWithRE2(pattern, dictionary);

    re2::RE2::Options latin1;
    latin1.set_encoding(re2::RE2::Options::EncodingLatin1);
    compareWithRE2("^\xff.*$", dictionary, latin1);

    re2::RE2::Options like_options;
    like_options.set_dot_nl(true);
    compareWithRE2("^foo.*$", dictionary, like_options);
    like_options.set_case_sensitive(false);
    compareWithRE2("^foo.*$", dictionary, like_options);
    compareWithRE2("^k.*$", dictionary, like_options);
}

TEST(TextIndexDictionaryDFA, SkipsRejectedSubtrees)
{
    std::vector<std::string> dictionary;
    for (size_t i = 0; i < 10000; ++i)
        dictionary.push_back("a" + std::to_string(i));
    dictionary.insert(dictionary.end(), {"serviceaerror", "serviceberror", "servicezok", "zzz"});
    std::sort(dictionary.begin(), dictionary.end());
    re2::RE2 regexp("^service[a-b]error$");
    auto automaton = DFA::fromRegexp(regexp);
    ASSERT_TRUE(automaton);
    EXPECT_TRUE(automaton->canSkipPrefixes());
    size_t visited = 0;
    EXPECT_EQ(intersect(*automaton, dictionary, &visited), (std::vector<std::string>{"serviceaerror", "serviceberror"}));
    EXPECT_LT(visited, 20);
}

TEST(TextIndexDictionaryDFA, CyclicLanguageAndDeadStates)
{
    /// This DFA accepts a*b. State 2 is a non-accepting cycle and must be
    /// removed from seek targets even though it has outgoing transitions.
    DFA automaton({{false, {{'a', 'a', 0}, {'b', 'b', 1}, {'c', 'c', 2}}}, {true, {}}, {false, {{0, 255, 2}}}});
    std::vector<std::string> dictionary{"", "a", "aa", "aaa", "aaaaab", "ab", "ac", "b", "c", "cc"};
    EXPECT_EQ(intersect(automaton, dictionary), (std::vector<std::string>{"aaaaab", "ab", "b"}));
    DFA empty({{false, {{0, 255, 0}}}});
    EXPECT_TRUE(intersect(empty, dictionary).empty());
}

TEST(TextIndexDictionaryDFA, DeterminizationBudget)
{
    re2::RE2 regexp("^[ab]*a[ab]{15}$");
    EXPECT_FALSE(DFA::fromRegexp(regexp, 0));
    EXPECT_FALSE(DFA::fromRegexp(regexp, 1024));
    EXPECT_TRUE(DFA::fromRegexp(re2::RE2("^foo.*bar$")));
}

TEST(TextIndexDictionaryDFA, AcceptsInRangeIsExact)
{
    /// The languages use only `a`, `b`, `c` and have at most 4 states, so a range with bounds of length <= 3 that holds a match holds one of length <= 8.
    std::vector<std::string> strings{""};
    for (size_t i = 0; i < strings.size(); ++i)
    {
        if (strings[i].size() < 8)
        {
            for (char c : {'a', 'b', 'c'})
                strings.push_back(strings[i] + c);
        }
    }
    std::sort(strings.begin(), strings.end());
    std::vector<std::string> bounds;
    std::copy_if(strings.begin(), strings.end(), std::back_inserter(bounds), [](const auto & s) { return s.size() <= 3; });

    /// One cursor for all ranges, to check the reuse of states too.
    auto check = [&](const DFA & automaton, const auto & accepts)
    {
        DFA::Cursor cursor(automaton);
        std::vector<std::string> accepted;
        std::copy_if(strings.begin(), strings.end(), std::back_inserter(accepted), accepts);
        for (const auto & begin : bounds)
        {
            auto first_accepted = std::lower_bound(accepted.begin(), accepted.end(), begin);
            EXPECT_EQ(cursor.acceptsInRange(begin, std::nullopt), first_accepted != accepted.end()) << begin;
            for (const auto & end : bounds)
            {
                const bool expected = first_accepted != accepted.end() && *first_accepted < end;
                EXPECT_EQ(cursor.acceptsInRange(begin, end), expected) << "[" << begin << ", " << end << ")";
            }
        }
    };

    for (const char * pattern : {"^a*b$", "^ab?c$", "^(ab|ba)*$", "^[bc]+a$", "^c{2}$", "^[ab]c[abc]?$", "^(a|bc)+$", "^abc$", "^$",
                                 "^b[abc]*$", "^[abc]*cb$", "^a[abc]*c$"})
    {
        SCOPED_TRACE(pattern);
        re2::RE2 regexp(pattern);
        auto automaton = DFA::fromRegexp(regexp);
        ASSERT_TRUE(automaton);
        check(*automaton, [&](const auto & s) { return re2::RE2::PartialMatch(s, regexp); });
    }

    for (const std::string literal : {"", "b", "ab", "cab"})
    {
        SCOPED_TRACE(literal);
        check(*DFA::literal(literal, false), [&](const auto & s) { return s == literal; });
        check(*DFA::literal(literal, true), [&](const auto & s) { return s.starts_with(literal); });
    }

    /// Bytes compare as unsigned, as in the dictionary.
    auto high = DFA::literal("a\xff", true);
    DFA::Cursor high_cursor(*high);
    EXPECT_TRUE(high_cursor.acceptsInRange("a\xff", "b"));
    EXPECT_TRUE(high_cursor.acceptsInRange(std::string("a\0", 2), "b"));
    EXPECT_FALSE(high_cursor.acceptsInRange("a", "a\xff"));
    EXPECT_FALSE(high_cursor.acceptsInRange("a\xff\x01", "a\xff\x01"));

    DFA empty({{false, {{0, 255, 0}}}});
    DFA::Cursor empty_cursor(empty);
    EXPECT_FALSE(empty_cursor.acceptsInRange("", std::nullopt));
    EXPECT_FALSE(empty_cursor.acceptsInRange("", "b"));
}
