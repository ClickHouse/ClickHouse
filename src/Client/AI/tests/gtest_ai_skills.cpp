#include <gtest/gtest.h>
#include "config.h"

#if USE_CLIENT_AI

#include <Client/AI/AISkills.h>
#include <Common/Exception.h>

using namespace DB;

namespace
{

AISkill parse(const String & text, const String & directory_name = "from-directory")
{
    return AISkills::parse(text, directory_name, "test");
}

/// The reason a text is not a skill, or an empty string if it is one.
String whyNotASkill(const String & text, const String & directory_name = "from-directory")
{
    try
    {
        parse(text, directory_name);
    }
    catch (const Exception & e)
    {
        return e.message();
    }
    return {};
}

}

TEST(AISkills, FrontmatterAndInstructions)
{
    const AISkill skill = parse("---\nname: weekly-report\ndescription: Write the report.\n---\n\n# The report\n\n1. Do it.\n");
    EXPECT_EQ(skill.name, "weekly-report");
    EXPECT_EQ(skill.description, "Write the report.");
    EXPECT_EQ(skill.instructions, "# The report\n\n1. Do it.");
    EXPECT_EQ(skill.origin, "test");
}

TEST(AISkills, NameDefaultsToTheDirectory)
{
    EXPECT_EQ(parse("---\ndescription: d\n---\nbody\n", "my-skill").name, "my-skill");
}

TEST(AISkills, ScalarStylesOfTheFrontmatter)
{
    /// Quoted values, with what a quote may hold.
    EXPECT_EQ(parse("---\ndescription: \"a: b # not a comment, \\\"quoted\\\"\"\n---\nbody").description, "a: b # not a comment, \"quoted\"");
    EXPECT_EQ(parse("---\ndescription: 'it''s here'  # a comment\n---\nbody").description, "it's here");

    /// A plain value ends at a comment, and goes on in the indented lines after it.
    EXPECT_EQ(parse("---\ndescription: one # a comment\n  two\n\tthree\n---\nbody").description, "one two three");

    /// Block scalars: the description is one line however it is written.
    EXPECT_EQ(parse("---\ndescription: >-\n  one\n  two\n\n  three\n---\nbody").description, "one two three");
    EXPECT_EQ(parse("---\ndescription: |\n  one\n  two\n---\nbody").description, "one two");

    /// The line breaks of Windows, and a byte order mark.
    EXPECT_EQ(parse("\xEF\xBB\xBF---\r\nname: a\r\ndescription: d\r\n---\r\nbody\r\n").description, "d");
}

TEST(AISkills, KeysOfOtherToolsAreSkipped)
{
    const AISkill skill = parse(
        "---\n"
        "# A comment.\n"
        "allowed-tools: Read, Grep\n"
        "metadata:\n"
        "  author: somebody\n"
        "  tags:\n"
        "    - one\n"
        "    - description: not this one\n"
        "description: The one.\n"
        "license: MIT\n"
        "---\n"
        "body\n");
    EXPECT_EQ(skill.description, "The one.");
    EXPECT_EQ(skill.name, "from-directory");
}

TEST(AISkills, InstructionsKeepTheirText)
{
    /// Only the empty lines around the instructions go: a `---` line inside them is a rule of
    /// Markdown, and the indentation of the first line is a part of it.
    const AISkill skill = parse("---\ndescription: d\n---\n\n\n    code\n\n---\n\ntext\n\n\n");
    EXPECT_EQ(skill.instructions, "    code\n\n---\n\ntext");
}

TEST(AISkills, WhatIsNotASkill)
{
    EXPECT_NE(whyNotASkill("# No frontmatter\n").find("does not start with a frontmatter block"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: d\nbody\n").find("is not `key: value`"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: d\n").find("is not closed"), String::npos);
    EXPECT_NE(whyNotASkill("---\nname: a\n---\nbody\n").find("has no `description`"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription:\n---\nbody\n").find("has no `description`"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: d\n---\n\n  \n").find("no instructions"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: d\ndescription: e\n---\nbody\n").find("twice"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: \"d\n---\nbody\n").find("does not end on its line"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: d\n---\nbody \xFF\n").find("not valid UTF-8"), String::npos);

    /// The limits.
    EXPECT_NE(whyNotASkill("---\ndescription: " + String(AISkills::max_description_bytes + 1, 'd') + "\n---\nbody\n").find("the limit is"), String::npos);
    EXPECT_EQ(whyNotASkill("---\ndescription: " + String(AISkills::max_description_bytes, 'd') + "\n---\nbody\n"), "");
    EXPECT_NE(whyNotASkill("---\ndescription: d\n---\n" + String(AISkills::max_instructions_bytes + 1, 'i') + "\n").find("the limit is"), String::npos);
    EXPECT_EQ(whyNotASkill("---\ndescription: d\n---\n" + String(AISkills::max_instructions_bytes, 'i') + "\n"), "");
}

TEST(AISkills, Names)
{
    for (const auto * name : {"a", "web-app", "report2", "a-b-c", "0"})
        EXPECT_EQ(whyNotASkill("---\ndescription: d\n---\nbody\n", name), "") << name;

    for (const auto * name : {"", "Web-App", "web_app", "-a", "a-", "a--b", "a b", "a/b", "привет"})
        EXPECT_NE(whyNotASkill("---\ndescription: d\n---\nbody\n", name).find("is not a name of a skill"), String::npos) << name;

    EXPECT_NE(whyNotASkill("---\nname: Not A Name\ndescription: d\n---\nbody\n").find("is not a name of a skill"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: d\n---\nbody\n", String(AISkills::max_name_bytes + 1, 'a')).find("is not a name of a skill"), String::npos);
}

TEST(AISkills, BuiltinSkillsAreSkills)
{
    /// Every `SKILL.md` of `src/Client/AI/skills` is embedded into the binary, and is parsed when
    /// the agent starts: one that is not a skill would take the agent away from every user.
    const AISkills skills = AISkills::builtin();
    ASSERT_FALSE(skills.empty());

    const AISkill * web_app = skills.find("web-app");
    ASSERT_NE(web_app, nullptr);
    EXPECT_EQ(web_app->origin, "built-in");
    EXPECT_NE(web_app->instructions.find("CREATE HANDLER"), String::npos);

    EXPECT_EQ(skills.find("web"), nullptr);
    EXPECT_NE(skills.describe().find("- web-app: "), String::npos);
}

TEST(AISkills, SkillOfTheSameNameIsReplaced)
{
    AISkills skills;
    skills.add(parse("---\ndescription: second\n---\nbody\n", "b"));
    skills.add(parse("---\ndescription: first\n---\nbody\n", "a"));
    skills.add(parse("---\ndescription: replaced\n---\nother\n", "b"));

    EXPECT_EQ(skills.describe(), "- a: first\n- b: replaced");
    EXPECT_EQ(skills.find("b")->instructions, "other");
}

#endif
