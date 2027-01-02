#include <gtest/gtest.h>
#include "config.h"

#if USE_CLIENT_AI

#include <Client/AI/AISkills.h>
#include <Common/Exception.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>

#include <chrono>
#include <filesystem>

using namespace DB;

namespace
{

AISkill parse(const String & text, const String & directory_name = "from-directory")
{
    return AISkills::parse(text, directory_name, "test");
}

/// A directory of skills for a test, removed with it.
struct SkillsDirectory
{
    std::filesystem::path path;

    explicit SkillsDirectory(const String & name)
        : path(std::filesystem::temp_directory_path()
            / ("gtest_ai_skills_" + name + "_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count())))
    {
        std::filesystem::remove_all(path);
        std::filesystem::create_directories(path);
    }

    ~SkillsDirectory() { std::filesystem::remove_all(path); }

    void write(const String & relative_path, const String & text) const
    {
        const auto file = path / relative_path;
        std::filesystem::create_directories(file.parent_path());
        WriteBufferFromFile out(file.string());
        writeString(text, out);
        out.finalize();
    }
};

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

    /// A quoted value goes on to its closing quote, over the lines in between: a line break is a
    /// space, an empty line is a line break, and a backslash at the end of a line takes the line
    /// break away. A skill written for another tool can have its description this way.
    EXPECT_EQ(
        parse("---\nname: a\ndescription: \"Write the weekly report.\n  Use this when the user asks for weekly numbers.\"\n---\nbody")
            .description,
        "Write the weekly report. Use this when the user asks for weekly numbers.");
    EXPECT_EQ(parse("---\ndescription: 'one\n  it''s two\n\n  three'   # a comment\nname: a\n---\nbody").description, "one it's two three");
    EXPECT_EQ(parse("---\ndescription: \"one\ntwo: not a key\n# not a comment\"\n---\nbody").description, "one two: not a key # not a comment");
    EXPECT_EQ(parse("---\ndescription: \"one \\\n  two, and a backslash \\\\\n  three\"\n---\nbody").description, "one two, and a backslash \\ three");

    /// The escape sequences of double quotes.
    EXPECT_EQ(
        parse("---\ndescription: \"a\\tb\\/c\\ d \\x41\\u00e9\\U0001F600 \\\\ \\\"q\\\"\"\n---\nbody").description,
        "a b/c d A\xC3\xA9\xF0\x9F\x98\x80 \\ \"q\"");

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
    EXPECT_NE(whyNotASkill("---\ndescription: \"d\n---\nbody\n").find("the quoted value of `description` in the frontmatter is not closed"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: 'd\nname: a\n---\nbody\n").find("is not closed"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: \"d\" and more\n---\nbody\n").find("text after the closing quote"), String::npos);
    EXPECT_NE(whyNotASkill("---\ndescription: \"a \\q b\"\n---\nbody\n").find("the escape sequence `\\q`"), String::npos);
    for (const auto * escape : {"\\x4", "\\xZZ", "\\u12", "\\uD800", "\\U00110000", "\\x00"})
        EXPECT_NE(whyNotASkill(String("---\ndescription: \"a ") + escape + "\"\n---\nbody\n").find("is not one of a character"), String::npos) << escape;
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

TEST(AISkills, SkillsOfADirectory)
{
    SkillsDirectory directory("directory");
    directory.write("weekly-report/SKILL.md", "---\ndescription: The report of the week.\n---\nDo it.\n");
    /// A skill of the user with the name of a built-in one is used in its place.
    directory.write("web-app/SKILL.md", "---\ndescription: In place of the built-in one.\n---\nThe instructions of the user.\n");
    /// What is not a directory with a `SKILL.md` file is not looked at.
    directory.write("README.md", "Not a skill.\n");
    directory.write("notes/other.md", "Not a skill either.\n");
    directory.write(".hidden/SKILL.md", "Not looked at.\n");

    AISkills skills = AISkills::builtin();
    const size_t builtin_skills = skills.all().size();
    skills.addFromDirectory(directory.path);

    EXPECT_EQ(skills.all().size(), builtin_skills + 1);
    EXPECT_EQ(skills.find("weekly-report")->origin, (directory.path / "weekly-report" / "SKILL.md").string());
    EXPECT_EQ(skills.find("web-app")->description, "In place of the built-in one.");
    EXPECT_EQ(skills.find("web-app")->instructions, "The instructions of the user.");
    EXPECT_EQ(skills.find("web-app")->origin, (directory.path / "web-app" / "SKILL.md").string());

    /// A directory that is not there has no skills.
    AISkills none;
    none.addFromDirectory(directory.path / "no-such-directory");
    EXPECT_TRUE(none.empty());
}

TEST(AISkills, FileOfADirectoryThatIsNotASkill)
{
    SkillsDirectory directory("broken");
    directory.write("good/SKILL.md", "---\ndescription: d\n---\nbody\n");
    directory.write("broken/SKILL.md", "---\nname: broken\n---\nbody\n");

    /// The error names the file: a skill that is left out without a word is one the user keeps waiting for.
    AISkills skills;
    try
    {
        skills.addFromDirectory(directory.path);
        FAIL() << "a file without a description was loaded";
    }
    catch (const Exception & e)
    {
        EXPECT_NE(e.message().find((directory.path / "broken" / "SKILL.md").string()), String::npos) << e.message();
        EXPECT_NE(e.message().find("has no `description`"), String::npos) << e.message();
    }
}

TEST(AISkills, TwoSkillsOfADirectoryWithOneName)
{
    SkillsDirectory directory("duplicate");
    directory.write("one/SKILL.md", "---\nname: same\ndescription: d\n---\nbody\n");
    directory.write("two/SKILL.md", "---\nname: same\ndescription: d\n---\nbody\n");

    AISkills skills;
    try
    {
        skills.addFromDirectory(directory.path);
        FAIL() << "two skills of one name were loaded";
    }
    catch (const Exception & e)
    {
        EXPECT_NE(e.message().find("are both named `same`"), String::npos) << e.message();
    }
}

#endif
