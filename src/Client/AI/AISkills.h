#pragma once

#include <filesystem>
#include <string_view>
#include <vector>
#include <base/types.h>

namespace DB
{

/// A skill of the AI agent of the client: the instructions for one kind of task, written for the
/// model. The model always sees the name and the description of every skill, and reads the
/// instructions of one only when the task at hand is what the description says (the `use_skill`
/// tool), so a skill costs nothing in the conversations that do not need it.
///
/// A skill is a text file named `SKILL.md`, in a directory named after the skill. It starts with
/// a frontmatter block, the way the skills of Claude do, and the rest of it is the instructions:
///
///     ---
///     name: web-app
///     description: What the skill is for and when to use it.
///     ---
///
///     The instructions, in Markdown.
struct AISkill
{
    /// Lowercase letters, digits and hyphens: what the model names the skill by.
    String name;

    /// What the skill is for and when to use it, in one line. This is what the model chooses by.
    String description;

    /// The text after the frontmatter.
    String instructions;

    /// Where the skill comes from, for the user to read: `built-in`, or the path of its file.
    String origin;
};

/// The skills that the AI agent of the client can use.
///
/// They come from two places. The built-in ones are the files of `src/Client/AI/skills` in the
/// source tree, which are embedded into the binary as they are: a skill is added there by adding
/// a directory, with no code to write. The ones of the user are the files of a directory on
/// the machine of the client, `skills` in its configuration directory by default (see
/// `defaultUserDirectory`). A skill of the user replaces the built-in one of the same name.
class AISkills
{
public:
    /// The name of a skill is at most this long, as its description is. Both are shown to the
    /// model in every request.
    static constexpr size_t max_name_bytes = 64;
    static constexpr size_t max_description_bytes = 1024;

    /// The instructions come back to the model as the result of a tool, and a result that is
    /// larger than this is cut (see `AIAgent::max_tool_result_bytes`). Instructions that are cut
    /// are worse than none, so a skill that is larger is not loaded.
    static constexpr size_t max_instructions_bytes = 32 * 1024;

    /// The name of the file of a skill in its directory.
    static constexpr std::string_view file_name = "SKILL.md";

    /// The skills embedded into the binary.
    static AISkills builtin();

    /// Where the skills of the user are looked for when the client configuration does not say
    /// (`ai.skills_path`): `skills` in the configuration directory of the client, which is
    /// `~/.config/clickhouse`, or `$XDG_CONFIG_HOME/clickhouse`. Empty when there is no home directory.
    static std::filesystem::path defaultUserDirectory();

    /// Adds the skills of a directory: every `<directory>/<name>/SKILL.md`. Anything else in the
    /// directory is not looked at, and a directory that does not exist has no skills. A file that
    /// is not a skill - no frontmatter, no description, a name that is not one - is an error
    /// that names the file: a skill that is left out without a word is one the user keeps waiting for.
    void addFromDirectory(const std::filesystem::path & directory);

    /// Parses the text of a `SKILL.md` file. `directory_name` is the name of the skill when the
    /// frontmatter does not give one. Throws if the text is not a skill.
    static AISkill parse(std::string_view text, const String & directory_name, const String & origin);

    /// Adds a skill, in place of the one of the same name if there is one.
    void add(AISkill skill);

    [[nodiscard]] const AISkill * find(std::string_view name) const;

    /// Ordered by name.
    [[nodiscard]] const std::vector<AISkill> & all() const { return skills; }
    [[nodiscard]] bool empty() const { return skills.empty(); }

    /// The names and the descriptions, one skill per line, for the model.
    [[nodiscard]] String describe() const;

private:
    std::vector<AISkill> skills;
};

}
