#pragma once

#include <Core/Field.h>
#include <base/types.h>

#include <string_view>


namespace DB
{
class ReadBuffer;
class WriteBuffer;

/** A comma-separated list of column names, such as: a, n.x, `c,ol`, 'd'. See `parseColumnNameList` for the grammar.
  *
  * Holds the string exactly as it was written, which is what `system.settings` and `SHOW CREATE TABLE` show, but checks
  * it on every assignment, so that a value that is not such a list cannot be set at all: `SET`, a `SETTINGS` clause,
  * a settings profile or the table settings reject it, instead of the code that uses the list failing later. That code
  * gets the names with `parseColumnNameList(value)`. The empty string, the default, is an empty list.
  *
  * The check calls into the parser, so it is in the .cpp file, like in `SettingFieldASTFunction`.
  */
struct SettingFieldColumnNameList final
{
    String value;
    bool changed = false;
    using ValueType = String;

    SettingFieldColumnNameList() = default;
    explicit SettingFieldColumnNameList(std::string_view str);
    explicit SettingFieldColumnNameList(const String & str) : SettingFieldColumnNameList(std::string_view{str}) {}
    explicit SettingFieldColumnNameList(String && str);
    explicit SettingFieldColumnNameList(const char * str) : SettingFieldColumnNameList(std::string_view{str}) {}
    explicit SettingFieldColumnNameList(const Field & f) : SettingFieldColumnNameList(f.safeGet<String>()) {}
    SettingFieldColumnNameList(const SettingFieldColumnNameList &) = default;
    SettingFieldColumnNameList & operator=(const SettingFieldColumnNameList &) = default;

    SettingFieldColumnNameList & operator=(std::string_view str);
    SettingFieldColumnNameList & operator=(const String & str) { return *this = std::string_view{str}; }
    SettingFieldColumnNameList & operator=(String && str);
    SettingFieldColumnNameList & operator=(const char * str) { return *this = std::string_view{str}; }
    SettingFieldColumnNameList & operator=(const Field & f) { return *this = f.safeGet<String>(); }

    [[nodiscard]] bool isChanged() const { return changed; }
    void setChanged(bool changed_) { changed = changed_; }

    operator const String &() const { return value; } /// NOLINT
    explicit operator Field() const { return value; }

    [[nodiscard]] String toString() const { return value; }
    void parseFromString(const String & str) { *this = str; }

    void writeBinary(WriteBuffer & out) const;
    void readBinary(ReadBuffer & in);

private:
    /// Throws CANNOT_PARSE_TEXT if `str` is not a list of column names. Called before `value` is changed, so that
    /// a rejected assignment leaves the previous value.
    static void validate(std::string_view str);
};

}
