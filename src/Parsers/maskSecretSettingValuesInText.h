#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <string_view>


namespace DB
{

/** A statement that fails to parse has no AST, so the masking of secret settings, which works on the AST,
  * cannot run on it. Yet its text is logged and put into the syntax error message, together with whatever
  * credentials it holds.
  *
  * The functions here find the string literals that are the values of secret settings directly in the
  * text, with the lexer, which does not need the text to be a valid statement:
  *   SETTINGS catalog_credential = 'secret'     -- the value of a secret setting
  *   SETTINGS catalog_credential 'secret'       -- the same with the `=` missing: this is what fails to parse
  *   SETTINGS catalog_credential = 'secret      -- a literal that is never closed runs up to the end of the text
  *
  * Which settings are secret is decided by `renderSecretChangeValue`, the same function that masks the
  * settings of a statement that did parse, so the two cannot disagree. Only settings are covered: the
  * positional arguments of an engine or a table function, and `IDENTIFIED BY`, need the parsed statement.
  */

/// The string literal `[begin, end)` of the text is the value of a secret setting, and `replacement` is the
/// SQL text that stands for it in a log or an error message.
struct SecretSettingValue
{
    const char * begin;
    const char * end;
    String replacement;
};

/// In the order of appearance in the text.
using SecretSettingValues = VectorWithMemoryTracking<SecretSettingValue>;

/// Finds the values of secret settings in `[begin, end)`.
SecretSettingValues findSecretSettingValues(const char * begin, const char * end);

/// The part `[from, to)` of the text that `secrets` were found in, with the values replaced. A value that
/// is only partly inside the part is replaced as a whole, so that no piece of it is left.
String getTextWithSecretSettingValuesMasked(const char * from, const char * to, const SecretSettingValues & secrets);

/// The whole text with the values of secret settings replaced.
String maskSecretSettingValues(std::string_view text);

}
