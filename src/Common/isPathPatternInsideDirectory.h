#pragma once

#include <base/types.h>


namespace DB
{

/// Whether `path`, already normalized, stays inside `directory`, compared lexically as `fileOrSymlinkPathStartsWith`
/// does. A reader of a glob pattern (the `file` table function) expands its `{a,b}` groups and does not normalize
/// the result, so an alternative with a `..` component is refused instead of being resolved against a possible symlink.
bool isPathPatternInsideDirectory(const String & path, const String & directory);

}
