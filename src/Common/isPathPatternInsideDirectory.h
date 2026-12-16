#pragma once

#include <base/types.h>


namespace DB
{

/// Whether `path`, already normalized, stays inside `directory`, compared lexically as `fileOrSymlinkPathStartsWith`
/// does. A reader of a glob pattern (the `file` table function) expands its `{a,b}` groups and does not normalize
/// the result, so an alternative with a `..` component is refused instead of being resolved against a possible symlink.
bool isPathPatternInsideDirectory(const String & path, const String & directory);

/// Whether an object storage key pattern, appended to a prefix, addresses only keys under that prefix: it is relative
/// and has no `..` component. A key is literal for object storage, but a server or proxy in between may resolve `..`.
/// The object storage reader requests the keys of a single `{a,b}` group one by one, so its alternatives are checked
/// as well; any other glob is matched against the keys listed under the prefix.
bool isObjectKeyPatternRelative(const String & key);

}
