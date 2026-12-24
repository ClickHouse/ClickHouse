// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! Compare compact `Debug` renderings without relying on hash iteration order.

type Item<'a> = Vec<Part<'a>>;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Part<'a> {
    Text(&'a str),
    Entries(Vec<Item<'a>>),
    /// The report ended inside a collection, possibly in the middle of an entry.
    Incomplete(Vec<Item<'a>>, Item<'a>),
}

/// Sort whole entries inside braces, from the innermost collection out.
/// Keep map keys with their values and leave tuples, lists and quoted text in order.
fn parts(text: &str, cut: bool) -> Option<Item<'_>> {
    let mut item = Vec::new();
    let mut collections = Vec::new();
    let mut brackets = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices();
    while let Some((i, ch)) = chars.next() {
        match ch {
            '"' | '\'' => {
                while let Some((_, c)) = chars.next() {
                    if c == ch {
                        break;
                    }
                    if c == '\\' {
                        chars.next();
                    }
                }
            },
            '(' => brackets.push(')'),
            '[' => brackets.push(']'),
            // A derived struct prints "Name { field: value }". The saved
            // text can end at the opening brace, so look back at the name.
            '{' if follows_name(&text[..i]) => {
                brackets.push('}');
            },
            '{' => {
                // Bound nesting for comparisons of arbitrary Debug text.
                if collections.len() == 64 {
                    return None;
                }
                item.push(Part::Text(&text[start..i]));
                collections.push((item, Vec::new(), brackets.len()));
                item = Vec::new();
                start = i + 1;
            },
            ',' | '}'
                if collections.last().is_some_and(|(_, _, depth)| *depth == brackets.len()) =>
            {
                item.push(Part::Text(&text[start..i]));
                let (_, entries, _) = collections.last_mut()?;
                entries.push(item);
                start = i + 1;
                if ch == '}' {
                    let (outer, mut entries, _) = collections.pop()?;
                    entries.sort_unstable();
                    item = outer;
                    item.push(Part::Entries(entries));
                } else {
                    item = Vec::new();
                    if text[start..].starts_with(' ') {
                        start += 1;
                    }
                }
            },
            ')' | ']' | '}' => {
                let close = brackets.pop()?;
                if close != ch {
                    return None;
                }
            },
            _ => {},
        }
    }
    if !cut && (!collections.is_empty() || !brackets.is_empty()) {
        return None;
    }
    item.push(Part::Text(&text[start..]));
    while let Some((mut outer, mut entries, _)) = collections.pop() {
        entries.sort_unstable();
        outer.push(Part::Incomplete(entries, item));
        item = outer;
    }
    Some(item)
}

fn follows_name(prefix: &str) -> bool {
    prefix.strip_suffix(' ').is_some_and(|s| s.ends_with(|c: char| c.is_alphanumeric() || c == '_'))
}

/// All complete parts must match. Inside an unfinished collection, consume
/// each complete entry once and look for the last prefix among the remaining entries.
fn matches_prefix(shown: &[Part<'_>], full: &[Part<'_>]) -> bool {
    let (last, complete) = shown.split_last().unwrap();
    let Some(rest) = full.strip_prefix(complete) else { return false };
    match (last, rest.first()) {
        (Part::Text(prefix), Some(Part::Text(text))) => text.starts_with(prefix),
        (Part::Incomplete(entries, tail), Some(Part::Entries(all))) => {
            let mut wanted = entries.iter().peekable();
            let mut found_tail = false;
            for entry in all {
                if wanted.next_if_eq(&entry).is_none() && !found_tail {
                    found_tail = matches_prefix(tail, entry);
                }
            }
            wanted.next().is_none() && found_tail
        },
        _ => false,
    }
}

pub(super) fn reordered(stored: &str, debug: &str) -> bool {
    let prefix = stored.strip_suffix('…');
    let shown = prefix.unwrap_or(stored);
    let cut = prefix.is_some();
    if (cut && shown.chars().count() >= debug.chars().count())
        || (!cut && shown.len() != debug.len())
    {
        return false;
    }
    let (Some(saved), Some(full)) = (parts(shown, cut), parts(debug, false)) else { return false };
    if cut { matches_prefix(&saved, &full) } else { saved == full }
}
