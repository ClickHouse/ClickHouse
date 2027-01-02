#pragma once

#include <cstddef>
#include <cstdint>

/// C API of the `drain3` Rust crate: log template mining with the Drain algorithm.
///
/// A miner groups messages with the same number of tokens and similar text, and keeps one template for each group: its
/// tokens joined by single spaces, with a placeholder at every position where the messages differ.
///
/// A miner may be used from several threads only while none of them modifies it.
extern "C"
{

struct Drain3Miner;

/// `similarity_threshold` (0 to 1) is the share of the tokens that a message must have in common with a template.
/// `depth` (at least 3) is the depth of the prefix tree. Each of the `delimiters` (ASCII characters) separates tokens,
/// in addition to whitespace. `placeholder` is a non-empty UTF-8 string without whitespace.
/// Returns null if an argument is invalid.
Drain3Miner * drain3_create(
    double similarity_threshold,
    uint32_t depth,
    const uint8_t * delimiters,
    size_t delimiters_size,
    const uint8_t * placeholder,
    size_t placeholder_size);

void drain3_free(Drain3Miner * miner);

/// Adds the message to the most similar template, or creates a template from it. A template can be passed as a message.
/// Invalid UTF-8 is replaced with U+FFFD.
/// Returns the index of the template, or -1 on an internal error, after which the miner can only be freed. The indexes
/// start from 0, and a new template gets the next one. `template_changed` is set to 1 if the text of the template is new.
int64_t drain3_train(Drain3Miner * miner, const uint8_t * message, size_t size, uint8_t * template_changed);

/// The text is valid until the next `drain3_train` or `drain3_free`. Returns 0, or -1 if there is no such template.
int32_t drain3_get_template(const Drain3Miner * miner, uint64_t index, const uint8_t ** data, size_t * size);

} // extern "C"
