#include <Analyzer/TableExpressionModifiers.h>

#include <Common/SipHash.h>

#include <Core/Streaming/CursorTree.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

namespace DB
{

void TableExpressionModifiers::dump(WriteBuffer & buffer) const
{
    buffer << "final: " << has_final;

    if (sample_size_ratio)
        buffer << ", sample_size: " << ASTSampleRatio::toString(*sample_size_ratio);

    if (sample_offset_ratio)
        buffer << ", sample_offset: " << ASTSampleRatio::toString(*sample_offset_ratio);

    if (stream_settings)
        buffer << ", stream";

    if (!filter_selected_by_alias.empty())
        buffer << ", filter_selected_by_alias: " << filter_selected_by_alias;
}

void TableExpressionModifiers::updateTreeHash(SipHash & hash_state) const
{
    hash_state.update(has_final);
    hash_state.update(sample_size_ratio.has_value());
    hash_state.update(sample_offset_ratio.has_value());
    hash_state.update(stream_settings.has_value());

    if (sample_size_ratio.has_value())
    {
        hash_state.update(sample_size_ratio->numerator);
        hash_state.update(sample_size_ratio->denominator);
    }

    if (sample_offset_ratio.has_value())
    {
        hash_state.update(sample_offset_ratio->numerator);
        hash_state.update(sample_offset_ratio->denominator);
    }

    if (stream_settings.has_value())
    {
        hash_state.update(stream_settings->subscribe_for_updates);
        hash_state.update(stream_settings->unordered);
        hash_state.update(stream_settings->tail);

        if (stream_settings->cursor)
        {
            for (const auto & entry : cursorTreeToMap(stream_settings->cursor))
            {
                const auto & tuple = entry.safeGet<Tuple>();
                hash_state.update(tuple.at(0).safeGet<String>());
                hash_state.update(tuple.at(1).safeGet<Int64>());
            }
        }

        if (stream_settings->time)
        {
            hash_state.update(stream_settings->time->proctime);
            hash_state.update(stream_settings->time->event_time_column);
            hash_state.update(stream_settings->time->idle_timeout.has_value());
            if (stream_settings->time->idle_timeout)
                hash_state.update(stream_settings->time->idle_timeout->count());
            if (stream_settings->time->watermark_expression)
                stream_settings->time->watermark_expression->updateTreeHash(hash_state, /*ignore_aliases=*/false);
        }

        if (stream_settings->window)
        {
            hash_state.update(stream_settings->window->size_kind.toBinary());
            hash_state.update(stream_settings->window->size);
            hash_state.update(stream_settings->window->slide_kind.toBinary());
            hash_state.update(stream_settings->window->slide);
        }
    }

    /// The hash is a part of names in the blocks that servers exchange, so it changes only if there is a filter.
    if (!filter_selected_by_alias.empty())
    {
        hash_state.update(filter_selected_by_alias.size());
        hash_state.update(filter_selected_by_alias);
    }
}

void serializeRational(TableExpressionModifiers::Rational val, WriteBuffer & out)
{
    writeIntBinary(val.numerator, out);
    writeIntBinary(val.denominator, out);
}

TableExpressionModifiers::Rational deserializeRational(ReadBuffer & in)
{
    TableExpressionModifiers::Rational val;
    readIntBinary(val.numerator, in);
    readIntBinary(val.denominator, in);
    return val;
}

String TableExpressionModifiers::formatForErrorMessage() const
{
    WriteBufferFromOwnString buffer;
    if (has_final)
        buffer << "FINAL";

    if (sample_size_ratio)
    {
        if (has_final)
            buffer << ' ';
        buffer << "SAMPLE " << ASTSampleRatio::toString(*sample_size_ratio);
    }

    if (sample_offset_ratio)
    {
        if (has_final || sample_size_ratio)
            buffer << ' ';
        buffer << "OFFSET " << ASTSampleRatio::toString(*sample_offset_ratio);
    }

    if (stream_settings)
    {
        if (has_final || sample_size_ratio || sample_offset_ratio)
            buffer << ' ';
        buffer << "STREAM";
    }

    return buffer.str();
}

}
