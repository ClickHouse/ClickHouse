#pragma once

#include <Parsers/ASTSampleRatio.h>
#include <Parsers/IAST.h>

#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/Settings.h>

namespace DB
{

class ReadBuffer;
class WriteBuffer;

/** Modifiers that can be used for table, table function and subquery in JOIN TREE.
  *
  * Example: SELECT * FROM test_table SAMPLE 0.1 OFFSET 0.1 FINAL
  */
class TableExpressionModifiers
{
public:
    using Rational = ASTSampleRatio::Rational;

    TableExpressionModifiers() = default;
    TableExpressionModifiers(bool has_final_,
        std::optional<Rational> sample_size_ratio_,
        std::optional<Rational> sample_offset_ratio_,
        std::optional<StreamSettings> stream_settings_ = {})
        : has_final(has_final_)
        , sample_size_ratio(sample_size_ratio_)
        , sample_offset_ratio(sample_offset_ratio_)
        , stream_settings(std::move(stream_settings_))
    {}

    /// Returns true if final is specified, false otherwise
    [[nodiscard]] bool hasFinal() const
    {
        return has_final;
    }

    /// Set has final value
    void setHasFinal(bool value)
    {
        has_final = value;
    }

    /// Returns true if sample size ratio is specified, false otherwise
    [[nodiscard]] bool hasSampleSizeRatio() const
    {
        return sample_size_ratio.has_value();
    }

    /// Get sample size ratio
    [[nodiscard]] std::optional<Rational> getSampleSizeRatio() const
    {
        return sample_size_ratio;
    }

    /// Returns true if sample offset ratio is specified, false otherwise
    [[nodiscard]] bool hasSampleOffsetRatio() const
    {
        return sample_offset_ratio.has_value();
    }

    /// Get sample offset ratio
    [[nodiscard]] std::optional<Rational> getSampleOffsetRatio() const
    {
        return sample_offset_ratio;
    }

    /// Returns true if STREAM modifier is specified
    [[nodiscard]] bool hasStream() const
    {
        return stream_settings.has_value();
    }

    /// Get stream settings
    [[nodiscard]] const std::optional<StreamSettings> & getStreamSettings() const
    {
        return stream_settings;
    }

    /// The text of the `additional_table_filters` entry that only the alias of the table expression selects, or empty.
    /// It does not apply the filter. It makes two reads of a table different when unique table aliases hide that their filters differ.
    [[nodiscard]] const String & getFilterSelectedByAlias() const
    {
        return filter_selected_by_alias;
    }

    void setFilterSelectedByAlias(String value)
    {
        filter_selected_by_alias = std::move(value);
    }

    /// Dump into buffer
    void dump(WriteBuffer & buffer) const;

    /// Update tree hash
    void updateTreeHash(SipHash & hash_state) const;

    /// Format for error message
    [[nodiscard]] String formatForErrorMessage() const;

private:
    bool has_final = false;
    std::optional<Rational> sample_size_ratio;
    std::optional<Rational> sample_offset_ratio;
    std::optional<StreamSettings> stream_settings;
    String filter_selected_by_alias;
};

void serializeRational(TableExpressionModifiers::Rational val, WriteBuffer & out);
TableExpressionModifiers::Rational deserializeRational(ReadBuffer & in);

inline bool operator==(const TableExpressionModifiers & lhs, const TableExpressionModifiers & rhs)
{
    return lhs.hasFinal() == rhs.hasFinal()
        && lhs.getSampleSizeRatio() == rhs.getSampleSizeRatio()
        && lhs.getSampleOffsetRatio() == rhs.getSampleOffsetRatio()
        && lhs.getStreamSettings() == rhs.getStreamSettings()
        && lhs.getFilterSelectedByAlias() == rhs.getFilterSelectedByAlias();
}

inline bool operator!=(const TableExpressionModifiers & lhs, const TableExpressionModifiers & rhs)
{
    return !(lhs == rhs);
}

}
