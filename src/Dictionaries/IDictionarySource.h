#pragma once

#include <Columns/IColumn_fwd.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/BlockIO.h>

#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class IDictionarySource;
using DictionarySourcePtr = std::shared_ptr<IDictionarySource>;

/** Data-provider interface for external dictionaries,
*    abstracts out the data source (file, MySQL, ClickHouse, external program, network request et cetera)
*    from the presentation and memory layout (the dictionary itself).
*/
class IDictionarySource
{
public:

    /// Returns a pipe with all the data available from this source.
    virtual BlockIO loadAll() = 0;

    /// Whether `loadAll` returns every key that `loadKeys` can find. This is not known for a source that passes
    /// the requested keys to an external program or service, so such a source returns false.
    [[nodiscard]] virtual bool isLoadAllComplete() const { return true; }

    /// Returns a pipe with updated data available from this source.
    virtual BlockIO loadUpdatedAll() = 0;

    /** Indicates whether this source supports "random access" loading of data
      *  loadId and loadIds can only be used if this function returns true.
      */
    [[nodiscard]] virtual bool supportsSelectiveLoad() const = 0;

    /** Returns an input stream with the data for a collection of identifiers.
      * It must be guaranteed, that 'ids' array will live at least until all data will be read from returned stream.
      */
    virtual BlockIO loadIds(const VectorWithMemoryTracking<UInt64> & ids) = 0;

    /** Returns an input stream with the data for a collection of composite keys.
      * `requested_rows` contains indices of all rows containing unique keys.
      * It must be guaranteed, that 'requested_rows' array will live at least until all data will be read from returned stream.
      */
    virtual BlockIO loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows) = 0;

    /// indicates whether the source has been modified since last load* operation
    [[nodiscard]] virtual bool isModified() const = 0;

    /// Returns true if update field is defined
    [[nodiscard]] virtual bool hasUpdateField() const = 0;

    [[nodiscard]] virtual DictionarySourcePtr clone() const = 0;

    /// returns an informal string describing the source
    [[nodiscard]] virtual std::string toString() const = 0;

    virtual ~IDictionarySource() = default;
};

}
