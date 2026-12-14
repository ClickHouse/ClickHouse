#pragma once

#include <Core/Block.h>
#include <Interpreters/Context_fwd.h>

#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace DB
{

class WriteBufferFromFileDescriptor;

/** Renders real-time previews of the query result (see the `query_result_previews` setting) in
  * the terminal, below the progress bar line, redrawing the table in place with muted colors.
  * Follows the anchor discipline of `ProgressTable`: every frame starts from the progress bar
  * line, paints downwards, clears the rest of the screen and moves the cursor back up, so the
  * terminal never scrolls.
  *
  * Public methods that take `std::unique_lock<std::mutex> &` expect the caller to hold the lock
  * of the tty output buffer (see `ClientBase::tty_mutex`); the internal state has its own mutex.
  */
class QueryResultPreviewDisplay
{
public:
    QueryResultPreviewDisplay(int in_fd_, int err_fd_) : in_fd(in_fd_), err_fd(err_fd_) {}

    /// Renders the preview block into text lines (using the `PrettyCompactNoEscapes` format),
    /// cutting it to fit the terminal. The block fully replaces the previous preview.
    /// If the result of the query is going to be drawn by the `Chart` format (`as_chart`), the
    /// preview is a chart as well, drawn by that format out of the intermediate result, so the
    /// chart is redrawn while the query runs.
    /// Returns false when this frame cannot be rendered under the current terminal geometry; the
    /// stored preview is then left untouched, and the caller must clear it (see
    /// `clearPreviewOutput` and `resetPreview`), because the previous frame no longer represents
    /// the current intermediate result.
    [[nodiscard]] bool setPreview(const Block & block, ContextPtr context, bool as_chart);

    /// Paints the current preview below the cursor line and returns the cursor.
    void writePreview(WriteBufferFromFileDescriptor & message, std::unique_lock<std::mutex> &);

    /// Whether the current preview is on the screen as it was painted: nothing has replaced it,
    /// nothing has been painted over it, and the terminal has the same size. Such a preview needs
    /// no repaint. Erasing the band of the terminal and painting the same frame again is seen as
    /// flicker, the more so the larger the frame is, and the frame of a chart is large.
    [[nodiscard]] bool isOnScreen() const;

    /// Erases the preview from the screen (a no-op when nothing is painted).
    void clearPreviewOutput(WriteBufferFromFileDescriptor & message, std::unique_lock<std::mutex> &);

    /// Records that another painter of the same band of the terminal (the progress table) has
    /// overpainted the preview, so it is no longer on the screen and must not be erased again.
    void markOverpainted();

    /// Forgets the preview at the start of the next query.
    void resetPreview();

private:
    mutable std::mutex mutex;

    /// Erases the painted preview from the screen; expects `mutex` to be held.
    void clearPaintedLines(WriteBufferFromFileDescriptor & message);

    std::vector<std::string> lines;
    size_t painted_lines = 0;
    /// Whether what is painted is `lines`, and the size of the terminal it was painted for.
    bool painted_is_current = false;
    std::pair<uint16_t, uint16_t> painted_terminal_size;

    const int in_fd;
    const int err_fd;
};

}
