#include <gst/net/SendQueueConfig.h>

namespace GST {
namespace NET {

bool SendQueueConfig::valid() const noexcept {
    return max_queued_messages > 0 && max_queued_bytes > 0;
}

} // namespace NET
} // namespace GST
