#pragma once

#include <cstddef>

namespace GST {
namespace NET {

struct SendQueueConfig {
    std::size_t max_queued_messages{4096};
    std::size_t max_queued_bytes{64 * 1024 * 1024};

    bool valid() const noexcept;
};

} // namespace NET
} // namespace GST
