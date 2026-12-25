#pragma once

#include <cstddef>
#include <string>

namespace GST {
namespace NET {

enum class SendCode {
    accepted,
    connection_closed,
    connection_stopping,
    message_too_large,
    queue_full,
    encode_failed
};

struct SendResult {
    SendCode code{SendCode::accepted};
    std::string err_msg;
    std::size_t frame_bytes{0};

    bool accepted() const noexcept;
};

} // namespace NET
} // namespace GST
