#pragma once

#include <string>

namespace GST {
namespace NET {

enum class CloseCode {
    peer_closed,
    io_error,
    protocol_error,
    codec_error,
    callback_error,
    application_closed,
    local_closed,
    server_stopping
};

struct CloseInfo {
    CloseCode code{CloseCode::peer_closed};
    int error_code{0};
    std::string error_msg;
};

} // namespace NET
} // namespace GST
