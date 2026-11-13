#include <gst/net/SendResult.h>

namespace GST {
namespace NET {

bool SendResult::accepted() const noexcept {
    return code == SendCode::accepted;
}

} // namespace NET
} // namespace GST
