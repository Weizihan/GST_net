#include "EventLoopRuntime.h"

namespace GST {
namespace NET {
namespace detail {
std::shared_ptr<EventLoopRuntime> EventLoopRuntime::create(const BASE::EventLoopConfig& config) {
    auto runtime = std::shared_ptr<EventLoopRuntime>(new EventLoopRuntime());
    if (!runtime->_loop.start(config)) {
        return nullptr;
    }
    return runtime;
}

EventLoopRuntime::EventLoopRuntime() = default;

EventLoopRuntime::~EventLoopRuntime() {
    stop();
    _loop.run();
}

BASE::EventLoop& EventLoopRuntime::loop() {
    return _loop;
}

bool EventLoopRuntime::wait() {
    return _loop.run();
}

void EventLoopRuntime::stop() {
    _loop.stop();
}

} // namespace detail
} // namespace NET
} // namespace GST
