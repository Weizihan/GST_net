#pragma once

#include <gst/event_loop/EventLoop.h>

#include <memory>

namespace GST {
namespace NET {
namespace detail {

class EventLoopRuntime {
public:
    static std::shared_ptr<EventLoopRuntime> create(const BASE::EventLoopConfig& config);

    ~EventLoopRuntime();

    BASE::EventLoop& loop();
    bool wait();
    void stop();

private:
    EventLoopRuntime();

    BASE::EventLoop _loop;
};

} // namespace detail
} // namespace NET
} // namespace GST
