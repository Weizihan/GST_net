#pragma once

#include "EventLoop.h"

#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>

namespace GST {
namespace NET {
namespace detail {

class EventLoopRuntime {
public:
    static std::shared_ptr<EventLoopRuntime> acquire(
        const BASE::EventLoopConfig& config,
        bool require_config_match = false
    );

    ~EventLoopRuntime();

    BASE::EventLoop& loop();
    bool start();
    bool wait();
    void stop(BASE::ShutdownMode mode = BASE::ShutdownMode::Soft);

private:
    EventLoopRuntime();

    bool init(const BASE::EventLoopConfig& config);
    bool available() const;
    bool matches(const BASE::EventLoopConfig& config) const;

    BASE::EventLoop _loop;
    BASE::EventLoopConfig _config;
    mutable std::mutex _mutex;
    std::condition_variable _condition;
    std::thread _thread;
    bool _started = false;
    bool _stopped = false;
    bool _run_result = false;
};

} // namespace detail
} // namespace NET
} // namespace GST
