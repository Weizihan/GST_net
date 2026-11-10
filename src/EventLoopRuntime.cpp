#include "EventLoopRuntime.h"

namespace GST {
namespace NET {
namespace detail {
namespace {

std::mutex runtime_mutex;
std::weak_ptr<EventLoopRuntime> current_runtime;

} // namespace

std::shared_ptr<EventLoopRuntime> EventLoopRuntime::acquire(
    const BASE::EventLoopConfig& config,
    bool require_config_match
) {
    std::lock_guard<std::mutex> lock(runtime_mutex);
    std::shared_ptr<EventLoopRuntime> runtime = current_runtime.lock();
    if (runtime && runtime->available()) {
        if (require_config_match && !runtime->matches(config)) {
            return nullptr;
        }
        return runtime;
    }

    runtime = std::shared_ptr<EventLoopRuntime>(new EventLoopRuntime());
    if (!runtime->init(config)) {
        return nullptr;
    }
    current_runtime = runtime;
    return runtime;
}

EventLoopRuntime::EventLoopRuntime() = default;

EventLoopRuntime::~EventLoopRuntime() {
    stop(BASE::ShutdownMode::Soft);
    if (_thread.joinable()) {
        _thread.join();
    } else {
        _loop.run();
    }
}

bool EventLoopRuntime::init(const BASE::EventLoopConfig& config) {
    if (!_loop.init(config)) {
        return false;
    }
    _config = config;
    return true;
}

bool EventLoopRuntime::available() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return !_stopped;
}

bool EventLoopRuntime::matches(const BASE::EventLoopConfig& config) const {
    std::lock_guard<std::mutex> lock(_mutex);
    return _config.engine_num == config.engine_num &&
           _config.callback_thread_num == config.callback_thread_num &&
           _config.callback_concurrency == config.callback_concurrency;
}

BASE::EventLoop& EventLoopRuntime::loop() {
    return _loop;
}

bool EventLoopRuntime::start() {
    std::lock_guard<std::mutex> lock(_mutex);
    if (_stopped) {
        return false;
    }
    if (_started) {
        return true;
    }
    if (!_loop.start()) {
        _stopped = true;
        _condition.notify_all();
        return false;
    }

    try {
        _thread = std::thread([this]() {
            const bool result = _loop.run();
            {
                std::lock_guard<std::mutex> state_lock(_mutex);
                _run_result = result;
                _stopped = true;
            }
            _condition.notify_all();
        });
    } catch (...) {
        _loop.stop(BASE::ShutdownMode::Hard);
        _loop.run();
        _stopped = true;
        _condition.notify_all();
        return false;
    }

    _started = true;
    return true;
}

bool EventLoopRuntime::wait() {
    std::unique_lock<std::mutex> lock(_mutex);
    if (!_started && !_stopped) {
        return false;
    }
    _condition.wait(lock, [this]() {
        return _stopped;
    });
    return _run_result;
}

void EventLoopRuntime::stop(BASE::ShutdownMode mode) {
    {
        std::lock_guard<std::mutex> lock(_mutex);
        if (_stopped) {
            return;
        }
    }
    _loop.stop(mode);
}

} // namespace detail
} // namespace NET
} // namespace GST
