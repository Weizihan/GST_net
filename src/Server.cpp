#include <gst/net/Server.h>

#include <gst/net/CloseInfo.h>
#include <gst/event_loop/EventLoop.h>
#include "EventLoopRuntime.h"
#include <gst/log/GstLog.h>
#include <gst/event_loop/IoRegistration.h>
#include <gst/net/LengthHeaderCodec.h>
#include <gst/event_loop/NativeHandle.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <cstdio>
#include <limits>
#include <utility>
#include <vector>
#include <fcntl.h>
#include <sys/resource.h>

namespace GST {
namespace NET {

Server::Server()
    : Server(ServerConfig{}) {
}

Server::Server(ServerConfig config)
    : _config(std::move(config)),
      _codec(std::make_unique<LengthHeaderCodec>()) {
}

Server::~Server() {
    bool own_run_callback = false;
    {
        std::lock_guard<std::mutex> lock(_state_mutex);
        own_run_callback = _running && _run_thread == std::this_thread::get_id();
    }
    if (own_run_callback || (_runtime && _runtime->loop().in_callback())) {
        std::fputs("Server cannot be destroyed in its own callback; use close()/stop() instead.\n", stderr);
        std::terminate();
    }
    stop();
    {
        std::unique_lock<std::mutex> lock(_state_mutex);
        _state_cv.wait(lock, [this]() {
            return !_running;
        });
    }
    if (_runtime) {
        _runtime->stop();
        _runtime->wait();
    }
    close_connections();
    _reserve_fd.reset();
    _sock_ptr.reset();
    _runtime.reset();
}

bool Server::set_connect_callback(ConnectCb cb) {
    std::lock_guard<std::mutex> lock(_state_mutex);
    if (_callbacks_frozen) {
        return false;
    }
    _connect_cb = std::move(cb);
    return true;
}

bool Server::set_message_callback(MessageCb cb) {
    std::lock_guard<std::mutex> lock(_state_mutex);
    if (_callbacks_frozen) {
        return false;
    }
    _shared_cbs.message = std::move(cb);
    return true;
}

bool Server::set_close_callback(CloseCb cb) {
    std::lock_guard<std::mutex> lock(_state_mutex);
    if (_callbacks_frozen) {
        return false;
    }
    _shared_cbs.close = std::move(cb);
    return true;
}

bool Server::init() {
    std::lock_guard<std::mutex> lock(_state_mutex);
    return init_locked();
}

bool Server::init(const ServerConfig& config) {
    std::lock_guard<std::mutex> lock(_state_mutex);
    if (_initialized) {
        return false;
    }
    _config = config;
    return init_locked();
}

bool Server::init_locked() {
    if (_initialized) {
        return false;
    }
    if (_config.logger_name.empty()) {
        GST_ERROR(GST::LOG::LoggerRef("gst.net"), "logger_name must not be empty");
        return false;
    }
    if (!_config.send_queue.valid()) {
        return false;
    }
    if (_config.callback_thread_num == 0 && _config.engine_num > 1) {
        GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "Server inline callbacks require engine_num=1; "
                   "use one engine or enable a callback thread pool");
        return false;
    }

    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
        GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "getrlimit(RLIMIT_NOFILE) failed: %s", std::strerror(errno));
        return false;
    }
    constexpr std::uintmax_t fd_margin = 64;
    const auto soft_limit = static_cast<std::uintmax_t>(limit.rlim_cur);
    std::size_t max_connections = _config.max_connections;
    if (max_connections == 0) {
        const auto available = soft_limit > fd_margin ? soft_limit - fd_margin : 1;
        max_connections = static_cast<std::size_t>(std::min<std::uintmax_t>(available,
            std::numeric_limits<std::size_t>::max()));
    } else if (max_connections > soft_limit || soft_limit - max_connections < fd_margin) {
        GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "max_connections=%zu exceeds RLIMIT_NOFILE soft limit=%ju with 64 reserved; "
                   "raise ulimit -n or reduce max_connections", max_connections, soft_limit);
        return false;
    }
    auto reserve_fd = std::make_unique<BASE::NativeHandle>(::open("/dev/null", O_RDONLY | O_CLOEXEC));
    if (!*reserve_fd) {
        GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "cannot reserve an fd: %s", std::strerror(errno));
        return false;
    }

    BASE::EventLoopConfig loop_config;
    loop_config.logger_name = _config.logger_name;
    loop_config.io.engine_num = _config.engine_num;
    loop_config.callback_thread_num = _config.callback_thread_num;
    std::shared_ptr<detail::EventLoopRuntime> runtime = detail::EventLoopRuntime::create(loop_config);
    if (!runtime) {
        return false;
    }

    SockOption socket_option;
    socket_option.type = _config.type;
    socket_option.port = _config.port;
    socket_option.reuse_port = _config.reuse_port;

    auto socket = std::make_shared<Socket>(-1, _config.logger_name);
    if (!socket->init(socket_option)) {
        return false;
    }

    _runtime = std::move(runtime);
    _sock_ptr = std::move(socket);
    _reserve_fd = std::move(reserve_fd);
    _max_connections = max_connections;
    _initialized = true;
    if (_config.max_connections == 0) {
        GST_INFO(GST::LOG::LoggerRef(_config.logger_name), "auto max_connections=%zu from RLIMIT_NOFILE soft limit=%ju (reserve 64)",
                  _max_connections, soft_limit);
    }
    return true;
}

int Server::port() const {
    return _sock_ptr ? _sock_ptr->local_port() : -1;
}

bool Server::run() {
    {
        std::lock_guard<std::mutex> lock(_state_mutex);
        if (!_initialized || _running) {
            return false;
        }
        if (!_shared_cbs.message) {
            GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "Server::run requires a message callback; set it before run");
            return false;
        }
        _callbacks_frozen = true;
        _running = true;
        _run_thread = std::this_thread::get_id();
    }

    // init 只准备资源；直到 run 才注册监听，其他 Client 的启动不会提前触发 accept。
    BASE::IoRegistration listen_registration = watch_listener();
    // 首次回调可能已经请求 stop；用稳定 ID 判断注册是否曾被接受，而非当前资格。
    const bool started = listen_registration.registration_id() != 0;
    if (!started) {
        _runtime->stop();
    }
    const bool completed = _runtime->wait();

    // EventLoop 收尾完成后不再有网络回调，可以安全关闭剩余连接。
    close_connections();
    _reserve_fd.reset();
    if (_sock_ptr) {
        _sock_ptr->close();
    }

    {
        std::lock_guard<std::mutex> lock(_state_mutex);
        _running = false;
        _run_thread = {};
        _state_cv.notify_all();
    }
    return started && completed;
}

BASE::IoRegistration Server::watch_listener() {
    return _runtime->loop().watch_io(
        _sock_ptr->native_handle(),
        BASE::Event_type::READ_EVENT | BASE::Event_type::ERROR_EVENT,
        [this](const BASE::IoContext& context) {
            if (BASE::has_event(context.event_type, BASE::Event_type::READ_EVENT)) {
                accept_connections(context.self);
            }
            if (BASE::has_event(context.event_type, BASE::Event_type::ERROR_EVENT)) {
                GST_WARN(GST::LOG::LoggerRef(_config.logger_name), "listen socket error fd=%d", _sock_ptr->fd());
            }
        });
}

void Server::close_connections() {
    std::vector<ConnectionPtr> connections;
    {
        std::lock_guard<std::mutex> connection_lock(_conn_mutex);
        connections.reserve(_connections.size());
        for (const auto& [fd, connection] : _connections) {
            (void)fd;
            connections.push_back(connection);
        }
    }

    for (const ConnectionPtr& connection : connections) {
        if (connection) {
            connection->handle_close({
                CloseCode::server_stopping,
                0,
                "server is stopping"
            });
        }
    }

    {
        std::lock_guard<std::mutex> connection_lock(_conn_mutex);
        _connections.clear();
    }
}

void Server::accept_connections(const BASE::IoRegistration& registration) {
    std::size_t accepted = 0;
    while (accepted < 64) {
        SocketPtr client = _sock_ptr->new_client();
        if (!client) {
            const int error_code = errno;
            if (error_code == EINTR) {
                continue;
            }
            if (error_code == EMFILE || error_code == ENFILE) {
                handle_fd_exhaustion(registration);
            } else if (error_code != EAGAIN && error_code != EWOULDBLOCK) {
                GST_WARN(GST::LOG::LoggerRef(_config.logger_name), "accept4 failed: %s", std::strerror(error_code));
            }
            return;
        }
        ++accepted;
        {
            std::lock_guard<std::mutex> lock(_conn_mutex);
            if (_connections.size() >= _max_connections) {
                continue;
            }
        }
        on_new_connection(std::move(client));
        if (!registration.valid()) {
            return;
        }
    }
}

void Server::handle_fd_exhaustion(const BASE::IoRegistration& registration) {
    _reserve_fd->reset();
    {
        // 临时空出一个 fd，接受并丢弃一条连接，避免客户端一直挂在 backlog。
        auto discarded = _sock_ptr->new_client();
    }
    _reserve_fd->reset(::open("/dev/null", O_RDONLY | O_CLOEXEC));
    if (!*_reserve_fd) {
        registration.cancel();
        schedule_accept_retry();
    }
}

void Server::schedule_accept_retry() {
    _runtime->loop().add_timer(BASE::TimerSchedule::after(std::chrono::milliseconds(100)),
        [this](const BASE::TimerContext&) {
            _reserve_fd->reset(::open("/dev/null", O_RDONLY | O_CLOEXEC));
            if (!*_reserve_fd) {
                schedule_accept_retry();
                return;
            }
            if (watch_listener().registration_id() == 0) {
                GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "failed to restore listener after fd exhaustion");
                stop();
            }
        });
}

void Server::on_new_connection(SocketPtr client) {

    auto conn = std::make_shared<Connection>();
    if (!conn->init(client, &_runtime->loop(), &_shared_cbs, _codec, _config.send_queue)) {
        return;
    }

    int client_fd = client->fd();
    conn->set_sys_close_callback([this, client_fd](ConnectionPtr closed) {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        auto it = _connections.find(client_fd);
        if (it != _connections.end() && it->second == closed) {
            _connections.erase(it);
        }
    });

    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        _connections[client_fd] = conn;
    }

    GST_INFO(GST::LOG::LoggerRef(_config.logger_name), "new connection fd=%d", client_fd);

    // connect callback 定义 Connection 对用户可见的发布阶段。IO 在它返回后
    // 才激活，从而保证同一连接的 message callback 不会抢先或并发进入。
    // 回调期间 send() 同步编码并进入 Connection 的 pending 队列。
    if (_connect_cb) {
        try {
            _connect_cb(conn);
        }
        catch (const std::exception& error) {
            GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "connect callback threw fd=%d: %s", client_fd, error.what());
            conn->handle_close({CloseCode::callback_error, 0, error.what()});
            return;
        }
        catch (...) {
            GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "connect callback threw fd=%d: unknown exception", client_fd);
            conn->handle_close({
                CloseCode::callback_error,
                0,
                "unknown exception from connect callback"
            });
            return;
        }
    }

    if (conn->is_closed()) {
        return;
    }

    if (!conn->start()) {
        GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "failed add %d callback", client->fd());
        std::lock_guard<std::mutex> lock(_conn_mutex);
        auto it = _connections.find(client_fd);
        if (it != _connections.end() && it->second == conn) {
            _connections.erase(it);
        }
        return;
    }
}

void Server::stop() {
    std::shared_ptr<detail::EventLoopRuntime> runtime;
    {
        std::lock_guard<std::mutex> lock(_state_mutex);
        if (!_running) {
            return;
        }
        runtime = _runtime;
    }
    if (runtime) {
        runtime->stop();
    }
}

} // namespace NET
} // namespace GST
