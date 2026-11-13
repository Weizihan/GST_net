#include "Server.h"

#include "CloseInfo.h"
#include "EventLoop.h"
#include "EventLoopRuntime.h"
#include "GstLog.h"
#include "IoRegistration.h"
#include "LengthHeaderCodec.h"

#include <exception>
#include <cstdio>
#include <utility>
#include <vector>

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
    if (_listen_registration && _listen_registration->valid()) {
        _listen_registration->cancel();
    }
    close_connections();
    _listen_registration.reset();
    _sock_ptr.reset();
    _runtime.reset();
}

void Server::set_connect_callback(ConnectCb cb) {
    std::lock_guard<std::mutex> lock(_callback_mutex);
    _connect_cb = std::move(cb);
}

void Server::set_message_callback(MessageCb cb) {
    _shared_cbs.set_message(std::move(cb));
}

void Server::set_close_callback(CloseCb cb) {
    _shared_cbs.set_close(std::move(cb));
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
    if (!_config.send_queue.valid()) {
        return false;
    }

    BASE::EventLoopConfig loop_config;
    loop_config.io.engine_num = _config.engine_num;
    loop_config.callback_thread_num = _config.callback_thread_num;
    std::shared_ptr<detail::EventLoopRuntime> runtime = detail::EventLoopRuntime::create(loop_config);
    if (!runtime) {
        return false;
    }

    SockOption socket_option;
    socket_option.type = _config.type;
    socket_option.port = _config.port;
    socket_option.is_unique_port = _config.is_unique_port;
    socket_option.is_block = _config.is_block;

    auto socket = std::make_shared<Socket>();
    if (!socket->init(socket_option)) {
        return false;
    }

    _runtime = std::move(runtime);
    _sock_ptr = std::move(socket);
    _initialized = true;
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
        _running = true;
        _run_thread = std::this_thread::get_id();
    }

    // init 只准备资源；直到 run 才注册监听，其他 Client 的启动不会提前触发 accept。
    BASE::IoRegistration listen_registration = _runtime->loop().watch_io(
        _sock_ptr->native_handle(),
        BASE::Event_type::READ_EVENT | BASE::Event_type::ERROR_EVENT,
        [this](const BASE::IoContext& context) {
            if (BASE::has_event(context.event_type, BASE::Event_type::READ_EVENT)) {
                on_new_connection();
            }
            if (BASE::has_event(context.event_type, BASE::Event_type::ERROR_EVENT)) {
                WARN("listen socket error fd=%d", _sock_ptr->fd());
            }
        });
    // 首次回调可能已经请求 stop；用稳定 ID 判断注册是否曾被接受，而非当前资格。
    const bool started = listen_registration.registration_id() != 0;
    _listen_registration = std::make_unique<BASE::IoRegistration>(std::move(listen_registration));
    if (!started) {
        _runtime->stop();
    }
    const bool completed = _runtime->wait();

    // EventLoop 收尾完成后不再有网络回调，可以安全关闭剩余连接。
    close_connections();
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

void Server::on_new_connection() {
    SocketPtr client = _sock_ptr->new_client();
    if (!client || client->fd() < 0) {
        return;
    }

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

    INFO("new connection fd=%d", client_fd);

    // connect callback 定义 Connection 对用户可见的发布阶段。IO 在它返回后
    // 才激活，从而保证同一连接的 message callback 不会抢先或并发进入。
    // 回调期间 send() 同步编码并进入 Connection 的 pending 队列。
    ConnectCb connect_cb;
    {
        std::lock_guard<std::mutex> lock(_callback_mutex);
        connect_cb = _connect_cb;
    }
    if (connect_cb) {
        try {
            connect_cb(conn);
        }
        catch (const std::exception& error) {
            ERROR("connect callback threw fd=%d: %s", client_fd, error.what());
            conn->handle_close({CloseCode::callback_error, 0, error.what()});
            return;
        }
        catch (...) {
            ERROR("connect callback threw fd=%d: unknown exception", client_fd);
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
        ERROR("failed add %d callback", client->fd());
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
