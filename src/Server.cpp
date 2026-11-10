#include "Server.h"

#include "EventLoop.h"
#include "GstLog.h"
#include "LengthHeaderCodec.h"

#include <utility>
#include <vector>

namespace GST {
namespace NET {

Server::Server()
    : _loop(std::make_unique<BASE::EventLoop>()),
      _codec(std::make_unique<LengthHeaderCodec>()) {
}

Server::~Server() {
    stop();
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

bool Server::init(SockOption opt) {
    if (opt.thread_num <= 0) {
        return false;
    }

    _sock_ptr = std::make_shared<Socket>();
    if (!_sock_ptr->init(opt)) {
        return false;
    }

    BASE::EventLoopConfig loop_config;
    loop_config.engine_num = 1;
    loop_config.callback_thread_num = static_cast<std::size_t>(opt.thread_num);
    if (!_loop->init(loop_config)) {
        return false;
    }

    BASE::IoHandle listen_handle = _loop->watch_io(
        _sock_ptr->native_handle(),
        BASE::Event_type::READ_EVENT | BASE::Event_type::ERROR_EVENT,
        [this](const BASE::IoContext& context) {
            if (context.event_type == BASE::Event_type::READ_EVENT) {
                on_new_connection();
            } else if (context.event_type == BASE::Event_type::ERROR_EVENT) {
                WARN("listen socket error fd=%d", _sock_ptr->fd());
            }
        });
    if (!listen_handle.valid()) {
        return false;
    }
    _listen_handle = std::make_unique<BASE::IoHandle>(std::move(listen_handle));
    return true;
}

bool Server::run() {
    {
        std::lock_guard<std::mutex> lock(_run_mutex);
        if (_running) {
            return true;
        }
        _running = true;
    }

    if (!_loop->run()) {
        std::lock_guard<std::mutex> lock(_run_mutex);
        _running = false;
        _run_cv.notify_all();
        return false;
    }

    std::unique_lock<std::mutex> lock(_run_mutex);
    _run_cv.wait(lock, [this] {
        return !_running;
    });
    lock.unlock();

    // 先停止并等待现有 IO callback 全部结束，避免 Server 主动关闭产生的
    // close callback 与同一 Connection 的 message callback 并发执行。
    _loop->stop(BASE::ShutdownMode::Soft);

    std::vector<ConnectionPtr> connections;
    {
        std::lock_guard<std::mutex> connection_lock(_conn_mutex);
        connections.reserve(_connections.size());
        for (const auto& [fd, connection] : _connections) {
            (void)fd;
            connections.push_back(connection);
        }
    }

    // EventLoop、Codec 和 callback 表此时仍属于 Server，可以安全完成
    // Connection 失效和用户关闭通知。handle_close() 通过 _closed 保证幂等。
    for (const ConnectionPtr& connection : connections) {
        if (connection) {
            connection->handle_close();
        }
    }

    {
        std::lock_guard<std::mutex> connection_lock(_conn_mutex);
        _connections.clear();
    }
    return true;
}

void Server::on_new_connection() {
    SocketPtr client = _sock_ptr->new_client();
    if (!client || client->fd() < 0) {
        return;
    }

    auto conn = std::make_shared<Connection>();
    if (!conn->init(client, _loop.get(), &_shared_cbs, _codec.get())) {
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
    // 回调期间 send() 只进入 Connection 的 pending 队列。
    ConnectCb connect_cb;
    {
        std::lock_guard<std::mutex> lock(_callback_mutex);
        connect_cb = _connect_cb;
    }
    if (connect_cb) {
        try {
            connect_cb(conn);
        } catch (...) {
            ERROR("connect callback threw fd=%d", client_fd);
            conn->handle_close();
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
    {
        std::lock_guard<std::mutex> lock(_run_mutex);
        if (!_running) {
            return;
        }
        _running = false;
    }
    _run_cv.notify_all();
}

} // namespace NET
} // namespace GST
