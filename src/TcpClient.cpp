#include "TcpClient.h"

#include "CloseInfo.h"
#include "Codec.h"
#include "EventLoop.h"
#include "EventLoopRuntime.h"
#include "GstLog.h"

#include <utility>

namespace GST {
namespace NET {

TcpClient::TcpClient(std::unique_ptr<Codec> codec, SendQueueConfig send_queue_config)
    : _codec(std::move(codec)),
      _send_queue_config(send_queue_config) {
    _cbs.set_close([this](ConnectionPtr conn, const CloseInfo& close_info) {
        bool active_close = false;
        {
            std::lock_guard<std::mutex> lock(_conn_mutex);
            active_close = _active_close;
        }
        CloseCb close_cb;
        {
            std::lock_guard<std::mutex> lock(_callback_mutex);
            close_cb = _close_cb;
        }
        if (!active_close && close_cb) {
            close_cb(conn, close_info);
        }
    });
}

TcpClient::~TcpClient() {
    close();
    _runtime.reset();
}

void TcpClient::set_message_callback(MessageCb cb) {
    _cbs.set_message(std::move(cb));
}

void TcpClient::set_close_callback(CloseCb cb) {
    std::lock_guard<std::mutex> lock(_callback_mutex);
    _close_cb = std::move(cb);
}

bool TcpClient::connect(const std::string& ip, int port) {
    std::lock_guard<std::mutex> connect_lock(_connect_mutex);
    if (!_codec) {
        WARN("connect rejected: no codec");
        return false;
    }
    if (!_send_queue_config.valid()) {
        WARN("connect rejected: invalid send queue limits");
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        if (_conn) {
            return false;   // 已有活连接,先 close 再连
        }
    }

    auto socket = std::make_shared<Socket>();
    if (!socket->connect(ip, port)) {
        return false;
    }

    if (!_runtime || !_runtime->start()) {
        BASE::EventLoopConfig loop_config;
        loop_config.engine_num = 1;
        loop_config.callback_thread_num = 1;
        std::shared_ptr<detail::EventLoopRuntime> runtime = detail::EventLoopRuntime::acquire(loop_config);
        if (!runtime || !runtime->start()) {
            return false;
        }
        _runtime = std::move(runtime);
    }

    auto conn = std::make_shared<Connection>();
    if (!conn->init(socket, &_runtime->loop(), &_cbs, _codec.get(), _send_queue_config)) {
        return false;
    }
    conn->set_sys_close_callback([this](ConnectionPtr closed) {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        if (_conn == closed) {
            _conn.reset();
        }
    });

    // 先记账再注册:注册进 epoll 的瞬间事件就可能来,顺序反了会漏掉关闭清理
    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        _conn = conn;
    }

    if (!conn->start()) {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        if (_conn == conn) {
            _conn.reset();
        }
        ERROR("failed to watch client fd=%d", socket->fd());
        return false;
    }

    return true;
}

SendResult TcpClient::send(const std::string& data) {
    ConnectionPtr conn;
    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        conn = _conn;
    }
    if (!conn) {
        return {SendCode::connection_closed, "client is not connected", 0};
    }
    return conn->send(data);
}

void TcpClient::close() {
    std::lock_guard<std::mutex> connect_lock(_connect_mutex);
    ConnectionPtr conn;
    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        conn = _conn;
    }
    if (!conn) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        if (_conn != conn) {
            return;
        }
        _active_close = true;
    }

    conn->handle_close({CloseCode::local_closed, 0, "client closed connection"});

    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        _active_close = false;
    }
}

} // namespace NET
} // namespace GST
