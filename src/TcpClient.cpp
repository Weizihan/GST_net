#include "TcpClient.h"

#include "CloseInfo.h"
#include "Codec.h"
#include "EventLoop.h"
#include "EventLoopRuntime.h"
#include "GstLog.h"

#include <cstdio>
#include <exception>
#include <utility>

namespace GST {
namespace NET {

TcpClient::TcpClient(std::unique_ptr<Codec> codec, TcpClientConfig config)
    : _codec(std::move(codec)),
      _config(std::move(config)) {
    _cbs.set_close([this](ConnectionPtr conn, const CloseInfo& close_info) {
        CloseCb close_cb;
        {
            std::lock_guard<std::mutex> lock(_callback_mutex);
            close_cb = _close_cb;
        }
        if (close_info.code != CloseCode::local_closed && close_cb) {
            close_cb(conn, close_info);
        }
    });
}

TcpClient::~TcpClient() {
    if (_runtime && _runtime->loop().in_callback()) {
        std::fputs("TcpClient cannot be destroyed in its own callback; use close()/stop() instead.\n", stderr);
        std::terminate();
    }
    if (_runtime) {
        _runtime->stop();
        _runtime->wait();
    }
    // 所有内部回调已结束，此后才允许释放回调表和 Codec。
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
    if (!_config.send_queue.valid()) {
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

    if (!_runtime) {
        BASE::EventLoopConfig loop_config;
        loop_config.io.engine_num = 1;
        loop_config.callback_thread_num = _config.callback_thread_num;
        std::shared_ptr<detail::EventLoopRuntime> runtime = detail::EventLoopRuntime::create(loop_config);
        if (!runtime) {
            return false;
        }
        _runtime = std::move(runtime);
    }

    auto conn = std::make_shared<Connection>();
    if (!conn->init(socket, &_runtime->loop(), &_cbs, _codec, _config.send_queue)) {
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
    ConnectionPtr conn;
    {
        std::lock_guard<std::mutex> connect_lock(_connect_mutex);
        std::lock_guard<std::mutex> lock(_conn_mutex);
        conn = _conn;
    }
    if (!conn) {
        return;
    }
    conn->handle_close({CloseCode::local_closed, 0, "client closed connection"});
}

} // namespace NET
} // namespace GST
