#include <gst/net/TcpClient.h>

#include <gst/net/CloseInfo.h>
#include <gst/net/Codec.h>
#include <gst/event_loop/EventLoop.h>
#include "EventLoopRuntime.h"
#include <gst/log/GstLog.h>

#include <cstdio>
#include <exception>
#include <utility>

namespace GST {
namespace NET {

TcpClient::TcpClient(std::unique_ptr<Codec> codec, TcpClientConfig config)
    : _codec(std::move(codec)),
      _config(std::move(config)) {
    _cbs.close = [this](ConnectionPtr conn, const CloseInfo& close_info) {
        if (close_info.code != CloseCode::local_closed && _close_cb) {
            _close_cb(conn, close_info);
        }
    };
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

bool TcpClient::set_message_callback(MessageCb cb) {
    std::lock_guard<std::mutex> lock(_connect_mutex);
    if (_callbacks_frozen) {
        return false;
    }
    _cbs.message = std::move(cb);
    return true;
}

bool TcpClient::set_close_callback(CloseCb cb) {
    std::lock_guard<std::mutex> lock(_connect_mutex);
    if (_callbacks_frozen) {
        return false;
    }
    _close_cb = std::move(cb);
    return true;
}

bool TcpClient::connect(const std::string& ip, int port) {
    std::unique_lock<std::mutex> connect_lock(_connect_mutex);
    if (_config.logger_name.empty()) {
        GST_ERROR(GST::LOG::LoggerRef("gst.net"), "logger_name must not be empty");
        return false;
    }
    if (!_cbs.message) {
        GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "TcpClient::connect requires a message callback; set it before connect");
        return false;
    }
    if (!_codec) {
        GST_WARN(GST::LOG::LoggerRef(_config.logger_name), "connect rejected: no codec");
        return false;
    }
    if (!_config.send_queue.valid()) {
        GST_WARN(GST::LOG::LoggerRef(_config.logger_name), "connect rejected: invalid send queue limits");
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        if (_conn) {
            return false;   // 已有活连接,先 close 再连
        }
    }

    auto socket = std::make_shared<Socket>(-1, _config.logger_name);
    if (!socket->connect(ip, port)) {
        return false;
    }

    if (!_runtime) {
        BASE::EventLoopConfig loop_config;
        loop_config.logger_name = _config.logger_name;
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
    _callbacks_frozen = true;
    // 注册后即可进入用户回调；不能持初始化锁等待可能重入 setter/close 的回调。
    connect_lock.unlock();

    if (!conn->start()) {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        if (_conn == conn) {
            _conn.reset();
        }
        GST_ERROR(GST::LOG::LoggerRef(_config.logger_name), "failed to watch client fd=%d", socket->fd());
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
