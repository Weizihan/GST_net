#include "Connection.h"

#include "Codec.h"
#include "EventLoop.h"
#include "GstLog.h"
#include "IoRegistration.h"

#include <cerrno>
#include <cstring>
#include <utility>

namespace GST {
namespace NET {

void ConnectionCallbacks::set_message(MessageCb cb) {
    std::lock_guard<std::mutex> lock(_mutex);
    _message_cb = std::move(cb);
}

void ConnectionCallbacks::set_close(CloseCb cb) {
    std::lock_guard<std::mutex> lock(_mutex);
    _close_cb = std::move(cb);
}

ConnectionCallbacks::MessageCb ConnectionCallbacks::message_snapshot() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return _message_cb;
}

ConnectionCallbacks::CloseCb ConnectionCallbacks::close_snapshot() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return _close_cb;
}

Connection::Connection() = default;
Connection::~Connection() = default;

bool Connection::init(SocketPtr socket, BASE::EventLoop* loop, const ConnectionCallbacks* cbs, Codec* codec) {
    if (!socket || socket->fd() < 0 || !loop || !codec) {
        return false;
    }
    _socket = socket;
    _cbs_ptr = cbs;
    _event_loop = loop;
    _codec = codec;
    return true;
}

bool Connection::start() {
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (!_socket || !_event_loop || _io_registration || _closed) {
            return false;
        }
    }

    std::weak_ptr<Connection> weak = weak_from_this();
    auto callback = [weak](const BASE::IoContext& context) {
        if (auto connection = weak.lock()) {
            connection->handle_event(context);
        }
    };

    BASE::IoRegistration registration = _event_loop->watch_io(
        _socket->native_handle(),
        BASE::Event_type::READ_EVENT | BASE::Event_type::ERROR_EVENT,
        callback);
    if (!registration.valid()) {
        handle_close();
        return false;
    }

    if (!_event_loop->set_io_callback(
            registration,
            BASE::Event_type::WRITE_EVENT,
            std::move(callback))) {
        _event_loop->remove(registration);
        handle_close();
        return false;
    }

    bool activation_succeeded = true;
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (_closed) {
            _event_loop->remove(registration);
            return false;
        }

        _io_registration = std::make_unique<BASE::IoRegistration>(std::move(registration));
        if (!_pending_send.empty()) {
            activation_succeeded = _event_loop->update_io(
                *_io_registration,
                BASE::Event_type::READ_EVENT |
                    BASE::Event_type::WRITE_EVENT |
                    BASE::Event_type::ERROR_EVENT);
        }
    }

    if (!activation_succeeded) {
        handle_close();
        return false;
    }

    return true;
}

void Connection::handle_event(const BASE::IoContext& context) {
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        // watch_io() 生效到 start() 保存注册凭证之间存在一个很短的窗口。
        // 该窗口内不处理事件；EPOLLONESHOT 完成后会重新挂载，事件不会丢失。
        if (_closed || !_io_registration || !_io_registration->valid()) {
            return;
        }
    }

    switch (context.event_type) {
    case BASE::Event_type::READ_EVENT:
        handle_read();
        break;
    case BASE::Event_type::WRITE_EVENT:
        handle_write();
        break;
    case BASE::Event_type::ERROR_EVENT:
        handle_close();
        break;
    case BASE::Event_type::NONE:
        break;
    }
}

bool Connection::send(const std::string& data) {
    std::lock_guard<std::mutex> lock(_send_mutex);
    if (_closed || _peer_eof || !_event_loop) {
        return false;
    }

    _pending_send.push_back(data);
    // Server 的 connect callback 执行期间尚未激活 IO。此时 send() 只接受
    // 完整消息并排队，start() 会在注册完成后开启 WRITE 关注。
    if (!_io_registration) {
        return true;
    }
    if (!_io_registration->valid()) {
        _pending_send.pop_back();
        return false;
    }

    if (_event_loop->update_io(
            *_io_registration,
            BASE::Event_type::READ_EVENT |
                BASE::Event_type::WRITE_EVENT |
                BASE::Event_type::ERROR_EVENT)) {
        return true;
    }

    _pending_send.pop_back();
    return false;
}

bool Connection::is_closed() {
    std::lock_guard<std::mutex> lock(_send_mutex);
    return _closed;
}

int Connection::fd() const {
    return _socket ? _socket->fd() : -1;
}

void Connection::set_sys_close_callback(CloseCb cb) {
    _sys_close_cb = std::move(cb);
}

void Connection::handle_write() {
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (_closed) {
            return;
        }
        while (!_pending_send.empty()) {
            Buffer frame = _codec->encode(_pending_send.front());
            const std::string_view view = frame.peek();
            _send_buf.write(view.data(), view.size());
            _pending_send.pop_front();
        }
    }

    const std::string_view view = _send_buf.peek();
    if (view.empty()) {
        bool should_close = false;
        {
            std::lock_guard<std::mutex> lock(_send_mutex);
            if (!_pending_send.empty()) {
                return;
            }
            should_close = _close_after_write ||
                !_event_loop->update_io(
                    *_io_registration,
                    BASE::Event_type::READ_EVENT | BASE::Event_type::ERROR_EVENT);
        }
        if (should_close) {
            handle_close();
        }
        return;
    }

    int n = _socket->send(view.data(), view.size());
    if (n > 0) {
        _send_buf.consume(static_cast<size_t>(n));
    } else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
        handle_close();
        return;
    }

    if (_send_buf.readable_bytes() == 0) {
        bool should_close = false;
        {
            std::lock_guard<std::mutex> lock(_send_mutex);
            if (!_pending_send.empty()) {
                return;
            }
            should_close = _close_after_write ||
                !_event_loop->update_io(
                    *_io_registration,
                    BASE::Event_type::READ_EVENT | BASE::Event_type::ERROR_EVENT);
        }
        if (should_close) {
            handle_close();
        }
    }
}

void Connection::handle_read() {
    std::string data;
    int n = _socket->recv(data);
    int saved_errno = errno;   // recv 后立刻存,后面任何 libc 调用(WARN 也算)都会改写 errno

    if (n < 0) {
        if (saved_errno == EAGAIN || saved_errno == EWOULDBLOCK) {
            return; // 内核接收缓冲暂时空了，不是错误；LT 模式会等待下次事件。
        }
        WARN("recv error fd=%d: %s", _socket->fd(), std::strerror(saved_errno));
        handle_close(); // 真错误必须关闭，否则无效 fd 会反复触发事件并造成忙循环。
        return;         // 关闭后对象可能立即析构，本路径到此为止。
    }

    if (n == 0) {
        // 对端关了写方向(EOF),但它可能还在等我把没发完的发完
        bool has_pending_send = false;
        {
            std::lock_guard<std::mutex> lock(_send_mutex);
            _peer_eof = true;
            has_pending_send = !_pending_send.empty();
        }
        if (_send_buf.readable_bytes() == 0 && !has_pending_send) {
            handle_close(); // 没有待发数据，直接关闭。
            return;         // 关闭后不再访问成员。
        }
        // 还有没发完的:摘掉读关注(否则 LT 下 recv 会一直返 0、CPU 空转),记下"发完就关",
        // 剩下交给已在转的 handle_write —— drain 到 0 时它来收尾
        _close_after_write = true;
        if (!_event_loop->update_io(
                *_io_registration,
                BASE::Event_type::WRITE_EVENT | BASE::Event_type::ERROR_EVENT)) {
            handle_close();
        }
        return;
    }

    _recv_buf.write(data);
    while (true) {
        MessageCb message_cb = _cbs_ptr ? _cbs_ptr->message_snapshot() : MessageCb{};
        if (!message_cb) {
            return;
        }
        auto [status, msg] = _codec->decode(_recv_buf);
        if (status == DecodeStatus::NEED_MORE) {
            break;
        }
        if (status == DecodeStatus::BAD) {
            WARN("bad frame fd=%d, closing connection", _socket->fd());
            handle_close();
            return; // 关闭后对象可能立即析构，本路径到此为止。
        }
        message_cb(shared_from_this(), std::move(msg));
        {
            std::lock_guard<std::mutex> lock(_send_mutex);
            if (_closed) {
                return;
            }
        }
    }
}

void Connection::handle_close() {
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (_closed) {
            return;
        }
        _closed = true;
        _pending_send.clear();
        if (_event_loop && _io_registration && _io_registration->valid()) {
            _event_loop->remove(*_io_registration);
        }
        if (_socket) {
            _socket->close();
        }
    }

    if (_sys_close_cb) {
        _sys_close_cb(shared_from_this());
    }
    CloseCb close_cb = _cbs_ptr ? _cbs_ptr->close_snapshot() : CloseCb{};
    if (close_cb) {
        close_cb(shared_from_this());
    }
}

} // namespace NET
} // namespace GST
