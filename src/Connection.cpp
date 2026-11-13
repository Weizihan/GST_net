#include "Connection.h"

#include "Codec.h"
#include "EventLoop.h"
#include "GstLog.h"
#include "IoRegistration.h"

#include <cerrno>
#include <algorithm>
#include <cstring>
#include <exception>
#include <optional>
#include <stdexcept>
#include <utility>

namespace GST {
namespace NET {
namespace {

CloseInfo make_io_close_info(const char* operation, int error_code) {
    std::string error_msg = operation;
    if (error_code != 0) {
        error_msg += ": ";
        error_msg += std::strerror(error_code);
    }
    return {CloseCode::io_error, error_code, std::move(error_msg)};
}

} // namespace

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

bool Connection::init(SocketPtr socket, BASE::EventLoop* loop, const ConnectionCallbacks* cbs,
                      std::shared_ptr<const Codec> codec, const SendQueueConfig& send_queue_config) {
    if (!socket || socket->fd() < 0 || !loop || !codec || codec->max_frame_size() == 0 ||
        !send_queue_config.valid()) {
        return false;
    }
    _socket = socket;
    _cbs_ptr = cbs;
    _event_loop = loop;
    _codec = std::move(codec);
    _send_queue_config = send_queue_config;
    return true;
}

bool Connection::start() {
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (!_socket || !_event_loop || _io_registration || _closed) {
            return false;
        }
        // 空凭证标记注册正在建立；并发 close 不得抢先关闭即将借给 Loop 的 fd。
        _io_registration = std::make_unique<BASE::IoRegistration>();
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
        callback,
        [socket = _socket, weak] {
            // cancel 只取消执行资格；fd 必须等在途回调和注册一起退休后再关闭。
            socket->close();
            if (auto connection = weak.lock()) {
                // 此时已没有读取回调，关闭后保留的 Connection 不再占用大接收缓冲。
                connection->_recv_buf.consume(connection->_recv_buf.readable_bytes());
                connection->_recv_buf.shrink();
            }
        });
    if (!registration.valid()) {
        if (registration.registration_id() == 0) {
            _socket->close();
        }
        handle_close(make_io_close_info("failed to watch socket", 0));
        return false;
    }

    bool closed = false;
    bool enable_write = false;
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        closed = _closed;
        if (!closed) {
            *_io_registration = registration;
            enable_write = !_pending_send.empty();
            _write_enabled = enable_write;
        }
    }
    if (closed) {
        registration.cancel();
        return false;
    }
    if (enable_write && !registration.update(BASE::Event_type::READ_EVENT |
            BASE::Event_type::WRITE_EVENT | BASE::Event_type::ERROR_EVENT)) {
        handle_close(make_io_close_info("failed to enable socket writing", 0));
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

    if (BASE::has_event(context.event_type, BASE::Event_type::READ_EVENT)) {
        handle_read();
    }
    if (!is_closed() && BASE::has_event(context.event_type, BASE::Event_type::WRITE_EVENT)) {
        handle_write();
    }
    if (!is_closed() && BASE::has_event(context.event_type, BASE::Event_type::ERROR_EVENT)) {
        const int error_code = _socket ? _socket->socket_error() : 0;
        if (error_code != 0) {
            handle_close(make_io_close_info("socket error event", error_code));
        } else if (!BASE::has_event(context.event_type, BASE::Event_type::READ_EVENT) &&
                   !BASE::has_event(context.event_type, BASE::Event_type::WRITE_EVENT)) {
            // HUP 不等于 SO_ERROR；带预算读取时，必须让 recv 读完剩余数据并观察 EOF。
            bool peer_eof = false;
            {
                std::lock_guard<std::mutex> lock(_send_mutex);
                peer_eof = _peer_eof;
            }
            if (peer_eof) {
                handle_write();
            } else {
                handle_read();
            }
        }
    }
}

SendResult Connection::send(const std::string& data) {
    std::shared_ptr<const Codec> codec;
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (_closed || !_event_loop) {
            return {SendCode::connection_closed, "connection is closed", 0};
        }
        if (_peer_eof) {
            return {SendCode::connection_stopping, "connection is stopping", 0};
        }
        codec = _codec;
    }

    if (!codec) {
        return {SendCode::encode_failed, "connection has no codec", 0};
    }

    std::optional<Buffer> frame;
    try {
        frame.emplace(codec->encode(data));
    } catch (const std::length_error& error) {
        return {SendCode::message_too_large, error.what(), 0};
    } catch (const std::exception& error) {
        return {SendCode::encode_failed, error.what(), 0};
    } catch (...) {
        return {SendCode::encode_failed, "codec encode failed", 0};
    }

    const std::size_t frame_size = frame->readable_bytes();
    if (frame_size == 0) {
        return {SendCode::encode_failed, "codec produced an empty frame", 0};
    }

    std::unique_lock<std::mutex> lock(_send_mutex);
    if (_closed || !_event_loop) {
        return {SendCode::connection_closed, "connection is closed", 0};
    }
    if (_peer_eof) {
        return {SendCode::connection_stopping, "connection is stopping", 0};
    }

    if (_pending_send.size() >= _send_queue_config.max_queued_messages) {
        return {SendCode::queue_full, "send queue message limit reached", frame_size};
    }
    if (frame_size > _send_queue_config.max_queued_bytes ||
        _queued_bytes > _send_queue_config.max_queued_bytes - frame_size) {
        return {SendCode::queue_full, "send queue byte limit reached", frame_size};
    }

    const bool active = _io_registration && _io_registration->registration_id() != 0;
    if (active && !_io_registration->valid()) {
        return {SendCode::connection_stopping, "IO registration is inactive", 0};
    }
    if (active && _pending_send.empty()) {
        const auto view = frame->peek();
        int sent = 0;
        do {
            sent = _socket->send(view.data(), view.size());
        } while (sent < 0 && errno == EINTR);
        const int error_code = errno;
        if (sent > 0) {
            frame->consume(static_cast<std::size_t>(sent));
            if (frame->readable_bytes() == 0) {
                return {SendCode::accepted, {}, frame_size};
            }
        } else if (sent == 0 || (error_code != EAGAIN && error_code != EWOULDBLOCK)) {
            const auto info = make_io_close_info("socket direct write failed", sent == 0 ? 0 : error_code);
            lock.unlock();
            handle_close(info);
            return {SendCode::connection_stopping, info.error_msg, 0};
        }
    }

    const std::size_t remaining = frame->readable_bytes();
    _pending_send.push_back(std::move(*frame));
    _queued_bytes += remaining;
    // Server 的 connect callback 执行期间尚未激活 IO。此时 send() 只接受
    // 已编码的完整帧并排队，start() 会在注册完成后开启 WRITE 关注。
    if (!active) {
        return {SendCode::accepted, {}, frame_size};
    }
    if (_write_enabled) {
        return {SendCode::accepted, {}, frame_size};
    }

    _write_enabled = true;
    const BASE::IoRegistration registration = *_io_registration;
    // engine 在内联模式下也会进入发送状态机，不能持锁等待它执行命令。
    lock.unlock();
    if (registration.update(
            BASE::Event_type::READ_EVENT |
                BASE::Event_type::WRITE_EVENT |
                BASE::Event_type::ERROR_EVENT)) {
        return {SendCode::accepted, {}, frame_size};
    }

    // 解锁后队列可能已经推进，不能再假定队尾仍是本次帧。
    handle_close(make_io_close_info("failed to enable socket writing", 0));
    return {SendCode::connection_stopping, "failed to enable socket writing", 0};
}

void Connection::close(int error_code, std::string error_msg) {
    if (error_msg.empty()) {
        error_msg = "connection closed by application";
    }
    handle_close({CloseCode::application_closed, error_code, std::move(error_msg)});
}

bool Connection::is_closed() {
    std::lock_guard<std::mutex> lock(_send_mutex);
    return _closed;
}

int Connection::fd() const {
    return _socket ? _socket->fd() : -1;
}

void Connection::set_sys_close_callback(SystemCloseCb cb) {
    _sys_close_cb = std::move(cb);
}

void Connection::handle_write() {
    std::optional<CloseInfo> close_info;
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (_closed) {
            return;
        }

        constexpr std::size_t write_budget = 256 * 1024;
        std::size_t written = 0;
        while (!_pending_send.empty() && written < write_budget) {
            Buffer& frame = _pending_send.front();
            const std::string_view view = frame.peek();
            const int n = _socket->send(view.data(), std::min(view.size(), write_budget - written));
            const int saved_errno = errno;
            if (n > 0) {
                const std::size_t sent = static_cast<std::size_t>(n);
                written += sent;
                frame.consume(sent);
                _queued_bytes -= sent;
                if (frame.readable_bytes() == 0) {
                    _pending_send.pop_front();
                }
            }
            else if (n == 0) {
                close_info = make_io_close_info("socket write returned zero", 0);
                break;
            }
            else if (saved_errno == EINTR) {
                continue;
            }
            else if (saved_errno == EAGAIN || saved_errno == EWOULDBLOCK) {
                break;
            }
            else {
                close_info = make_io_close_info("socket write failed", saved_errno);
                break;
            }
        }

        if (!close_info && _pending_send.empty()) {
            if (_close_after_write) {
                close_info = CloseInfo{
                    CloseCode::peer_closed,
                    0,
                    "peer closed connection"
                };
            }
            else {
                _write_enabled = false;
                // 也清理延迟 enable 产生的空队列 WRITE，不留下永久可写空转。
                if (!_io_registration->update(
                        BASE::Event_type::READ_EVENT | BASE::Event_type::ERROR_EVENT)) {
                    close_info = make_io_close_info("failed to disable socket writing", 0);
                }
            }
        }
    }

    if (close_info) {
        handle_close(std::move(*close_info));
    }
}

void Connection::handle_read() {
    constexpr std::size_t read_budget = 256 * 1024;
    const std::size_t frame_limit = _codec->max_frame_size();
    std::size_t received = 0;
    while (received < read_budget && !is_closed() && _io_registration->valid()) {
        const std::size_t buffered = _recv_buf.readable_bytes();
        if (buffered >= frame_limit) {
            handle_close({CloseCode::protocol_error, 0, "incoming data exceeds codec frame limit"});
            return;
        }
        const std::size_t amount = std::min({std::size_t{64 * 1024}, read_budget - received,
                                            frame_limit - buffered});
        char* destination = _recv_buf.prepare_write(amount, frame_limit);
        const int n = _socket->recv(destination, amount);
        const int error_code = errno;
        if (n < 0) {
            if (error_code == EINTR) {
                continue;
            }
            if (error_code == EAGAIN || error_code == EWOULDBLOCK) {
                _recv_buf.shrink();
                return;
            }
            handle_close(make_io_close_info("socket read failed", error_code));
            return;
        }
        if (n == 0) {
            _recv_buf.shrink();
            handle_peer_eof();
            return;
        }
        _recv_buf.commit_write(static_cast<std::size_t>(n));
        received += static_cast<std::size_t>(n);
        decode_messages();
    }
    _recv_buf.shrink();
}

void Connection::handle_peer_eof() {
    // 对端结束写方向后，仍可能在等待本端把积压数据发完。
    bool has_pending_send = false;
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (_closed) {
            return;
        }
        _peer_eof = true;
        has_pending_send = !_pending_send.empty();
        _close_after_write = has_pending_send;
    }
    if (!has_pending_send) {
        handle_close({CloseCode::peer_closed, 0, "peer closed connection"});
        return;
    }
    // 摘掉 READ，避免 EOF 持续可读；剩余数据由 WRITE 回调排空。
    if (!_io_registration->update(BASE::Event_type::WRITE_EVENT | BASE::Event_type::ERROR_EVENT)) {
        handle_close(make_io_close_info("failed to drain socket after peer close", 0));
    }
}

void Connection::decode_messages() {
    while (_io_registration->valid()) {
        MessageCb message_cb = _cbs_ptr ? _cbs_ptr->message_snapshot() : MessageCb{};
        if (!message_cb) {
            return;
        }
        DecodeResult decoded{DecodeStatus::NEED_MORE, {}};
        try {
            decoded = _codec->decode(_recv_buf);
        }
        catch (const std::exception& error) {
            ERROR("codec decode threw fd=%d: %s", _socket->fd(), error.what());
            handle_close({CloseCode::codec_error, 0, error.what()});
            return;
        }
        catch (...) {
            ERROR("codec decode threw fd=%d: unknown exception", _socket->fd());
            handle_close({
                CloseCode::codec_error,
                0,
                "unknown exception from codec decode"
            });
            return;
        }

        DecodeStatus status = decoded.status;
        std::string msg = std::move(decoded.message);
        if (status == DecodeStatus::NEED_MORE) {
            break;
        }
        if (status == DecodeStatus::BAD) {
            WARN("bad frame fd=%d, closing connection", _socket->fd());
            handle_close({CloseCode::protocol_error, 0, "codec rejected incoming frame"});
            return; // 关闭后对象可能立即析构，本路径到此为止。
        }
        try {
            message_cb(shared_from_this(), std::move(msg));
        }
        catch (const std::exception& error) {
            ERROR("message callback threw fd=%d: %s", _socket->fd(), error.what());
            handle_close({CloseCode::callback_error, 0, error.what()});
            return;
        }
        catch (...) {
            ERROR("message callback threw fd=%d: unknown exception", _socket->fd());
            handle_close({
                CloseCode::callback_error,
                0,
                "unknown exception from message callback"
            });
            return;
        }
        {
            std::lock_guard<std::mutex> lock(_send_mutex);
            if (_closed) {
                return;
            }
        }
    }
}

void Connection::handle_close(CloseInfo close_info) {
    BASE::IoRegistration registration;
    SocketPtr unwatched_socket;
    {
        std::lock_guard<std::mutex> lock(_send_mutex);
        if (_closed) {
            return;
        }
        _closed = true;
        _pending_send.clear();
        _queued_bytes = 0;
        _write_enabled = false;
        if (_io_registration) {
            registration = *_io_registration;
        } else {
            unwatched_socket = _socket;
        }
    }

    // 等待 owner 时不持有发送锁，内联回调也可能需要这把锁。
    registration.cancel();
    if (unwatched_socket) {
        unwatched_socket->close();
    }

    if (_sys_close_cb) {
        try {
            _sys_close_cb(shared_from_this());
        }
        catch (const std::exception& error) {
            ERROR("system close callback threw: %s", error.what());
        }
        catch (...) {
            ERROR("system close callback threw: unknown exception");
        }
    }
    CloseCb close_cb = _cbs_ptr ? _cbs_ptr->close_snapshot() : CloseCb{};
    if (close_cb) {
        try {
            close_cb(shared_from_this(), close_info);
        }
        catch (const std::exception& error) {
            ERROR("close callback threw: %s", error.what());
        }
        catch (...) {
            ERROR("close callback threw: unknown exception");
        }
    }
}

} // namespace NET
} // namespace GST
