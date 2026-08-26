#pragma once

#include <functional>
#include <deque>
#include <string>
#include <memory>
#include <mutex>
#include <string_view>
#include "Socket.h"
#include "Buffer.h"

namespace GST {
namespace BASE {
class EventLoop;
class IoHandle;
struct IoContext;
}
namespace NET {
class Server;
class Connection;
class Codec;
using ConnectionPtr = std::shared_ptr<Connection>;

struct ConnectionCallbacks {
    using MessageCb = std::function<void(ConnectionPtr, std::string)>;
    using CloseCb = std::function<void(ConnectionPtr)>;

    void set_message(MessageCb cb) {
        std::lock_guard<std::mutex> lock(_mutex);
        _message_cb = std::move(cb);
    }

    void set_close(CloseCb cb) {
        std::lock_guard<std::mutex> lock(_mutex);
        _close_cb = std::move(cb);
    }

    MessageCb message_snapshot() const {
        std::lock_guard<std::mutex> lock(_mutex);
        return _message_cb;
    }

    CloseCb close_snapshot() const {
        std::lock_guard<std::mutex> lock(_mutex);
        return _close_cb;
    }

private:
    mutable std::mutex _mutex;
    MessageCb _message_cb;
    CloseCb _close_cb;
};

class Connection : public std::enable_shared_from_this<Connection> {
    friend class Server;
    friend class TcpClient;

public:
    using MessageCb = std::function<void(ConnectionPtr, std::string)>;
    using CloseCb   = std::function<void(ConnectionPtr)>;

    Connection() = default;
    ~Connection();

    bool init(SocketPtr socket, BASE::EventLoop* loop, const ConnectionCallbacks* cbs, Codec* codec);
    bool start();

    bool send(const std::string& data);

    void handle_read();
    void handle_write();
    void handle_close();

private:
    void handle_event(const BASE::IoContext& context);
    bool is_closed();

    int fd() const {
        return _socket ? _socket->fd() : -1;
    }

    void set_sys_close_callback(CloseCb cb) {
        _sys_close_cb = std::move(cb);
    }

    BASE::EventLoop*           _event_loop = nullptr;
    std::unique_ptr<BASE::IoHandle> _io_handle;
    SocketPtr                  _socket;
    Buffer                     _recv_buf;
    Buffer                     _send_buf;
    const ConnectionCallbacks* _cbs_ptr    = nullptr;
    Codec*                     _codec      = nullptr;   // 所有权归 Server,这里只用不持有
    CloseCb                    _sys_close_cb;

    // 外部线程只向 pending 队列提交消息；Socket 和 _send_buf 仍只由
    // 当前 Connection 的串行 EventLoop callback 操作。
    std::mutex                 _send_mutex;
    std::deque<std::string>    _pending_send;
    bool                       _closed = false;
    bool                       _peer_eof = false;

    // 对端已 EOF、但 _send_buf 还有没发完的数据:等 handle_write drain 到 0 再真正关
    bool                       _close_after_write = false;
};

} // namespace NET
} // namespace GST
