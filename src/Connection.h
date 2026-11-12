#pragma once

#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "Buffer.h"
#include "SendQueueConfig.h"
#include "SendResult.h"
#include "Socket.h"

namespace GST {
namespace BASE {
class EventLoop;
class IoRegistration;
struct IoContext;
}
namespace NET {
class Server;
class TcpClient;
class Connection;
class Codec;
using ConnectionPtr = std::shared_ptr<Connection>;

struct ConnectionCallbacks {
    using MessageCb = std::function<void(ConnectionPtr, std::string)>;
    using CloseCb = std::function<void(ConnectionPtr)>;

    void set_message(MessageCb cb);
    void set_close(CloseCb cb);
    MessageCb message_snapshot() const;
    CloseCb close_snapshot() const;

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
    using CloseCb = std::function<void(ConnectionPtr)>;

    Connection();
    ~Connection();

    bool init(SocketPtr socket, BASE::EventLoop* loop, const ConnectionCallbacks* cbs,
              Codec* codec, const SendQueueConfig& send_queue_config);
    bool start();

    [[nodiscard]] SendResult send(const std::string& data);

    void handle_read();
    void handle_write();
    void handle_close();

private:
    void handle_event(const BASE::IoContext& context);
    bool is_closed();

    int fd() const;
    void set_sys_close_callback(CloseCb cb);

    BASE::EventLoop* _event_loop = nullptr;
    std::unique_ptr<BASE::IoRegistration> _io_registration;
    SocketPtr _socket;
    Buffer _recv_buf;
    const ConnectionCallbacks* _cbs_ptr = nullptr;
    Codec* _codec = nullptr; // 所有权归 Server，这里只使用，不持有。
    CloseCb _sys_close_cb;

    // send 在调用线程完成编码，再把完整帧提交到 pending 队列；Socket 只由
    // 当前 Connection 的串行 EventLoop callback 写入。
    std::mutex _send_mutex;
    std::deque<Buffer> _pending_send;
    SendQueueConfig _send_queue_config;
    std::size_t _queued_bytes{0};
    bool _closed = false;
    bool _peer_eof = false;

    // 对端已 EOF、但队列还有没发完的数据：等 handle_write 排空后再真正关闭。
    bool _close_after_write = false;
};

} // namespace NET
} // namespace GST
