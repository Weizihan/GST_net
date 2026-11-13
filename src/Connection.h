#pragma once

#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "Buffer.h"
#include "CloseInfo.h"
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
    using CloseCb = std::function<void(ConnectionPtr, const CloseInfo&)>;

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
    using CloseCb = std::function<void(ConnectionPtr, const CloseInfo&)>;

    Connection();
    ~Connection();

    bool init(SocketPtr socket, BASE::EventLoop* loop, const ConnectionCallbacks* cbs,
              std::shared_ptr<const Codec> codec, const SendQueueConfig& send_queue_config);
    bool start();

    [[nodiscard]] SendResult send(const std::string& data);

    // 业务主动关闭连接时可以附带自己的错误码和说明。
    void close(int error_code = 0, std::string error_msg = {});

    void handle_read();
    void handle_write();

private:
    using SystemCloseCb = std::function<void(ConnectionPtr)>;

    void handle_event(const BASE::IoContext& context);
    void decode_messages();
    void handle_peer_eof();
    void handle_close(CloseInfo close_info);
    bool is_closed();

    int fd() const;
    void set_sys_close_callback(SystemCloseCb cb);

    BASE::EventLoop* _event_loop = nullptr;
    std::unique_ptr<BASE::IoRegistration> _io_registration;
    SocketPtr _socket;
    Buffer _recv_buf;
    const ConnectionCallbacks* _cbs_ptr = nullptr;
    std::shared_ptr<const Codec> _codec;
    SystemCloseCb _sys_close_cb;

    // 调用线程直写与 EventLoop 排队写共用此锁，完整帧绝不相互交错。
    std::mutex _send_mutex;
    std::deque<Buffer> _pending_send;
    SendQueueConfig _send_queue_config;
    std::size_t _queued_bytes{0};
    bool _closed = false;
    bool _peer_eof = false;
    bool _write_enabled = false;

    // 对端已 EOF、但队列还有没发完的数据：等 handle_write 排空后再真正关闭。
    bool _close_after_write = false;
};

} // namespace NET
} // namespace GST
