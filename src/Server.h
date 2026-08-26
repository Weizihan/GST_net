#pragma once

#include <unordered_map>
#include <condition_variable>
#include <mutex>
#include <functional>
#include <string>
#include <memory>

#include "Socket.h"
#include "Connection.h"

namespace GST {
namespace BASE {
class EventLoop;
class IoHandle;
}
}

namespace GST {
namespace NET {

class Server {
public:
    using ConnectCb = std::function<void(ConnectionPtr)>;
    using MessageCb = Connection::MessageCb;
    using CloseCb   = Connection::CloseCb;

    Server();
    ~Server();

    bool init(SockOption opt = {});
    bool run();
    void stop();

    void set_connect_callback(ConnectCb cb) {
        std::lock_guard<std::mutex> lock(_callback_mutex);
        _connect_cb = std::move(cb);
    }

    void set_message_callback(MessageCb cb) {
        _shared_cbs.set_message(std::move(cb));
    }

    void set_close_callback(CloseCb cb) {
        _shared_cbs.set_close(std::move(cb));
    }

private:
    void on_new_connection();

    SocketPtr           _sock_ptr;
    std::unique_ptr<BASE::EventLoop> _loop;
    std::unique_ptr<BASE::IoHandle> _listen_handle;
    std::mutex          _callback_mutex;
    ConnectCb           _connect_cb;
    ConnectionCallbacks _shared_cbs;
    std::unique_ptr<Codec> _codec;   // 全连接共享一份;无状态,未来可换用户自定义协议
    std::mutex          _conn_mutex;
    std::unordered_map<int, ConnectionPtr> _connections;
    std::mutex          _run_mutex;
    std::condition_variable _run_cv;
    bool                _running = false;
};

} // namespace NET
} // namespace GST
