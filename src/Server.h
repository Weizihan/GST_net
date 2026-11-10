#pragma once

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>

#include "Connection.h"
#include "Socket.h"

namespace GST {
namespace BASE {
class EventLoop;
class IoHandle;
}
namespace NET {

class Server {
public:
    using ConnectCb = std::function<void(ConnectionPtr)>;
    using MessageCb = Connection::MessageCb;
    using CloseCb = Connection::CloseCb;

    Server();
    ~Server();

    bool init(SockOption opt = {});
    bool run();
    void stop();

    void set_connect_callback(ConnectCb cb);
    void set_message_callback(MessageCb cb);
    void set_close_callback(CloseCb cb);

private:
    void on_new_connection();

    SocketPtr _sock_ptr;
    std::unique_ptr<BASE::EventLoop> _loop;
    std::unique_ptr<BASE::IoHandle> _listen_handle;
    std::mutex _callback_mutex;
    ConnectCb _connect_cb;
    ConnectionCallbacks _shared_cbs;
    std::unique_ptr<Codec> _codec; // 所有连接共享一份无状态 Codec，后续可以替换为自定义协议。
    std::mutex _conn_mutex;
    std::unordered_map<int, ConnectionPtr> _connections;
    std::mutex _run_mutex;
    std::condition_variable _run_cv;
    bool _running = false;
};

} // namespace NET
} // namespace GST
