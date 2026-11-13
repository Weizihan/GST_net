#pragma once

#include <cstddef>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>

#include "Connection.h"
#include "SendQueueConfig.h"
#include "Socket.h"

namespace GST {
namespace BASE {
class IoRegistration;
class NativeHandle;
}
namespace NET {

namespace detail {
class EventLoopRuntime;
}

struct ServerConfig {
    NetType type = TCP;
    int port = 8002;
    std::size_t engine_num = 1;
    std::size_t callback_thread_num = 4;
    // 0：按当前 RLIMIT_NOFILE 软上限减 64 自动计算，结果至少为 1。
    std::size_t max_connections = 0;
    bool is_unique_port = true;
    bool is_block = false;
    SendQueueConfig send_queue;
};

class Server {
public:
    using ConnectCb = std::function<void(ConnectionPtr)>;
    using MessageCb = Connection::MessageCb;
    using CloseCb = Connection::CloseCb;

    Server();
    explicit Server(ServerConfig config);
    ~Server();

    bool init();
    bool init(const ServerConfig& config);
    int port() const;
    bool run();
    void stop();

    void set_connect_callback(ConnectCb cb);
    void set_message_callback(MessageCb cb);
    void set_close_callback(CloseCb cb);

private:
    bool init_locked();
    void close_connections();
    BASE::IoRegistration watch_listener();
    void accept_connections(const BASE::IoRegistration& registration);
    void on_new_connection(SocketPtr client);
    void handle_fd_exhaustion(const BASE::IoRegistration& registration);
    void schedule_accept_retry();

    ServerConfig _config;
    SocketPtr _sock_ptr;
    std::shared_ptr<detail::EventLoopRuntime> _runtime;
    std::unique_ptr<BASE::NativeHandle> _reserve_fd;
    std::size_t _max_connections{0};
    std::mutex _callback_mutex;
    ConnectCb _connect_cb;
    ConnectionCallbacks _shared_cbs;
    std::shared_ptr<const Codec> _codec;
    std::mutex _conn_mutex;
    std::unordered_map<int, ConnectionPtr> _connections;
    std::mutex _state_mutex;
    std::condition_variable _state_cv;
    bool _initialized = false;
    bool _running = false;
    std::thread::id _run_thread;
};

} // namespace NET
} // namespace GST
