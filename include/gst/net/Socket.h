#pragma once

#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <gst/event_loop/NativeHandle.h>

namespace GST {
namespace NET {
class Socket;

using SocketPtr = std::shared_ptr<Socket>;
enum NetType {
    TCP
};

struct SockOption {
    NetType type = TCP;
    int port = 8002;
    // 显式开启 Linux SO_REUSEPORT；默认不共享监听端口。
    bool reuse_port = false;
};

class Socket {
public:
    Socket(int native_fd = -1, std::string logger_name = "gst.net");
    ~Socket();

    int fd() const;
    int local_port() const;
    int socket_error() const;
    const BASE::NativeHandle& native_handle() const noexcept;
    bool init(SockOption opt);
    // 客户端建连:阻塞握手,成功后转 O_NONBLOCK 再交给 EventLoop
    bool connect(const std::string& ip, int port);
    SocketPtr new_client();
    int send(const char* data, std::size_t len);
    int recv(char* data, std::size_t len);
    void close();

private:
    friend class Connection;
    const std::string _logger_name;
    BASE::NativeHandle _native_handle;
    mutable std::mutex _io_mutex;
};

} // namespace NET
} // namespace GST
