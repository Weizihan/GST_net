#pragma once

#include <cstddef>
#include <memory>
#include <mutex>
#include <string>

namespace GST {
namespace BASE {
class NativeHandle;
}
namespace NET {
class Socket;

using SocketPtr = std::shared_ptr<Socket>;
enum NetType {
    TCP,
    UDP
};

struct SockOption {
    NetType type = TCP;
    int port = 8002;
    // true: 独占监听端口；false: 使用 Linux SO_REUSEPORT 允许多个监听者共享。
    bool is_unique_port = true;
    bool is_block = false;
};

class Socket {
public:
    Socket(int native_fd = -1);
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
    int recv(std::string& msg);
    void close();

private:
    std::unique_ptr<BASE::NativeHandle> _native_handle;
    mutable std::mutex _io_mutex;
    NetType _type;
};

} // namespace NET
} // namespace GST
