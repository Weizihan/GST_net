#pragma once

#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <memory>
#include <mutex>
#include <string>

namespace GST {
namespace BASE { class NativeHandle; }
namespace NET {
class Socket;

using SocketPtr = std::shared_ptr<Socket>;
enum NetType {
    TCP,
    UDP
};

struct SockOption {
    NetType type           = TCP;
    int     port           = 8002;
    int     thread_num     = 4;
    // true: 独占监听端口；false: 使用 Linux SO_REUSEPORT 允许多个监听者共享。
    bool    is_unique_port = true;
    bool    is_block       = false;
};

constexpr int BACK_LOG = 5;

class Socket {
public:
    Socket(int i = -1);
    ~Socket();
    
    int fd() const;
    const BASE::NativeHandle& native_handle() const noexcept;
    bool init(SockOption opt);
    // 客户端建连:阻塞握手,成功后转 O_NONBLOCK 再交给 EventLoop
    bool connect(const std::string& ip, int port);
    std::shared_ptr<Socket> new_client();
    int send(const char* data, size_t len);
    int recv(std::string& msg);
    void close();
private:
    std::unique_ptr<BASE::NativeHandle> _native_handle;
    mutable std::mutex _io_mutex;
    NetType _type;
};

} // namespace NET
} // namespace GST
