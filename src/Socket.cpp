#include <gst/net/Socket.h>

#include <gst/log/GstLog.h>

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <utility>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

namespace GST {
namespace NET {
namespace {

constexpr int default_backlog = SOMAXCONN;

bool set_nonblocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    return flags >= 0 && ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

} // namespace

Socket::Socket(int native_fd, std::string logger_name)
    : _logger_name(std::move(logger_name)), _native_handle(native_fd) {
}

Socket::~Socket() = default;

bool Socket::init(SockOption opt) {
    if (opt.type != NetType::TCP) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "unsupported network type");
        return false;
    }

    _native_handle.reset(::socket(AF_INET, SOCK_STREAM, 0));
    if (!_native_handle.valid()) {
        return false;
    }

    int enable = 1;
    if (::setsockopt(fd(), SOL_SOCKET, SO_REUSEADDR,
                     &enable, sizeof(enable)) != 0) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "setsockopt SO_REUSEADDR failed: %s", std::strerror(errno));
        _native_handle.reset();
        return false;
    }
    if (opt.reuse_port &&
        ::setsockopt(fd(), SOL_SOCKET, SO_REUSEPORT,
                     &enable, sizeof(enable)) != 0) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "setsockopt SO_REUSEPORT failed: %s", std::strerror(errno));
        _native_handle.reset();
        return false;
    }
    // 批量 accept 必须在队列耗尽时返回 EAGAIN，不能等待下一条连接。
    if (!set_nonblocking(fd())) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "set listener nonblocking failed: %s", std::strerror(errno));
        _native_handle.reset();
        return false;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(opt.port);

    int ret = ::bind(fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (ret < 0) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "bind failed: %s", std::strerror(errno));
        _native_handle.reset();
        return false;
    }

    ret = ::listen(fd(), default_backlog);
    if (ret < 0) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "listen failed: %s", std::strerror(errno));
        _native_handle.reset();
        return false;
    }

    return _native_handle.valid();
}

int Socket::fd() const {
    std::lock_guard<std::mutex> lock(_io_mutex);
    return _native_handle.native_fd();
}

int Socket::local_port() const {
    std::lock_guard<std::mutex> lock(_io_mutex);
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    if (::getsockname(
            _native_handle.native_fd(),
            reinterpret_cast<sockaddr*>(&address),
            &length) != 0) {
        return -1;
    }
    return static_cast<int>(ntohs(address.sin_port));
}

int Socket::socket_error() const {
    std::lock_guard<std::mutex> lock(_io_mutex);
    int error_code = 0;
    socklen_t length = sizeof(error_code);
    if (::getsockopt(
            _native_handle.native_fd(),
            SOL_SOCKET,
            SO_ERROR,
            &error_code,
            &length) != 0) {
        return errno;
    }
    return error_code;
}

const BASE::NativeHandle& Socket::native_handle() const noexcept {
    return _native_handle;
}

bool Socket::connect(const std::string& ip, int port) {
    // 必须阻塞态建 socket:非阻塞 fd 调 connect 会立刻返 EINPROGRESS,就被迫走异步那套了
    _native_handle.reset(::socket(AF_INET, SOCK_STREAM, 0));
    if (!_native_handle.valid()) {
        return false;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
        _native_handle.reset();
        return false;
    }

    // 对端不可达时会阻塞到内核 SYN 重试耗尽(默认约两分钟),超时控制等定时器就位再做
    if (::connect(fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "connect %s:%d failed: %s", ip.c_str(), port, std::strerror(errno));
        _native_handle.reset();
        return false;
    }

    // 握手完成后才转非阻塞:EventLoop 监听的 fd 必须 O_NONBLOCK
    if (!set_nonblocking(fd())) {
        GST_WARN(GST::LOG::LoggerRef(_logger_name), "set connected socket nonblocking failed: %s", std::strerror(errno));
        _native_handle.reset();
        return false;
    }
    return true;
}

SocketPtr Socket::new_client() {
    std::lock_guard<std::mutex> lock(_io_mutex);
    sockaddr_in client_addr{};
    socklen_t client_len = sizeof(client_addr);
    const int client_fd = ::accept4(_native_handle.native_fd(),
        reinterpret_cast<sockaddr*>(&client_addr), &client_len, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (client_fd < 0) {
        return nullptr;
    }

    auto client_socket = std::make_shared<Socket>(client_fd, _logger_name);
    return client_socket;
}

int Socket::send(const char* data, std::size_t len) {
    std::lock_guard<std::mutex> lock(_io_mutex);
    // MSG_NOSIGNAL:对端已断时让 send 返回 -1/EPIPE,而不是发 SIGPIPE 杀整个进程
    return ::send(_native_handle.native_fd(), data, len, MSG_NOSIGNAL);
}

int Socket::recv(char* data, std::size_t len) {
    std::lock_guard<std::mutex> lock(_io_mutex);
    return ::recv(_native_handle.native_fd(), data, len, 0);
}

void Socket::close() {
    std::lock_guard<std::mutex> lock(_io_mutex);
    _native_handle.reset();
}
} // namespace NET
} // namespace GST
