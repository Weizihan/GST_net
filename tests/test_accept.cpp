#include <gst/log/GstLog.h>
#include <gst/net/Server.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {
std::atomic_bool fake_limit_enabled{false};
std::atomic<rlim_t> fake_limit{0};
std::atomic_int set_limit_calls{0};
std::atomic_int listener_fd{-1};
std::atomic_int batch_size{0};
std::atomic_int max_batch{0};
std::atomic_bool wrong_accept_flags{false};
std::atomic_int exhaust_once{0};
std::atomic_int reopen_failures{0};
std::atomic_int accept_calls{0};

void require(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}
void record_batch() {
    const int current = batch_size.exchange(0);
    int previous = max_batch.load();
    while (previous < current && !max_batch.compare_exchange_weak(previous, current)) {
    }
}
}

extern "C" int __real_getrlimit(__rlimit_resource_t, rlimit*);
extern "C" int __real_accept4(int, sockaddr*, socklen_t*, int);
extern "C" int __real_open(const char*, int, ...);
extern "C" int __real_epoll_ctl(int, int, int, epoll_event*);
extern "C" int __real_listen(int, int);

extern "C" int __wrap_getrlimit(__rlimit_resource_t resource, rlimit* limit) {
    if (resource == RLIMIT_NOFILE && fake_limit_enabled) {
        limit->rlim_cur = fake_limit;
        limit->rlim_max = fake_limit;
        return 0;
    }
    return __real_getrlimit(resource, limit);
}
extern "C" int __wrap_setrlimit(__rlimit_resource_t, const rlimit*) {
    ++set_limit_calls;
    errno = EPERM;
    return -1;
}
extern "C" int __wrap_listen(int fd, int backlog) {
    listener_fd = fd;
    require(backlog == SOMAXCONN, "SOMAXCONN backlog");
    return __real_listen(fd, backlog);
}
extern "C" int __wrap_accept4(int fd, sockaddr* address, socklen_t* length, int flags) {
    ++accept_calls;
    const int error = exhaust_once.exchange(0);
    if (error != 0) {
        reopen_failures = 2;
        errno = error;
        return -1;
    }
    const int result = __real_accept4(fd, address, length, flags);
    if (result >= 0 && fd == listener_fd) {
        ++batch_size;
        if ((flags & (SOCK_NONBLOCK | SOCK_CLOEXEC)) != (SOCK_NONBLOCK | SOCK_CLOEXEC)) {
            wrong_accept_flags = true;
        }
    }
    return result;
}
extern "C" int __wrap_open(const char* path, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list arguments;
        va_start(arguments, flags);
        mode = static_cast<mode_t>(va_arg(arguments, int));
        va_end(arguments);
    }
    if (std::strcmp(path, "/dev/null") == 0 && reopen_failures > 0) {
        --reopen_failures;
        errno = EMFILE;
        return -1;
    }
    return __real_open(path, flags, mode);
}
extern "C" int __wrap_epoll_ctl(int epoll, int operation, int fd, epoll_event* event) {
    if (fd == listener_fd && operation == EPOLL_CTL_MOD) {
        record_batch();
    }
    return __real_epoll_ctl(epoll, operation, fd, event);
}

namespace {
class Capture {
public:
    Capture();
    ~Capture();
    std::string finish();
private:
    int _saved{-1};
    int _read{-1};
};
Capture::Capture() {
    int descriptors[2];
    require(::pipe(descriptors) == 0, "stdout pipe");
    std::fflush(stdout);
    _saved = ::dup(STDOUT_FILENO);
    _read = descriptors[0];
    require(_saved >= 0 && ::dup2(descriptors[1], STDOUT_FILENO) >= 0, "capture stdout");
    ::close(descriptors[1]);
    GST::LOG::LogConfig log;
    log._logger_name = "gst.net";
    log._log_type = GST::LOG::LogType::Console;
    log._log_level = GST::LOG::LOG_LEVEL::LEVEL_INFO;
    log._log_format = "[%L] %S";
    require(GST::LOG::get_Instance()->init(log), "named logger init");
}
Capture::~Capture() {
    if (_saved >= 0) {
        finish();
    }
}
std::string Capture::finish() {
    GST::LOG::get_Instance()->shutdown();
    std::fflush(stdout);
    ::dup2(_saved, STDOUT_FILENO);
    ::close(_saved);
    _saved = -1;
    std::string result;
    char buffer[1024];
    ssize_t size = 0;
    while ((size = ::read(_read, buffer, sizeof(buffer))) > 0) {
        result.append(buffer, static_cast<std::size_t>(size));
    }
    ::close(_read);
    _read = -1;
    return result;
}

void limit_test(const std::string& which) {
    rlimit before{};
    require(__real_getrlimit(RLIMIT_NOFILE, &before) == 0, "real fd limit before");
    Capture capture;
    fake_limit_enabled = true;
    if (which == "explicit_limit") {
        fake_limit = 256;
        ServerConfig config;
        config.port = 0;
        config.max_connections = 193;
        Server server;
        require(!server.init(config), "explicit limit above margin is rejected");
        config.max_connections = std::numeric_limits<std::size_t>::max();
        require(!server.init(config), "explicit addition cannot overflow");
        config.max_connections = 192;
        require(server.init(config), "explicit exact boundary is accepted");
    } else {
        const std::vector<rlim_t> limits = which == "infinite_limit" ?
            std::vector<rlim_t>{RLIM_INFINITY} : std::vector<rlim_t>{256, 64, 40};
        for (rlim_t limit : limits) {
            fake_limit = limit;
            ServerConfig config;
            config.port = 0;
            Server server(config);
            require(server.init(), "auto limit init");
        }
    }
    fake_limit_enabled = false;
    const std::string log = capture.finish();
    if (which == "explicit_limit") {
        require(log.find("soft limit=256") != std::string::npos &&
                log.find("ulimit -n") != std::string::npos &&
                log.find("reduce max_connections") != std::string::npos,
                "limit diagnostic includes current limit and both remedies");
    } else if (which == "infinite_limit") {
        const auto expected = std::numeric_limits<std::size_t>::max() - 64;
        require(log.find("auto max_connections=" + std::to_string(expected)) != std::string::npos,
                "infinite limit is represented without overflow");
    } else {
        require(log.find("[INFO] auto max_connections=192") != std::string::npos &&
                log.find("[INFO] auto max_connections=1") != std::string::npos,
                "auto computed limits logged on gst.net at INFO");
    }
    rlimit after{};
    require(__real_getrlimit(RLIMIT_NOFILE, &after) == 0 && after.rlim_cur == before.rlim_cur &&
            after.rlim_max == before.rlim_max && set_limit_calls == 0,
            "library never changes the process fd limit");
}

int connect_raw(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    require(fd >= 0, "raw socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    const int result = ::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    require(result == 0 || errno == EINPROGRESS, "raw nonblocking connect");
    return fd;
}

void connections_test(const std::string& which) {
    ServerConfig config;
    config.port = 0;
    if (which == "connection_cap") {
        config.max_connections = 2;
    }
    Server server(config);
    std::mutex mutex;
    std::condition_variable condition;
    int accepted = 0;
    server.set_message_callback([](ConnectionPtr, std::string) {
    });
    server.set_connect_callback([&](ConnectionPtr) {
        std::lock_guard<std::mutex> lock(mutex);
        ++accepted;
        condition.notify_all();
    });
    require(server.init(), "accept server init");
    const bool backoff = which == "emfile_backoff" || which == "enfile_backoff";
    const int count = which == "burst" ? 1000 : 3;
    std::vector<int> clients;
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < count; ++i) {
        clients.push_back(connect_raw(server.port()));
    }
    if (backoff) {
        exhaust_once = which == "emfile_backoff" ? EMFILE : ENFILE;
    }
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    const int expected = which == "burst" ? 1000 : 2;
    {
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 2s, [&] {
            return accepted == expected;
        }), "expected connections accepted");
    }
    const double elapsed = std::chrono::duration<double, std::milli>(
        std::chrono::steady_clock::now() - start).count();
    if (which == "burst") {
        require(elapsed < 1000, "1000 connections accepted within 1 second");
    } else if (backoff) {
        require(elapsed >= 180 && accept_calls < 12 && reopen_failures == 0,
                "fd reopening failure pauses accept until Timer retries, without spinning");
    } else {
        pollfd closed{clients.back(), POLLIN, 0};
        require(::poll(&closed, 1, 1000) == 1, "excess connection closed");
        char byte;
        const ssize_t result = ::recv(clients.back(), &byte, 1, 0);
        require(result == 0 || (result < 0 && errno == ECONNRESET), "over-limit peer sees close");
    }
    server.stop();
    runner.join();
    record_batch();
    for (int client : clients) {
        ::close(client);
    }
    require(run_result && !wrong_accept_flags, "clean stop and accept4 flags");
    require(max_batch <= 64, "each accept callback has a 64-connection budget");
    if (which == "burst") {
        require(max_batch == 64, "accept drains more than one connection per event");
    }
    std::printf("%s: accepted=%d, elapsed=%.3f ms, largest batch=%d, accept calls=%d\n",
                which.c_str(), accepted, elapsed, max_batch.load(), accept_calls.load());
}
}

int main(int argc, char** argv) {
    require(argc == 2, "test case argument");
    const std::string which = argv[1];
    if (which == "auto_limit" || which == "explicit_limit" || which == "infinite_limit") {
        limit_test(which);
    } else {
        connections_test(which);
    }
    std::printf("PASS: %s\n", which.c_str());
}
