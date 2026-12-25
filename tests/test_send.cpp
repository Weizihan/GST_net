#include <gst/net/Server.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {
std::atomic_int server_fd{-1};
std::atomic_int send_mode{0};
std::atomic_int send_calls{0};
std::atomic_int write_enables{0};
std::atomic_bool write_interest{false};
std::atomic_bool mock_success{false};
std::atomic_bool interrupt_once{false};
std::atomic_size_t mocked_bytes{0};
std::atomic_size_t batch_bytes{0};
std::atomic_size_t max_batch_bytes{0};
std::atomic_int write_batches{0};

void require(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}
void record_write_batch() {
    const std::size_t bytes = batch_bytes.exchange(0);
    if (bytes != 0) {
        ++write_batches;
    }
    std::size_t previous = max_batch_bytes.load();
    while (previous < bytes && !max_batch_bytes.compare_exchange_weak(previous, bytes)) {
    }
}
}

extern "C" ssize_t __real_send(int, const void*, std::size_t, int);
extern "C" int __real_accept4(int, sockaddr*, socklen_t*, int);
extern "C" int __real_epoll_ctl(int, int, int, epoll_event*);
extern "C" ssize_t __wrap_send(int fd, const void* data, std::size_t size, int flags) {
    if (fd == server_fd) {
        ++send_calls;
        const int mode = send_mode.exchange(0);
        if (mode == 1) {
            errno = EAGAIN;
            return -1;
        }
        if (mode == 2) {
            size = std::min<std::size_t>(size, 2);
        }
        if (interrupt_once.exchange(false)) {
            errno = EINTR;
            return -1;
        }
        const ssize_t result = mock_success ? static_cast<ssize_t>(size) : __real_send(fd, data, size, flags);
        if (result > 0) {
            batch_bytes += static_cast<std::size_t>(result);
            if (mock_success) {
                mocked_bytes += static_cast<std::size_t>(result);
            }
        }
        return result;
    }
    return __real_send(fd, data, size, flags);
}
extern "C" int __wrap_accept4(int fd, sockaddr* address, socklen_t* size, int flags) {
    const int accepted = __real_accept4(fd, address, size, flags);
    if (accepted >= 0) {
        server_fd = accepted;
    }
    return accepted;
}
extern "C" int __wrap_epoll_ctl(int epoll, int operation, int fd, epoll_event* event) {
    const int result = __real_epoll_ctl(epoll, operation, fd, event);
    if (fd == server_fd && (operation == EPOLL_CTL_ADD || operation == EPOLL_CTL_MOD) &&
        event != nullptr && result == 0) {
        const bool enabled = (event->events & EPOLLOUT) != 0;
        if (!write_interest.exchange(enabled) && enabled) {
            ++write_enables;
        }
    }
    if (fd == server_fd && (operation == EPOLL_CTL_MOD || operation == EPOLL_CTL_DEL) && result == 0) {
        record_write_batch();
    }
    return result;
}

namespace {
bool send_all(int fd, const char* data, std::size_t size) {
    while (size != 0) {
        const ssize_t sent = ::send(fd, data, size, MSG_NOSIGNAL);
        if (sent > 0) {
            data += sent;
            size -= static_cast<std::size_t>(sent);
        } else if (sent >= 0 || errno != EINTR) {
            return false;
        }
    }
    return true;
}
bool receive_all(int fd, char* data, std::size_t size) {
    while (size != 0) {
        const ssize_t received = ::recv(fd, data, size, 0);
        if (received > 0) {
            data += received;
            size -= static_cast<std::size_t>(received);
        } else if (received >= 0 || errno != EINTR) {
            return false;
        }
    }
    return true;
}
std::string receive_frame(int fd) {
    std::uint32_t size = 0;
    require(receive_all(fd, reinterpret_cast<char*>(&size), sizeof(size)), "frame header");
    size = ntohl(size);
    require(size < 1024 * 1024, "no interleaved or corrupted frame header");
    std::string body(size, '\0');
    require(receive_all(fd, body.data(), body.size()), "frame body");
    return body;
}
int connect_raw(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    require(fd >= 0, "raw socket");
    timeval timeout{3, 0};
    require(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0, "read timeout");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    require(::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0, "raw connect");
    const std::uint32_t length = htonl(1);
    require(send_all(fd, reinterpret_cast<const char*>(&length), sizeof(length)) &&
            send_all(fd, "!", 1), "trigger frame");
    return fd;
}
}

int main(int argc, char** argv) {
    require(argc == 2, "test case argument");
    const std::string which = argv[1];
    ServerConfig config;
    config.port = 0;
    if (which == "limit_before_write") {
        config.send_queue.max_queued_bytes = 8;
    }
    Server server(config);
    std::mutex mutex;
    std::condition_variable condition;
    bool callback_done = false;
    server.set_message_callback([&](ConnectionPtr connection, std::string) {
        if (which == "write_budget") {
            // 首次 EAGAIN 后确定性排队 1 MiB；模拟后续写成功，独立验证批次预算。
            send_mode = 1;
            mock_success = true;
            interrupt_once = true;
            for (int frame = 0; frame < 256; ++frame) {
                require(connection->send(std::string(4092, 'B')).accepted(), "budget frame queued");
            }
        } else if (which == "limit_before_write") {
            require(connection->send(std::string(64, 'X')).code == SendCode::queue_full,
                    "byte limit rejects before direct write");
            connection->close();
        } else {
            if (which == "queued_eagain") {
                send_mode = 1;
            } else if (which == "partial_order" || which == "parallel_order") {
                send_mode = 2;
            }
            require(connection->send("first").accepted(), "first frame accepted");
            if (which == "parallel_order") {
                std::vector<std::thread> producers;
                for (int producer = 0; producer < 4; ++producer) {
                    producers.emplace_back([connection, producer] {
                        for (int message = 0; message < 16; ++message) {
                            require(connection->send(std::string(4096, static_cast<char>('A' + producer))).accepted(),
                                    "parallel complete frame accepted");
                        }
                    });
                }
                for (auto& producer : producers) {
                    producer.join();
                }
            } else if (which != "direct_send") {
                require(connection->send("second").accepted(), "second frame accepted");
            }
        }
        std::lock_guard<std::mutex> lock(mutex);
        callback_done = true;
        condition.notify_all();
    });
    require(server.init(), "send server init");
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    const int client = connect_raw(server.port());
    if (which == "write_budget") {
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while (mocked_bytes != 1024 * 1024 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        require(mocked_bytes == 1024 * 1024, "all queued budget bytes written");
    } else if (which == "limit_before_write") {
        char byte;
        require(::recv(client, &byte, 1, 0) == 0, "rejected frame writes no prefix");
    } else {
        require(receive_frame(client) == "first", "partial first frame precedes new frames");
        if (which == "parallel_order") {
            std::array<int, 4> counts{};
            for (int i = 0; i < 64; ++i) {
                const auto message = receive_frame(client);
                require(message.size() == 4096 && message[0] >= 'A' && message[0] <= 'D', "parallel frame size/id");
                require(std::all_of(message.begin(), message.end(), [&](char byte) {
                    return byte == message[0];
                }), "parallel frame bodies never interleave");
                ++counts[static_cast<std::size_t>(message[0] - 'A')];
            }
            for (int count : counts) {
                require(count == 16, "each producer delivered all frames");
            }
        } else if (which != "direct_send") {
            require(receive_frame(client) == "second", "second queued frame preserved");
        }
    }
    {
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 2s, [&] {
            return callback_done;
        }), "message callback complete");
    }
    server.stop();
    runner.join();
    record_write_batch();
    ::close(client);
    require(run_result, "send server stopped");
    if (which == "direct_send") {
        require(send_calls == 1 && write_enables == 0, "full direct send never enables WRITE");
    } else if (which == "limit_before_write") {
        require(send_calls == 0 && write_enables == 0, "queue_full has no IO side effects");
    } else {
        require(write_enables == 1, "pending frames share one WRITE enable");
    }
    if (which == "write_budget") {
        require(max_batch_bytes == 256 * 1024 && write_batches == 4,
                "one MiB drains in exactly four 256 KiB callbacks, retrying EINTR");
        std::printf("write budget: batches=%d, largest=%zu bytes\n", write_batches.load(), max_batch_bytes.load());
    }
    std::printf("%s: send calls=%d, WRITE enables=%d\n", which.c_str(), send_calls.load(), write_enables.load());
}
