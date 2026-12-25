#include <gst/net/Buffer.h>
#include <gst/net/Codec.h>
#include <gst/net/LengthHeaderCodec.h>
#include <gst/net/Server.h>
#include <gst/net/TcpClient.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {
std::atomic_int tracked_fd{-1};
std::atomic_bool track_client{false};
std::atomic_bool fragment_reads{false};
std::atomic_bool interrupt_once{false};
std::atomic_bool force_gap{false};
std::atomic_bool gap_observed{false};
std::atomic_bool mocked_input{false};
std::string input;
std::atomic_size_t input_offset{0};
std::atomic_size_t batch_bytes{0};
std::atomic_size_t max_batch_bytes{0};
std::atomic_size_t largest_request{0};
std::atomic_int read_batches{0};

void require(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}
void record_max(std::atomic_size_t& target, std::size_t value) {
    std::size_t previous = target.load();
    while (previous < value && !target.compare_exchange_weak(previous, value)) {
    }
}
void record_batch() {
    const std::size_t bytes = batch_bytes.exchange(0);
    if (bytes != 0) {
        ++read_batches;
    }
    record_max(max_batch_bytes, bytes);
}
}

extern "C" ssize_t __real_recv(int, void*, std::size_t, int);
extern "C" int __real_accept4(int, sockaddr*, socklen_t*, int);
extern "C" int __real_connect(int, const sockaddr*, socklen_t);
extern "C" int __real_epoll_ctl(int, int, int, epoll_event*);
extern "C" int __wrap_connect(int fd, const sockaddr* address, socklen_t size) {
    const int result = __real_connect(fd, address, size);
    if (track_client && result == 0) {
        tracked_fd = fd;
    }
    return result;
}
extern "C" int __wrap_accept4(int fd, sockaddr* address, socklen_t* size, int flags) {
    const int accepted = __real_accept4(fd, address, size, flags);
    if (!track_client && accepted >= 0) {
        tracked_fd = accepted;
    }
    return accepted;
}
extern "C" ssize_t __wrap_recv(int fd, void* data, std::size_t size, int flags) {
    if (fd != tracked_fd) {
        return __real_recv(fd, data, size, flags);
    }
    record_max(largest_request, size);
    if (interrupt_once.exchange(false)) {
        errno = EINTR;
        return -1;
    }
    if (force_gap.exchange(false)) {
        gap_observed = true;
        errno = EAGAIN;
        return -1;
    }
    ssize_t result = 0;
    if (mocked_input) {
        const std::size_t offset = input_offset.load();
        if (offset == input.size()) {
            char trigger[8];
            __real_recv(fd, trigger, sizeof(trigger), MSG_DONTWAIT);
            errno = EAGAIN;
            return -1;
        }
        size = std::min(size, input.size() - offset);
        std::memcpy(data, input.data() + offset, size);
        input_offset += size;
        result = static_cast<ssize_t>(size);
    } else {
        if (fragment_reads) {
            size = std::min<std::size_t>(size, 1);
        }
        result = __real_recv(fd, data, size, flags);
    }
    if (result > 0) {
        batch_bytes += static_cast<std::size_t>(result);
    }
    return result;
}
extern "C" int __wrap_epoll_ctl(int epoll, int operation, int fd, epoll_event* event) {
    const int result = __real_epoll_ctl(epoll, operation, fd, event);
    if (result == 0 && fd == tracked_fd && (operation == EPOLL_CTL_MOD || operation == EPOLL_CTL_DEL)) {
        record_batch();
    }
    return result;
}

namespace {
std::string frame(const std::string& body) {
    const std::uint32_t length = htonl(static_cast<std::uint32_t>(body.size()));
    std::string wire(reinterpret_cast<const char*>(&length), sizeof(length));
    wire += body;
    return wire;
}
void send_all(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent != data.size()) {
        const ssize_t amount = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (amount > 0) {
            sent += static_cast<std::size_t>(amount);
        } else if (amount >= 0 || errno != EINTR) {
            require(false, "raw peer send");
        }
    }
}
int listener(int& port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    require(fd >= 0, "raw listener socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    require(::bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0 &&
            ::listen(fd, 4) == 0, "raw listener bind/listen");
    socklen_t size = sizeof(address);
    require(::getsockname(fd, reinterpret_cast<sockaddr*>(&address), &size) == 0, "raw listener port");
    port = ntohs(address.sin_port);
    return fd;
}
int connect_raw(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    require(fd >= 0, "raw client socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    require(::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0, "raw client connect");
    return fd;
}

void buffer_shrink() {
    Buffer buffer(0);
    buffer.write(nullptr, 0);
    require(buffer.peek().empty(), "zero-size Buffer");
    buffer.write(std::string(8 * 1024 * 1024, 'x'));
    const std::size_t peak = buffer.capacity();
    buffer.consume(buffer.readable_bytes() - 3);
    buffer.shrink();
    require(buffer.peek() == "xxx" && buffer.capacity() == 1024, "shrink preserves unread suffix");
    buffer.write(std::string("tail"));
    require(buffer.peek() == "xxxtail", "compacted Buffer remains writable");
    buffer.consume(buffer.readable_bytes());
    require(buffer.peek().empty(), "Buffer consume resets indices");
    std::printf("Buffer capacity: %zu -> %zu bytes\n", peak, buffer.capacity());
}

void read_budget(bool stop_early) {
    const std::string wire = frame(std::string(4092, 'R'));
    for (int i = 0; i < 256; ++i) {
        input += wire;
    }
    mocked_input = true;
    interrupt_once = true;
    ServerConfig config;
    config.port = 0;
    Server server(config);
    std::mutex mutex;
    std::condition_variable condition;
    int messages = 0;
    server.set_message_callback([&](ConnectionPtr, std::string body) {
        require(body == std::string(4092, 'R'), "budget frame integrity");
        std::lock_guard<std::mutex> lock(mutex);
        ++messages;
        condition.notify_all();
        if (stop_early) {
            server.stop();
        }
    });
    require(server.init(), "read budget server init");
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    const int client = connect_raw(server.port());
    send_all(client, "!");
    {
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 3s, [&] {
            return messages == (stop_early ? 1 : 256);
        }), "all budget messages received");
    }
    server.stop();
    runner.join();
    record_batch();
    ::close(client);
    if (stop_early) {
        require(run_result && messages == 1 && input_offset == 64 * 1024,
                "stop in first message prevents remaining batch callbacks and reads");
    } else {
        require(run_result && max_batch_bytes == 256 * 1024 && read_batches == 4 &&
                largest_request <= 64 * 1024, "one MiB received in four 256 KiB callbacks");
    }
    std::printf("read budget: batches=%d, largest=%zu bytes\n", read_batches.load(), max_batch_bytes.load());
}

class StuckCodec final : public Codec {
public:
    std::size_t max_frame_size() const noexcept override;
    Buffer encode(const std::string& message) const override;
    DecodeResult decode(Buffer&) const override;
};
std::size_t StuckCodec::max_frame_size() const noexcept {
    return 8;
}
Buffer StuckCodec::encode(const std::string& message) const {
    Buffer result;
    result.write(message);
    return result;
}
DecodeResult StuckCodec::decode(Buffer&) const {
    return {DecodeStatus::NEED_MORE, {}};
}

struct ShrinkState {
    std::atomic_bool large_seen{false};
    std::atomic_bool shrunk{false};
    std::atomic_size_t large_capacity{0};
    std::atomic_size_t small_capacity{0};
};
class InspectCodec final : public Codec {
public:
    explicit InspectCodec(ShrinkState& state);
    std::size_t max_frame_size() const noexcept override;
    Buffer encode(const std::string& message) const override;
    DecodeResult decode(Buffer& buffer) const override;
private:
    ShrinkState& _state;
    LengthHeaderCodec _codec;
};
InspectCodec::InspectCodec(ShrinkState& state)
    : _state(state) {
}
std::size_t InspectCodec::max_frame_size() const noexcept {
    return _codec.max_frame_size();
}
Buffer InspectCodec::encode(const std::string& message) const {
    return _codec.encode(message);
}
DecodeResult InspectCodec::decode(Buffer& buffer) const {
    auto decoded = _codec.decode(buffer);
    if (decoded.status == DecodeStatus::OK) {
        if (decoded.message.size() > 64 * 1024) {
            _state.large_capacity = buffer.capacity();
            _state.large_seen = true;
            // 在下一次小帧前确定性出现 EAGAIN，验证连接会回收大缓冲。
            force_gap = true;
        } else if (_state.large_seen) {
            _state.small_capacity = buffer.capacity();
            _state.shrunk = buffer.capacity() <= 64 * 1024;
        }
    }
    return decoded;
}

void peer_test(const std::string& which) {
    track_client = true;
    fragment_reads = which == "fragmented_frame" || which == "oversized_frame" || which == "empty_frame";
    interrupt_once = true;
    ShrinkState shrink;
    std::unique_ptr<Codec> codec;
    std::string wire;
    if (which == "stuck_frame") {
        codec = std::make_unique<StuckCodec>();
        wire.assign(16, 'X');
    } else if (which == "shrink_after_large") {
        codec = std::make_unique<InspectCodec>(shrink);
        wire = frame(std::string(8 * 1024 * 1024, 'L'));
    } else if (which == "empty_frame") {
        codec = std::make_unique<LengthHeaderCodec>(0);
        wire = frame("");
    } else {
        codec = std::make_unique<LengthHeaderCodec>(32);
        wire = frame(std::string(which == "oversized_frame" ? 33 : 32, 'F'));
    }
    int port = 0;
    const int raw_listener = listener(port);
    std::thread peer([&] {
        const int accepted = ::accept(raw_listener, nullptr, nullptr);
        require(accepted >= 0, "raw peer accept");
        send_all(accepted, wire);
        if (which == "shrink_after_large") {
            const auto deadline = std::chrono::steady_clock::now() + 3s;
            while (!gap_observed && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            require(gap_observed, "large frame reaches EAGAIN before next small frame");
            send_all(accepted, frame("small"));
        }
        ::shutdown(accepted, SHUT_WR);
        ::close(accepted);
    });
    std::mutex mutex;
    std::condition_variable condition;
    int messages = 0;
    bool closed = false;
    CloseInfo close_info;
    TcpClient client(std::move(codec));
    client.set_message_callback([&](ConnectionPtr, std::string message) {
        if (which == "fragmented_frame") {
            require(message == std::string(32, 'F'), "fragmented exact-limit frame");
        } else if (which == "empty_frame") {
            require(message.empty(), "zero-length body is a valid frame");
        }
        std::lock_guard<std::mutex> lock(mutex);
        ++messages;
    });
    client.set_close_callback([&](ConnectionPtr, const CloseInfo& info) {
        std::lock_guard<std::mutex> lock(mutex);
        close_info = info;
        closed = true;
        condition.notify_all();
    });
    require(client.connect("127.0.0.1", port), "bounded codec client connect");
    {
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 3s, [&] {
            return closed;
        }), "bounded read reaches close");
    }
    peer.join();
    ::close(raw_listener);
    if (which == "stuck_frame" || which == "oversized_frame") {
        require(messages == 0 && close_info.code == CloseCode::protocol_error,
                "invalid or over-limit frame closes only its connection");
        require(largest_request <= (which == "stuck_frame" ? 8u : 36u), "recv request respects codec bound");
    } else if (which == "fragmented_frame" || which == "empty_frame") {
        require(messages == 1 && close_info.code == CloseCode::peer_closed &&
                largest_request <= (which == "empty_frame" ? 4u : 36u),
                "exact-limit fragmented frame survives EINTR and EOF");
    } else {
        require(messages == 2 && close_info.code == CloseCode::peer_closed && shrink.shrunk,
                "large frame and following small frame survive budget/EOF and shrink");
        std::printf("connection Buffer capacity: %zu -> %zu bytes\n",
                    shrink.large_capacity.load(), shrink.small_capacity.load());
    }
}
}

int main(int argc, char** argv) {
    require(argc == 2, "test case argument");
    const std::string which = argv[1];
    if (which == "buffer_shrink") {
        buffer_shrink();
    } else if (which == "read_budget" || which == "stop_during_batch") {
        read_budget(which == "stop_during_batch");
    } else {
        peer_test(which);
    }
    std::printf("PASS: %s\n", which.c_str());
}
