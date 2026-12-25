#include <gst/event_loop/EventLoop.h>
#include <gst/log/GstLog.h>
#include <gst/net/LengthHeaderCodec.h>
#include <gst/event_loop/NativeHandle.h>
#include <gst/net/Server.h>
#include <gst/net/TcpClient.h>

#include <chrono>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <fcntl.h>

using namespace GST::NET;
using namespace GST::LOG;
using namespace std::chrono_literals;

namespace {
std::atomic_bool fail_poller{false};
}
extern "C" int __real_epoll_create(int);
extern "C" int __wrap_epoll_create(int size) {
    if (fail_poller.exchange(false)) {
        errno = EMFILE;
        return -1;
    }
    return __real_epoll_create(size);
}

namespace {
void require(bool value, const char* message) {
    if (!value) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}
std::string read(const std::filesystem::path& path) {
    std::ifstream input(path);
    require(static_cast<bool>(input), "log file opened");
    return {std::istreambuf_iterator<char>(input), {}};
}
}

int main() {
    char directory[] = "/tmp/gst-net-logging.XXXXXX";
    const char* created = ::mkdtemp(directory);
    require(created != nullptr, "temporary log directory");
    const std::filesystem::path root(created);
    auto logs = get_Instance();
    for (const char* name : {"application", "service.net", "service.client", "service.loop"}) {
        LogConfig config;
        config._logger_name = name;
        config._log_type = LogType::File;
        config._log_format = "%S";
        config._log_target = (root / (std::string(name) + ".log")).string();
        config._natural_rotation = NaturalRotation::None;
        require(logs->init(config), "named file logger");
    }
    std::mutex mutex;
    std::condition_variable condition;
    bool closed = false;
    ServerConfig config;
    config.port = 0;
    config.logger_name = "service.net";
    {
        fail_poller = true;
        Server failed(config);
        require(!failed.init(), "internal Server Loop error");
        ServerConfig missing;
        missing.port = 0;
        missing.logger_name = "missing.net";
        Server silent(missing);
        require(silent.init(), "unregistered internal INFO is silent");
    }
    Server server(config);
    server.set_message_callback([](ConnectionPtr, std::string) {
        throw std::runtime_error("named-server-message");
    });
    require(server.init(), "named Server init");
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    TcpClientConfig client_config;
    client_config.logger_name = "service.client";
    {
        TcpClient failed(std::make_unique<LengthHeaderCodec>(), client_config);
        failed.set_message_callback([](ConnectionPtr, std::string) {
        });
        fail_poller = true;
        require(!failed.connect("127.0.0.1", server.port()), "internal Client Loop error");
    }
    {
        TcpClient client(std::make_unique<LengthHeaderCodec>(), client_config);
        client.set_message_callback([](ConnectionPtr, std::string) {
        });
        client.set_close_callback([&](ConnectionPtr, const CloseInfo&) {
            std::lock_guard<std::mutex> lock(mutex);
            closed = true;
            condition.notify_all();
        });
        require(client.connect("127.0.0.1", server.port()), "named client connect");
        require(client.send("throw").accepted(), "trigger Connection error");
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 3s, [&] {
            return closed;
        }), "named connection closed");
    }
    server.stop();
    runner.join();
    require(run_result, "named Server run");
    {
        TcpClient invalid(nullptr, client_config);
        invalid.set_message_callback([](ConnectionPtr, std::string) {
        });
        require(!invalid.connect("127.0.0.1", 1), "named client error");
        Socket socket(-1, "service.client");
        Socket exclusive;
        SockOption option;
        option.port = 0;
        require(exclusive.init(option), "exclusive port for Socket error");
        option.port = exclusive.local_port();
        require(!socket.init(option), "named Socket bind error");
    }
    GST::BASE::EventLoop loop;
    GST::BASE::EventLoopConfig loop_config;
    loop_config.logger_name = "service.loop";
    require(loop.start(loop_config), "named standalone Loop");
    GST::BASE::NativeHandle regular(::open("/dev/null", O_RDONLY | O_CLOEXEC));
    require(!loop.watch_io(regular, GST::BASE::Event_type::READ_EVENT,
            [](const GST::BASE::IoContext&) {
            }), "Poller logs unpollable descriptor error");
    bool post_finished = false;
    require(loop.post([] {
        throw std::runtime_error("named-loop-post");
    }), "named Loop throwing post");
    require(loop.post([&] {
        std::lock_guard<std::mutex> lock(mutex);
        post_finished = true;
        condition.notify_all();
    }), "post barrier");
    {
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 3s, [&] {
            return post_finished;
        }), "throwing post completed");
    }
    loop.stop();
    require(loop.run(), "named Loop finish");
    require(logs->flush(), "flush named logs");
    const auto app = read(root / "application.log");
    const auto net = read(root / "service.net.log");
    const auto client = read(root / "service.client.log");
    const auto own_loop = read(root / "service.loop.log");
    require(app.empty(), "registered library logs never broadcast into application logger");
    require(net.find("auto max_connections=") != std::string::npos &&
            net.find("new connection fd=") != std::string::npos &&
            net.find("named-server-message") != std::string::npos &&
            net.find("epoll_create failed") != std::string::npos,
            "Server, its Loop and Connection inherit outer name");
    require(client.find("no codec") != std::string::npos && client.find("bind failed") != std::string::npos,
            "TcpClient and Socket inherit outer name");
    require(client.find("epoll_create failed") != std::string::npos, "Client passes name to its Loop");
    require(own_loop.find("epoll_ctl add") != std::string::npos && own_loop.find("callback threw") != std::string::npos,
            "Loop Poller and executor use configured name");
    require(net.find("epoll_ctl add") == std::string::npos, "independent Loop names do not leak");
    // 库没有专用 Logger 时，重要错误只写用户的默认运行日志。
    ServerConfig missing_server;
    missing_server.port = 0;
    missing_server.logger_name = "missing.net";
    {
        fail_poller = true;
        Server failed(missing_server);
        require(!failed.init(), "unregistered Loop error falls back to application");
    }
    TcpClientConfig missing_client;
    missing_client.logger_name = "missing.net";
    {
        TcpClient invalid(nullptr, missing_client);
        invalid.set_message_callback([](ConnectionPtr, std::string) {
        });
        require(!invalid.connect("127.0.0.1", 1), "unregistered Net warning falls back to application");
    }
    require(logs->flush(), "flush fallback logs");
    const auto fallback = read(root / "application.log");
    require(fallback.find("epoll_create failed") != std::string::npos &&
            fallback.find("no codec") != std::string::npos,
            "missing library logger routes important errors to default runtime log");
    require(read(root / "service.net.log") == net &&
            read(root / "service.client.log") == client &&
            read(root / "service.loop.log") == own_loop,
            "fallback never broadcasts into other registered loggers");
    require(logs->shutdown(), "shutdown named logs");
    std::filesystem::remove_all(root);
    std::puts("PASS: named library logging isolation");
}
