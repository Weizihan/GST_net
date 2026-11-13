#include <gst/net/Codec.h>
#include <gst/net/LengthHeaderCodec.h>
#include <gst/net/Server.h>
#include <gst/net/TcpClient.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <sys/wait.h>
#include <unistd.h>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {
void require(bool result, const char* message) {
    if (!result) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}

class Gate {
public:
    void open();
    bool wait(std::chrono::milliseconds timeout = 2s);
private:
    std::mutex _mutex;
    std::condition_variable _condition;
    bool _open{false};
};

void Gate::open() {
    std::lock_guard<std::mutex> lock(_mutex);
    _open = true;
    _condition.notify_all();
}
bool Gate::wait(std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(_mutex);
    return _condition.wait_for(lock, timeout, [&] {
        return _open;
    });
}

class EchoServer {
public:
    EchoServer();
    ~EchoServer();
    Server server;
private:
    std::thread _runner;
};

EchoServer::EchoServer() {
    ServerConfig config;
    config.port = 0;
    server.set_message_callback([](ConnectionPtr connection, std::string message) {
        (void)connection->send(message);
    });
    require(server.init(config), "echo server init");
    _runner = std::thread([&] {
        require(server.run(), "echo server run");
    });
}
EchoServer::~EchoServer() {
    server.stop();
    _runner.join();
}

class CountingCodec final : public Codec {
public:
    explicit CountingCodec(std::atomic_bool& destroyed);
    ~CountingCodec() override;
    std::size_t max_frame_size() const noexcept override;
    Buffer encode(const std::string& message) const override;
    DecodeResult decode(Buffer& buffer) const override;
private:
    std::atomic_bool& _destroyed;
    LengthHeaderCodec _codec;
};

CountingCodec::CountingCodec(std::atomic_bool& destroyed)
    : _destroyed(destroyed) {
}
CountingCodec::~CountingCodec() {
    _destroyed = true;
}
std::size_t CountingCodec::max_frame_size() const noexcept {
    return _codec.max_frame_size();
}
Buffer CountingCodec::encode(const std::string& message) const {
    return _codec.encode(message);
}
DecodeResult CountingCodec::decode(Buffer& buffer) const {
    return _codec.decode(buffer);
}

void client_barrier() {
    EchoServer echo;
    std::atomic_bool codec_destroyed{false};
    Gate entered;
    Gate release;
    Gate destroying;
    Gate destroyed;
    ConnectionPtr retained;
    auto client = std::make_unique<TcpClient>(std::make_unique<CountingCodec>(codec_destroyed));
    client->set_message_callback([&](ConnectionPtr connection, std::string) {
        retained = std::move(connection);
        entered.open();
        require(release.wait(), "release client callback");
    });
    require(client->connect("127.0.0.1", echo.server.port()), "client connect");
    require(client->send("barrier").accepted(), "client send");
    require(entered.wait(), "client callback entered");
    std::thread deleter([owned = std::move(client), &destroying, &destroyed]() mutable {
        destroying.open();
        owned.reset();
        destroyed.open();
    });
    require(destroying.wait(), "client destruction began");
    require(!destroyed.wait(30ms), "client destructor must wait for callback");
    release.open();
    deleter.join();
    require(destroyed.wait(), "client destruction completed");
    require(retained && retained->send("closed").code == SendCode::connection_closed,
            "retained client connection is closed");
    require(!codec_destroyed, "retained connection owns codec");
    retained.reset();
    require(codec_destroyed, "codec released with last connection");
}

void server_barrier() {
    auto server = std::make_unique<Server>();
    ServerConfig config;
    config.port = 0;
    Gate entered;
    Gate release;
    Gate destroying;
    Gate destroyed;
    ConnectionPtr retained;
    server->set_message_callback([&](ConnectionPtr connection, std::string) {
        retained = std::move(connection);
        entered.open();
        require(release.wait(), "release server callback");
    });
    require(server->init(config), "server init");
    const int port = server->port();
    Server* raw_server = server.get();
    std::thread runner([raw_server] {
        require(raw_server->run(), "server run");
    });
    TcpClient client(std::make_unique<LengthHeaderCodec>());
    client.set_message_callback([](ConnectionPtr, std::string) {
    });
    require(client.connect("127.0.0.1", port), "server barrier connect");
    require(client.send("barrier").accepted(), "server barrier send");
    require(entered.wait(), "server callback entered");
    std::thread deleter([owned = std::move(server), &destroying, &destroyed]() mutable {
        destroying.open();
        owned.reset();
        destroyed.open();
    });
    require(destroying.wait(), "server destruction began");
    require(!destroyed.wait(30ms), "server destructor must wait for callback");
    release.open();
    runner.join();
    deleter.join();
    require(destroyed.wait(), "server destruction completed");
    require(retained && retained->send("closed").code == SendCode::connection_closed,
            "retained server connection is closed");
}

void own_destruction(const std::string& which) {
    int output[2];
    require(::pipe(output) == 0, "diagnostic pipe");
    const pid_t child = ::fork();
    require(child >= 0, "fork");
    if (child == 0) {
        ::close(output[0]);
        ::dup2(output[1], STDERR_FILENO);
        ::close(output[1]);
        std::set_terminate([] {
            std::_Exit(77);
        });
        ::alarm(5);
        if (which == "own_client") {
            EchoServer echo;
            auto client = std::make_unique<TcpClient>(std::make_unique<LengthHeaderCodec>());
            client->set_message_callback([&](ConnectionPtr, std::string) {
                client.reset();
            });
            require(client->connect("127.0.0.1", echo.server.port()), "death client connect");
            require(client->send("destroy").accepted(), "death client send");
            std::this_thread::sleep_for(3s);
        } else {
            ServerConfig config;
            config.port = 0;
            if (which == "own_server_inline") {
                config.callback_thread_num = 0;
            }
            auto server = std::make_unique<Server>(config);
            if (which == "own_server_close") {
                server->set_message_callback([&](ConnectionPtr, std::string) {
                    server->stop();
                });
                server->set_close_callback([&](ConnectionPtr, const CloseInfo&) {
                    server.reset();
                });
            } else {
                server->set_connect_callback([&](ConnectionPtr) {
                    server.reset();
                });
                server->set_message_callback([](ConnectionPtr, std::string) {
                });
            }
            require(server->init(), "death server init");
            const int port = server->port();
            TcpClient client(std::make_unique<LengthHeaderCodec>());
            client.set_message_callback([](ConnectionPtr, std::string) {
            });
            require(client.connect("127.0.0.1", port), "death server connect");
            require(client.send("destroy").accepted(), "death server send");
            Server* raw_server = server.get();
            raw_server->run();
        }
        std::_Exit(3);
    }
    ::close(output[1]);
    int status = 0;
    require(::waitpid(child, &status, 0) == child, "wait child");
    std::string diagnostic;
    char buffer[1024];
    ssize_t bytes = 0;
    while ((bytes = ::read(output[0], buffer, sizeof(buffer))) > 0) {
        diagnostic.append(buffer, static_cast<std::size_t>(bytes));
    }
    ::close(output[0]);
    require(WIFEXITED(status) && WEXITSTATUS(status) == 77, "own destruction must terminate, not hang");
    require(diagnostic.find("cannot be destroyed in its own callback") != std::string::npos &&
            diagnostic.find("close()/stop()") != std::string::npos, "explicit own destruction diagnostic");
}

void cross_client() {
    EchoServer echo;
    auto other = std::make_unique<TcpClient>(std::make_unique<LengthHeaderCodec>());
    Gate other_ready;
    other->set_message_callback([&](ConnectionPtr, std::string) {
        other_ready.open();
    });
    require(other->connect("127.0.0.1", echo.server.port()), "other client connect");
    require(other->send("ready").accepted() && other_ready.wait(), "other client received");
    Gate destroyed;
    Gate still_alive;
    TcpClient first(std::make_unique<LengthHeaderCodec>());
    first.set_message_callback([&](ConnectionPtr, std::string message) {
        if (message == "destroy other") {
            other.reset();
            destroyed.open();
        } else {
            still_alive.open();
        }
    });
    require(first.connect("127.0.0.1", echo.server.port()), "first client connect");
    require(first.send("destroy other").accepted() && destroyed.wait(), "cross-client destruction succeeds");
    require(first.send("alive").accepted() && still_alive.wait(), "first client remains operational");
}

void immediate_stop() {
    for (int i = 0; i < 25; ++i) {
        ServerConfig config;
        config.port = 0;
        Server server(config);
        server.set_message_callback([](ConnectionPtr, std::string) {
        });
        server.set_connect_callback([&](ConnectionPtr connection) {
            connection->close();
            server.stop();
        });
        require(server.init(), "immediate stop init");
        TcpClient client(std::make_unique<LengthHeaderCodec>());
        client.set_message_callback([](ConnectionPtr, std::string) {
        });
        require(client.connect("127.0.0.1", server.port()), "queued connection before run");
        require(server.run(), "accepted listener remains successful after immediate callback stop");
    }
}
}

int main(int argc, char** argv) {
    require(argc == 2, "test case argument");
    const std::string which = argv[1];
    if (which == "client_barrier") {
        client_barrier();
    } else if (which == "server_barrier") {
        server_barrier();
    } else if (which == "cross_client") {
        cross_client();
    } else if (which == "immediate_stop") {
        immediate_stop();
    } else {
        own_destruction(which);
    }
    std::printf("PASS: %s\n", which.c_str());
}
