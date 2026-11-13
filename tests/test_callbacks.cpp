#include <gst/net/LengthHeaderCodec.h>
#include <gst/net/Server.h>
#include <gst/net/TcpClient.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {
void require(bool value, const char* message) {
    if (!value) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}

class CopyMarker {
public:
    explicit CopyMarker(std::atomic_int& copies);
    CopyMarker(const CopyMarker& other);
private:
    std::atomic_int& _copies;
};
CopyMarker::CopyMarker(std::atomic_int& copies)
    : _copies(copies) {
}
CopyMarker::CopyMarker(const CopyMarker& other)
    : _copies(other._copies) {
    ++_copies;
}

void validation() {
    ServerConfig config;
    config.port = 0;
    Server server(config);
    require(server.init(), "init does not require callbacks before run");
    require(!server.run(), "run rejects missing message callback");
    require(server.set_message_callback([](ConnectionPtr, std::string) {
    }), "validation failure does not freeze callbacks");
    require(server.set_message_callback({}), "callbacks can be cleared before run");
    require(!server.run(), "cleared message callback rejected");

    TcpClient client(std::make_unique<LengthHeaderCodec>());
    require(!client.connect("127.0.0.1", 1), "connect rejects missing callback before network work");
    require(client.set_message_callback([](ConnectionPtr, std::string) {
    }), "message callback may be added after validation failure");
    require(!client.connect("not-an-address", 1), "ordinary connect failure");
    require(client.set_close_callback({}) && client.set_message_callback({}),
            "failed connection before activation leaves configuration editable");
}

void freezing(std::size_t workers) {
    std::atomic_int server_copies{0};
    std::atomic_int client_copies{0};
    std::mutex mutex;
    std::condition_variable condition;
    int received = 0;
    int closed = 0;
    std::atomic_int connects{0};
    ServerConfig config;
    config.port = 0;
    config.callback_thread_num = workers;
    Server server(config);
    require(server.init(), "freeze server init");
    require(server.set_message_callback([&, marker = CopyMarker(server_copies)](
            ConnectionPtr connection, std::string message) {
        (void)marker;
        require(connection->send(message).accepted(), "frozen server echo");
    }), "server message setter succeeds before run");
    require(server.set_connect_callback([&](ConnectionPtr) {
        require(!server.set_connect_callback({}) && !server.set_message_callback({}) &&
                !server.set_close_callback({}), "all server setters reject changes inside callback");
        ++connects;
    }), "server connect setter before run");
    require(server.set_close_callback([&](ConnectionPtr, const CloseInfo&) {
        require(!server.set_close_callback({}), "close callback cannot replace itself");
        std::lock_guard<std::mutex> lock(mutex);
        ++closed;
        condition.notify_all();
    }), "server close setter before run");
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    TcpClientConfig client_config;
    client_config.callback_thread_num = workers;
    TcpClient client(std::make_unique<LengthHeaderCodec>(), client_config);
    require(client.set_close_callback({}), "client optional close callback");
    require(client.set_message_callback([&, marker = CopyMarker(client_copies)](
            ConnectionPtr, std::string message) {
        (void)marker;
        require(!client.set_message_callback({}) && !client.set_close_callback({}),
                "client setters reject changes inside callback without deadlocking");
        std::lock_guard<std::mutex> lock(mutex);
        require(message == std::to_string(received % 100), "original callback remains active");
        ++received;
        condition.notify_all();
    }), "client message setter before connect");
    require(client.connect("127.0.0.1", server.port()), "freeze client connect");
    const int server_before = server_copies;
    const int client_before = client_copies;
    for (int round = 0; round < 2; ++round) {
        for (int i = 0; i < 100; ++i) {
            require(client.send(std::to_string(i)).accepted(), "frozen callbacks send");
        }
        {
            std::unique_lock<std::mutex> lock(mutex);
            require(condition.wait_for(lock, 3s, [&] {
                return received == (round + 1) * 100;
            }), "all messages use original callbacks");
        }
        client.close();
        {
            std::unique_lock<std::mutex> lock(mutex);
            require(condition.wait_for(lock, 3s, [&] {
                return closed == round + 1;
            }), "server close callback still active");
        }
        require(!client.set_message_callback({}), "close does not unfreeze borrowed callback table");
        if (round == 0) {
            require(client.connect("127.0.0.1", server.port()), "manual reconnect reuses frozen callbacks");
        }
    }
    server.stop();
    runner.join();
    require(run_result && connects == 2, "server accepts with unchanged callbacks");
    require(!server.set_message_callback({}), "stop does not enable callback replacement");
    require(server_copies == server_before && client_copies == client_before,
            "dispatch never copies std::function per connection or per message");
    std::printf("200 echoes and reconnect: callback dispatch copies=0\n");
}
}

int main(int argc, char** argv) {
    require(argc == 2, "case argument");
    const std::string which = argv[1];
    if (which == "callback_validation") {
        validation();
    } else {
        freezing(which == "callback_inline" ? 0 : 2);
    }
    std::printf("PASS: %s\n", which.c_str());
}
