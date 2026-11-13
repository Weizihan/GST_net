#include <gst/net/LengthHeaderCodec.h>
#include <gst/net/Server.h>
#include <gst/net/Socket.h>
#include <gst/net/TcpClient.h>

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <dirent.h>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {
void require(bool condition, const char* message) {
    if (!condition) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}

int thread_count() {
    DIR* directory = ::opendir("/proc/self/task");
    require(directory != nullptr, "task directory");
    int count = 0;
    while (const dirent* entry = ::readdir(directory)) {
        if (entry->d_name[0] != '.') {
            ++count;
        }
    }
    ::closedir(directory);
    return count;
}

bool threads_retired(int expected) {
    // pthread_join 已完成用户态收尾；内核 /proc task 条目的摘除可能稍晚可见。
    const auto deadline = std::chrono::steady_clock::now() + 100ms;
    do {
        if (thread_count() == expected) {
            return true;
        }
        std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);
    std::fprintf(stderr, "task count expected=%d actual=%d\n", expected, thread_count());
    return false;
}

void thread_model(bool configured) {
    const int before_server = thread_count();
    ServerConfig config;
    config.port = 0;
    Server server(config);
    server.set_message_callback([](ConnectionPtr connection, std::string message) {
        (void)connection->send(message);
    });
    require(server.init(), "server init");
    require(thread_count() - before_server == 6, "default Server has engine + Timer + 4 callback threads");
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    const int before_client = thread_count();
    {
        TcpClientConfig client_config;
        if (configured) {
            client_config.callback_thread_num = 2;
        }
        std::mutex mutex;
        std::condition_variable condition;
        bool echoed = false;
        TcpClient client(std::make_unique<LengthHeaderCodec>(), client_config);
        client.set_message_callback([&](ConnectionPtr, std::string message) {
            std::lock_guard<std::mutex> lock(mutex);
            echoed = message == "threads";
            condition.notify_all();
        });
        require(client.connect("127.0.0.1", server.port()), "client connect");
        require(thread_count() - before_client == (configured ? 4 : 2),
                "TcpClient has exactly engine + Timer + configured workers");
        require(client.send("threads").accepted(), "thread-model send");
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 2s, [&] {
            return echoed;
        }), "thread-model echo");
    }
    require(threads_retired(before_client), "Client threads are all joined");
    server.stop();
    runner.join();
    require(run_result && threads_retired(before_server), "Server threads are all joined");
}

void reuse_port() {
    SockOption config;
    config.port = 0;
    Socket exclusive;
    require(exclusive.init(config), "exclusive listener");
    config.port = exclusive.local_port();
    Socket rejected;
    require(!rejected.init(config), "reuse_port is false by default");
    config.port = 0;
    config.reuse_port = true;
    Socket shared;
    require(shared.init(config), "shared listener");
    config.port = shared.local_port();
    Socket second;
    require(second.init(config), "reuse_port explicitly permits shared listener");
}

void concurrent_send(std::size_t engines = 1, std::size_t workers = 4) {
    ServerConfig config;
    config.port = 0;
    config.engine_num = engines;
    config.callback_thread_num = workers;
    Server server(config);
    server.set_message_callback([](ConnectionPtr connection, std::string message) {
        (void)connection->send(message);
    });
    require(server.init(), "concurrent server init");
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    std::mutex mutex;
    std::condition_variable condition;
    int received = 0;
    constexpr int count = 500;
    TcpClient client(std::make_unique<LengthHeaderCodec>());
    client.set_message_callback([&](ConnectionPtr, std::string message) {
        std::lock_guard<std::mutex> lock(mutex);
        require(message == std::to_string(received), "inline client preserves message order");
        ++received;
        condition.notify_all();
    });
    require(client.connect("127.0.0.1", server.port()), "concurrent client connect");
    // 调用线程持续 send，engine 同时进入 read/write；持发送锁等待 engine 会死锁。
    for (int i = 0; i < count; ++i) {
        require(client.send(std::to_string(i)).accepted(), "concurrent inline send accepted");
    }
    {
        std::unique_lock<std::mutex> lock(mutex);
        require(condition.wait_for(lock, 3s, [&] {
            return received == count;
        }), "all concurrent messages echoed");
    }
    client.close();
    server.stop();
    runner.join();
    require(run_result, "concurrent server stop");
}

void server_modes() {
    const int before = thread_count();
    {
        ServerConfig config;
        config.port = 0;
        config.engine_num = 2;
        config.callback_thread_num = 0;
        Server rejected(config);
        require(!rejected.init(), "multi-engine inline Server is rejected before allocating resources");
        require(thread_count() == before, "rejected Server creates no threads");
        config.engine_num = 1;
        require(rejected.init(config), "failed init allows corrected single-engine configuration");
    }
    require(threads_retired(before), "corrected Server joins its threads");
    // 内联 accept 只能使用本 engine；线程池 accept 可以向任意 fd 路由注册。
    concurrent_send(1, 0);
    concurrent_send(2, 2);
}
}

int main(int argc, char** argv) {
    require(argc == 2, "test case argument");
    if (std::strcmp(argv[1], "default_threads") == 0) {
        thread_model(false);
    } else if (std::strcmp(argv[1], "configured_threads") == 0) {
        thread_model(true);
    } else if (std::strcmp(argv[1], "reuse_port") == 0) {
        reuse_port();
    } else if (std::strcmp(argv[1], "server_modes") == 0) {
        server_modes();
    } else {
        concurrent_send();
    }
    std::printf("PASS: %s\n", argv[1]);
}
