#include <gst/event_loop/EventLoop.h>
#include <gst/net/LengthHeaderCodec.h>
#include <gst/net/Server.h>
#include <gst/net/TcpClient.h>

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <memory>
#include <mutex>
#include <thread>

using namespace std::chrono_literals;

int main() {
    GST::BASE::EventLoop application_loop;
    if (!application_loop.start()) {
        return 1;
    }

    GST::NET::ServerConfig config;
    config.port = 0;
    GST::NET::Server first(config);
    config.callback_thread_num = 2;
    GST::NET::Server second(config);
    if (!first.init() || !second.init()) {
        return 2;
    }

    std::mutex mutex;
    std::condition_variable condition;
    int accepted = 0;
    first.set_connect_callback([&](GST::NET::ConnectionPtr) {
        std::lock_guard<std::mutex> lock(mutex);
        ++accepted;
        condition.notify_all();
    });
    first.set_message_callback([](GST::NET::ConnectionPtr, std::string) {
    });
    second.set_message_callback([](GST::NET::ConnectionPtr connection, std::string message) {
        (void)connection->send(message);
    });

    GST::NET::TcpClient early_client(std::make_unique<GST::NET::LengthHeaderCodec>());
    early_client.set_message_callback([](GST::NET::ConnectionPtr, std::string) {
    });
    if (!early_client.connect("127.0.0.1", first.port())) {
        return 3;
    }
    {
        std::unique_lock<std::mutex> lock(mutex);
        if (condition.wait_for(lock, 100ms, [&] {
                return accepted != 0;
            })) {
            return 4;
        }
    }

    bool first_result = false;
    std::thread first_runner([&] {
        first_result = first.run();
    });
    bool first_accepted = false;
    {
        std::unique_lock<std::mutex> lock(mutex);
        first_accepted = condition.wait_for(lock, 2s, [&] {
            return accepted == 1;
        });
    }
    first.stop();
    first_runner.join();
    early_client.close();

    bool second_result = false;
    std::thread second_runner([&] {
        second_result = second.run();
    });
    bool echoed = false;
    GST::NET::TcpClient client(std::make_unique<GST::NET::LengthHeaderCodec>());
    client.set_message_callback([&](GST::NET::ConnectionPtr, std::string message) {
        std::lock_guard<std::mutex> lock(mutex);
        echoed = message == "independent";
        condition.notify_all();
    });
    const bool connected = client.connect("127.0.0.1", second.port());
    const bool sent = connected && client.send("independent").accepted();
    bool got_echo = false;
    {
        std::unique_lock<std::mutex> lock(mutex);
        got_echo = condition.wait_for(lock, 2s, [&] {
            return echoed;
        });
    }
    client.close();
    second.stop();
    second_runner.join();

    bool application_alive = false;
    auto timer = application_loop.add_timer(GST::BASE::TimerSchedule::after(1ms),
        [&](const GST::BASE::TimerContext&) {
            std::lock_guard<std::mutex> lock(mutex);
            application_alive = true;
            condition.notify_all();
        });
    bool application_completed = false;
    {
        std::unique_lock<std::mutex> lock(mutex);
        application_completed = condition.wait_for(lock, 2s, [&] {
            return application_alive;
        });
    }
    application_loop.stop();
    const bool application_joined = application_loop.run();
    const bool ok = first_accepted && first_result && sent && got_echo && second_result &&
        application_completed && application_joined && timer.registration_id() != 0;
    std::printf("independent runtimes / no early accept / application Loop survives: %s\n",
                ok ? "PASS" : "FAIL");
    return ok ? 0 : 5;
}
