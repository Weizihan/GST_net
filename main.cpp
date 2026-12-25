#include <gst/net/CloseInfo.h>
#include <gst/net/Server.h>

#include <iostream>
#include <string>

int main() {
    GST::NET::ServerConfig config;
    config.port = 8002;
    config.callback_thread_num = 4;

    GST::NET::Server server(config);

    if (!server.init()) {
        std::cerr << "server init failed\n";
        return -1;
    }

    server.set_connect_callback([](GST::NET::ConnectionPtr) {
        std::cout << "client connected\n";
    });

    server.set_message_callback([](GST::NET::ConnectionPtr conn, std::string data) {
        (void)conn->send(data);
    });

    server.set_close_callback([](GST::NET::ConnectionPtr, const GST::NET::CloseInfo&) {
        std::cout << "client disconnected\n";
    });

    server.run();
    return 0;
}
