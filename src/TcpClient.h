#pragma once

#include <memory>
#include <mutex>
#include <string>

#include "Codec.h"
#include "Connection.h"

namespace GST {
namespace BASE { class EventLoop; }
}

namespace GST {
namespace NET {

class TcpClient {
public:
    using MessageCb = Connection::MessageCb;
    using CloseCb   = Connection::CloseCb;

    // codec 必须显式传入,不设默认:默认协议会让"忘了配 codec"悄悄跑起来,
    // 和对端各说各话;不给 codec 则 connect 直接失败
    explicit TcpClient(std::unique_ptr<Codec> codec);
    ~TcpClient();

    // 阻塞式建连,成功返回后即可 send。对端不可达会阻塞到内核超时(约两分钟),
    // 别在 UI 线程调;connect 超时/自动重连等定时器就位后再补
    bool connect(const std::string& ip, int port);

    bool send(const std::string& data);

    // 主动断开,不触发 close_callback(用户自己调的自己知道)
    void close();

    // 回调在 EventLoop callback worker 上执行；耗时业务应自行转交执行器。
    void set_message_callback(MessageCb cb) {
        _cbs.set_message(std::move(cb));
    }

    // 只在被动断线(对端关闭/出错)时触发
    void set_close_callback(CloseCb cb) {
        std::lock_guard<std::mutex> lock(_callback_mutex);
        _close_cb = std::move(cb);
    }

private:
    std::unique_ptr<Codec> _codec;
    std::mutex             _callback_mutex;
    CloseCb                _close_cb;
    ConnectionCallbacks    _cbs;
    bool                   _active_close = false;
    bool                   _loop_started = false;

    std::mutex             _connect_mutex;
    std::mutex             _conn_mutex;
    ConnectionPtr          _conn;
    std::unique_ptr<BASE::EventLoop> _loop;
};

} // namespace NET
} // namespace GST
