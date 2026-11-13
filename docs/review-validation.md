# 联合修改验证记录

## B1：独立 Runtime

- 每个 Server/TcpClient 创建独立的 EventLoop，不再通过进程级弱引用共享配置和停止状态。
- 删除 Runtime 协调线程；Server::run 在调用线程完成等待与收尾。
- init 准备监听 Socket，run 才注册 accept；新增 Client 先启动时不提前接受连接的回归。
- 原集成测试中的共享 Runtime 断言迁移为独立 Runtime 断言，新增多实例配置及停止隔离、应用 Loop 共存回归。
- 普通与 ASan/UBSan（包含泄漏检测）各 13/13 个 CTest 通过：Net 原集成测试 52 条断言、新 Runtime 回归及 Log 的 11 项测试。
- EventLoop 使用 A6 已验证的同一份源码，普通、ASan/UBSan、TSan 各 88/88 通过。

## B2：析构屏障

- TcpClient 先停止并回收独立 Loop，再关闭连接及释放成员；Server 先等待 run 收尾，对仅 init 未 run 的对象也回收 Loop。
- Connection 持有 shared_ptr<const Codec>，关闭后的外部 ConnectionPtr 可安全保留；fd 在 on_done 中关闭，避免取消返回时仍有回调借用。
- 仅检测本 Loop 的当前回调；自身回调析构打印 close()/stop() 提示后 terminate，跨 Client 回调析构合法。Server 的 run 线程收尾回调另按线程身份检测，避免等待自身。
- 注册建立期间的关闭同样等待注册退休；修复监听注册成功后立即 stop 导致 run 偶尔误报失败的交错。
- 新增 Client/Server 屏障、共享 Codec、跨 Client、自析构诊断（线程池及内联）、run 收尾自析构和立即停止测试。
- 普通及 ASan/UBSan（包含泄漏检测）各 22/22 个 CTest 通过；原 Net 集成测试仍为 52 条断言。
- 持续推送析构探针在 ASan/UBSan 下连续 20 轮通过，累计 4000 次 reset，用时 14.89 秒，无 use-after-free；每轮校验实际建立 200 个连接且确有接收消息。
- 探针改动：保留 200 次连接/2 ms 等待/50 us 回调，增加 Server message callback 以适配后续冻结校验，回收原 detach 的发送线程，避免探针自身引用已析构的 stop。
