# 联合修改验证记录

## B1：独立 Runtime

- 每个 Server/TcpClient 创建独立的 EventLoop，不再通过进程级弱引用共享配置和停止状态。
- 删除 Runtime 协调线程；Server::run 在调用线程完成等待与收尾。
- init 准备监听 Socket，run 才注册 accept；新增 Client 先启动时不提前接受连接的回归。
- 原集成测试中的共享 Runtime 断言迁移为独立 Runtime 断言，新增多实例配置及停止隔离、应用 Loop 共存回归。
- 普通与 ASan/UBSan（包含泄漏检测）各 13/13 个 CTest 通过：Net 原集成测试 52 条断言、新 Runtime 回归及 Log 的 11 项测试。
- EventLoop 使用 A6 已验证的同一份源码，普通、ASan/UBSan、TSan 各 88/88 通过。
