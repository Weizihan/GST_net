# 开始下一个项目之前

聊天服务器、RPC 等必须是独立项目。协作助手在开始新项目时主动提醒：先检查三库 TODO，确认新项目的前置需求；再进行以下问答或小练习，答错时讲解并指出对应源码。

1. 线程模型：IO/Timer/业务回调在哪个线程，同一连接如何串行，内联与线程池的区别。
2. 生命周期：Server/TcpClient 的停止与析构屏障，为什么自身回调不能析构，外部方法与析构不能并发。
3. send：accepted、queue_full、直写与 WRITE 开关。
4. 关闭：CloseInfo 来源和关闭回调可能执行的线程。
5. Loop：start/run/stop、on_done、remove 后不能立即关闭 fd。
6. Timer/post：周期串行和跳过、post 比例与队列边界、耗时业务去向。
7. Log：默认/指定/显式广播、库内部日志的重要错误只回退默认、flush/shutdown 顺序；一个 Logger 多输出仍在 Log TODO。
8. 资源：fd 上限、max_connections、帧长、接收/发送内存边界。

不能只在本轮报告中提醒一次，新项目开始时必须再次执行。
