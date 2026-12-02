# distributed-id-generator

Go 1.27 分布式 64 位 ID 生成库。在**时钟回拨、进程崩溃重启、节点号租约转手**三种情况下
保证：同一节点发出的编号严格递增，不同节点之间永不重复。时间源与睡眠函数全部注入，测试
使用假时钟，不依赖真实等待。

## 编号布局

`0 | 41 位毫秒偏移 | 10 位节点号 | 12 位序号`，自定义纪元 `1700000000000`
（2023-11-14T22:13:20Z）。偏移上限 `2^41-1`（2093-07-21T14:00:55.551Z），越过即返回
`ErrTimestampOverflow`，不回绕。

编号对外一律使用**十进制字符串**（偏移达到 `2^31` 时编号恰为 `2^53`，已是 JSON/脚本语言
整数精度边界），库提供 `ParseID` 解析回偏移、节点与序号，非法格式返回错误。

## 快速开始

```go
clock := idgen.SystemClock()
registry := idgen.NewFileRegistry("/var/lib/idgen/registry.bin", clock)

gen, err := idgen.New(idgen.Options{
    Clock:     clock,
    Registry:  registry,
    StatePath: "/var/lib/idgen/node-state.bin",
    Logger:    idgen.StdLogger(nil), // 可选
})
if err != nil {
    return err
}
defer gen.Close()

id, err := gen.Next()
if err != nil {
    return err
}
fmt.Println(id.String()) // 十进制字符串，例如 "4194304000"

ids, err := gen.NextBatch(100) // 全有或全无：失败不消耗序号、不推进落盘
```

## 行为摘要

| 场景 | 行为 |
|---|---|
| 同毫秒 4096 个序号用尽 | 每次只睡 1ms 等下一毫秒，序号归零 |
| 时钟回拨 ≤ 5ms | 睡眠追平时钟后继续，**同毫秒序号接着排** |
| 时钟回拨 > 5ms | 返回包装 `ErrClockRollback` 的 `ClockRollbackError`，状态不变；时钟恢复后再调即可成功 |
| 崩溃重启 | 以落盘的预留上限（时间戳 +1000ms 窗口）为起点，时钟未越过则等待；落后 >2000ms 返回 `ErrStartupBehind` |
| 租约 | 30s 租期、每 10s 续约；到期前 3s 起拒绝发号（`ErrLeaseExpiring`），续约后恢复 |
| 释放/到期 | 节点隔离 1s 后才可分给其他实例；同实例凭令牌可立即取回自己的节点 |
| 关闭 | 停止续约协程、主动释放租约、不再发号；重复关闭不报错 |

落盘采用**预留上限**方案（稳态约 1 次写/秒、与 QPS 无关），文件带魔数、版本号与
CRC-32，临时文件 + rename 原子发布，主文件损坏时回退 `.bak` 中上一份有效内容，更高版本
拒绝读取。两种落盘取舍的完整论证与"每编号落盘"方案的具体出错输入见
[DESIGN.md](DESIGN.md)。

## 错误分类

所有失败都是带类型的值，使用 `errors.Is` / `errors.As` 判别：

`ErrInvalidArgument`、`ErrClockRollback`（具体类型 `*ClockRollbackError`，含节点号、偏移、
回拨毫秒数）、`ErrTimestampOverflow`、`ErrLeaseExpiring`、`ErrGeneratorClosed`、
`ErrStartupBehind`、`ErrLeaseNotHeld`、`ErrNoNodesAvailable`、`ErrNodeStillLeased`、
`ErrCorruptState`、`ErrUnsupportedVersion`。

日志与错误信息可以包含节点号、偏移、回拨毫秒数；**实例令牌不会出现在任何日志或错误中**。

## 测试

```bash
go test -race ./...
```

测试覆盖全部规格编码向量、序号耗尽的精确睡眠次数、回拨分档、批量原子性、1000 协程 ×
100 编号的并发唯一性、租约警戒/续约/隔离、崩溃重启单调性、半写入回退、高版本拒绝与
41 位溢出。
