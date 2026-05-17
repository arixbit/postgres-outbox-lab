# PostgreSQL Outbox Lab

这是一组配合文章阅读的 Go + PostgreSQL Outbox 实验代码。

它只保留一个问题：业务数据已经提交了，事件投递不能丢，应该怎么设计。

## 准备数据库

本项目不会自动读取 `.env` 文件。你可以直接导出环境变量：

```bash
export DATABASE_URL='postgres://postgres:root@127.0.0.1:5432/postgres?sslmode=disable'
```

如果不设置，代码默认使用上面的连接串。

初始化表：

```bash
go run ./cmd/setup
```

## 运行实验

创建一笔订单，并在同一个 PostgreSQL 事务里写入 outbox 消息：

```bash
go run ./cmd/create-order
```

创建 3 笔订单，然后 relay 一次 pending 消息：

```bash
go run ./cmd/relay
```

模拟“事件已经发布成功，但进程在标记 sent 之前崩溃”的重复投递窗口：

```bash
go run ./cmd/crash-window
```

## 验证

```bash
go test ./...
go vet ./...
go build ./...
go test -race ./...
```
