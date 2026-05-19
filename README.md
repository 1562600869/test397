# 分布式任务调度服务

基于 Go 标准库实现的分布式任务调度服务，支持多 Worker 节点注册和任务分发。

## 快速开始

```bash
go run main.go
```

服务默认监听 `:8080`。

## API 接口

### 1. Worker 注册

**POST** `/workers/register`

注册一个 Worker 节点。

**请求体：**
```json
{
  "id": "worker-1",
  "capacity": 5,
  "tags": ["email", "report"],
  "callback_url": "http://localhost:9001/task"
}
```

**参数说明：**
- `id`: Worker 唯一标识
- `capacity`: 最大并发处理任务数
- `tags`: 能力标签（支持处理的任务类型）
- `callback_url`: 接收任务的回调地址

**响应：** `201 Created` 返回注册的 Worker 信息

---

### 2. Worker 心跳

**PUT** `/workers/:id/heartbeat`

Worker 定期发送心跳，表明自己仍然活跃。超过 60 秒未发送心跳的 Worker 将被移除。

**响应：** `200 OK`

---

### 3. 提交任务

**POST** `/tasks`

提交一个新任务。

**请求体：**
```json
{
  "type": "email",
  "priority": 1,
  "payload": "{'to':'user@example.com','template':'welcome'}",
  "timeout": 30,
  "max_retries": 3,
  "dependencies": []
}
```

**参数说明：**
- `type`: 任务类型（用于匹配 Worker 的 tags）
- `priority`: 优先级（数值越大优先级越高）
- `payload`: 任务内容（字符串）
- `timeout`: 超时时间（秒），默认 60
- `max_retries`: 最大重试次数
- `dependencies`: 依赖的任务 ID 列表（这些任务完成后才会执行）

**响应：** `201 Created` 返回创建的任务信息

---

### 4. 查询任务状态

**GET** `/tasks/:id`

查询指定任务的详细信息和状态。

**响应：**
```json
{
  "id": "abc123",
  "type": "email",
  "priority": 1,
  "payload": "...",
  "status": "completed",
  "created_at": "2024-01-01T00:00:00Z",
  "completed_at": "2024-01-01T00:00:10Z",
  "retries": 0,
  "worker_id": "worker-1"
}
```

**任务状态流转：**
- `pending`: 等待调度
- `dispatched`: 已分发到 Worker
- `running`: Worker 正在执行
- `completed`: 执行成功
- `failed`: 执行失败（等待重试）
- `exhausted`: 重试次数用尽，最终失败

---

### 5. Worker 回调接口

当任务分发到 Worker 时，调度器会向 Worker 的 `callback_url` 发送 POST 请求：

**POST** `{callback_url}`

```json
{
  "id": "abc123",
  "type": "email",
  "payload": "...",
  "priority": 1,
  "timeout": 30
}
```

---

### 6. Worker 上报任务状态

**POST** `/tasks/:id/running`

Worker 开始执行任务时调用。

**响应：** `200 OK`

---

**POST** `/tasks/:id/complete`

任务执行成功时调用。

**响应：** `200 OK`

---

**POST** `/tasks/:id/fail`

任务执行失败时调用。

**请求体（可选）：**
```json
{
  "error": "connection timeout"
}
```

**响应：** `200 OK`

---

**POST** `/tasks/:id/heartbeat`

任务执行时间较长时，Worker 可定期发送心跳，避免任务因超时而被重新调度。

**响应：** `200 OK`

---

### 7. 统计信息

**GET** `/admin/stats`

获取系统统计信息。

**响应：**
```json
{
  "worker_count": 2,
  "workers": [
    {
      "id": "worker-1",
      "capacity": 5,
      "current_load": 2,
      "tags": ["email", "report"]
    }
  ],
  "task_counts": {
    "pending": 5,
    "dispatched": 2,
    "running": 3,
    "completed": 10,
    "failed": 1,
    "exhausted": 0
  }
}
```

## 核心特性

1. **智能调度**：按能力标签匹配、负载最低优先选择 Worker
2. **超时重试**：任务超时自动重新调度，失败后指数退避重试
3. **任务依赖**：支持任务间依赖关系，依赖任务完成后才触发
4. **多 Worker 支持**：支持多个 Worker 节点注册和水平扩展
5. **内存存储**：基于内存的存储实现，无外部依赖

## 示例流程

1. 启动调度器：`go run main.go`
2. 启动 Worker 并注册到调度器
3. Worker 定期发送心跳
4. 提交任务到 `/tasks`
5. 调度器自动分发任务到合适的 Worker
6. Worker 执行任务并上报结果
