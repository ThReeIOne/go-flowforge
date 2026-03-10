# FlowForge — 轻量级分布式工作流引擎

> 让多步骤业务流程自动编排、可靠执行、故障自愈

## 一、项目概述

### 定位

FlowForge 是一个轻量级、可嵌入的分布式工作流引擎，将复杂的多步骤业务流程抽象为 DAG（有向无环图），由引擎负责依赖解析、并行调度、状态持久化、失败重试与 Saga 补偿回滚。

### 解决的问题

- 多步骤流程（下单→扣库存→扣款→发货→通知）写成一坨 if/else，难维护
- 中间某步失败了，不知道执行到哪，无法从断点恢复
- 需要回滚已执行的步骤（补偿），手写容易遗漏
- 并行执行无依赖的步骤，手写 goroutine 管理混乱

### 不做什么

- 不做可视化拖拽编辑器（MVP 阶段）
- 不做跨语言 SDK（只做 Go）
- 不做 Cron 调度（用外部触发）

## 二、技术栈

| 组件 | 选型 | 理由 |
|------|------|------|
| 语言 | **Go 1.22+** | goroutine 天然适合并发任务调度 |
| API | **net/http + chi router** | 标准库够用，chi 轻量 |
| State Store | **PostgreSQL 15+** | JSONB 灵活，事务可靠，`FOR UPDATE SKIP LOCKED` 原生支持 |
| Task Queue | **Redis Stream** | 消费者组 + ACK + 持久化，比 channel 更可靠 |
| 分布式锁 | **Redis Redlock** | Scheduler 选主，保证单实例调度 |
| 序列化 | **Protocol Buffers** | 内部通信高效，类型安全 |
| 配置 | **YAML + env override** | 简单直接 |
| 日志 | **slog (标准库)** | Go 1.21+ 内置结构化日志 |
| 监控 | **Prometheus client_golang** | 队列深度、任务耗时、失败率 |

## 三、整体架构

```
┌─────────────────────────────────────────────────────────┐
│                     Client / CLI                         │
│          提交工作流定义 / 触发执行 / 查询状态              │
└──────────────────────────┬──────────────────────────────┘
                           │ HTTP / gRPC
              ┌────────────▼────────────┐
              │       API Server        │
              │   (定义管理 + 实例管理)   │
              └────────────┬────────────┘
                           │
          ┌────────────────▼────────────────┐
          │          Scheduler              │
          │  ┌───────────────────────────┐  │
          │  │  DAG Resolver             │  │  ← 拓扑排序，算出可执行 task
          │  │  Dependency Checker       │  │  ← 检查前置任务是否完成
          │  │  Retry Manager            │  │  ← 指数退避重试
          │  │  Saga Compensator         │  │  ← 失败时逆序补偿
          │  └───────────────────────────┘  │
          │  ┌───────────────────────────┐  │
          │  │  Leader Election (Redis)  │  │  ← 多实例部署只有一个调度
          │  └───────────────────────────┘  │
          └────────────────┬────────────────┘
                           │ 投递可执行的 task
                           ▼
          ┌────────────────────────────────┐
          │         Redis Stream           │
          │    (priority + consumer group) │
          └────────────────┬───────────────┘
                           │
          ┌────────────────▼────────────────┐
          │         Worker Pool             │
          │   (多进程/多机竞争消费)           │
          │                                 │
          │   ┌──────────────────────┐      │
          │   │  Task Executor       │      │
          │   │  ├─ 执行注册的函数    │      │
          │   │  ├─ context 超时控制  │      │
          │   │  ├─ 心跳上报         │      │
          │   │  └─ 结果回写         │      │
          │   └──────────────────────┘      │
          └────────────────┬────────────────┘
                           │
          ┌────────────────▼────────────────┐
          │        PostgreSQL               │
          │  ├─ workflow_definition          │
          │  ├─ workflow_instance            │
          │  ├─ task_instance                │
          │  └─ execution_log               │
          └─────────────────────────────────┘
```

## 四、数据模型

### 4.1 workflow_definition — 工作流模板

```sql
CREATE TABLE workflow_definition (
    id            BIGSERIAL PRIMARY KEY,
    name          VARCHAR(128) NOT NULL,
    version       INT NOT NULL DEFAULT 1,
    dag           JSONB NOT NULL,          -- 节点 + 边定义
    global_config JSONB DEFAULT '{}',      -- 全局超时、重试策略
    checksum      VARCHAR(64),             -- DAG 内容 hash，防重复
    created_at    TIMESTAMPTZ DEFAULT now(),
    updated_at    TIMESTAMPTZ DEFAULT now(),
    UNIQUE(name, version)
);
```

### 4.2 workflow_instance — 一次执行

```sql
CREATE TABLE workflow_instance (
    id              BIGSERIAL PRIMARY KEY,
    definition_id   BIGINT NOT NULL REFERENCES workflow_definition(id),
    status          SMALLINT NOT NULL DEFAULT 0,
    -- 0=pending 1=running 2=success 3=failed 4=cancelled 5=paused 6=compensating
    context         JSONB DEFAULT '{}',       -- 全局上下文，task 间传递数据
    trigger_params  JSONB DEFAULT '{}',       -- 触发时传入的参数
    error           TEXT,
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX idx_wfi_status ON workflow_instance(status) WHERE status IN (0, 1, 6);
```

### 4.3 task_instance — 单个任务

```sql
CREATE TABLE task_instance (
    id                   BIGSERIAL PRIMARY KEY,
    workflow_instance_id BIGINT NOT NULL REFERENCES workflow_instance(id),
    task_key             VARCHAR(64) NOT NULL,
    task_type            VARCHAR(32) NOT NULL,     -- "function" | "http" | "sub_workflow"
    status               SMALLINT NOT NULL DEFAULT 0,
    -- 0=pending 1=queued 2=running 3=success 4=failed 5=skipped 6=cancelled 7=compensated
    input                JSONB DEFAULT '{}',
    output               JSONB DEFAULT '{}',
    error                TEXT,
    retry_count          INT DEFAULT 0,
    max_retries          INT DEFAULT 3,
    timeout_seconds      INT DEFAULT 300,
    scheduled_at         TIMESTAMPTZ,
    started_at           TIMESTAMPTZ,
    finished_at          TIMESTAMPTZ,
    last_heartbeat       TIMESTAMPTZ,
    worker_id            VARCHAR(64),
    UNIQUE(workflow_instance_id, task_key)
);

CREATE INDEX idx_ti_wfi_status ON task_instance(workflow_instance_id, status);
```

### 4.4 execution_log — 审计日志

```sql
CREATE TABLE execution_log (
    id                   BIGSERIAL PRIMARY KEY,
    workflow_instance_id BIGINT,
    task_instance_id     BIGINT,
    level                SMALLINT NOT NULL,  -- 0=debug 1=info 2=warn 3=error
    event                VARCHAR(64),        -- "task_started", "task_failed", "retry", "compensate"
    message              TEXT,
    detail               JSONB,
    created_at           TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX idx_el_wfi ON execution_log(workflow_instance_id, created_at);
```

## 五、DAG 定义格式

### 5.1 YAML 定义（用户侧）

```yaml
name: order_processing
version: 1
config:
  timeout: 600          # 整体超时 10 分钟
  on_failure: compensate  # "compensate" | "fail" | "pause"

tasks:
  create_order:
    type: function
    handler: order.Create
    timeout: 30
    retries: 2

  deduct_inventory:
    type: function
    handler: inventory.Deduct
    depends_on: [create_order]
    timeout: 10
    retries: 3
    retry_delay: 5        # 重试间隔基数（秒）
    compensate: inventory.Restore   # 补偿函数

  charge_payment:
    type: function
    handler: payment.Charge
    depends_on: [deduct_inventory]
    timeout: 30
    retries: 2
    compensate: payment.Refund

  send_notification:
    type: http
    method: POST
    url: "https://hooks.slack.com/xxx"
    depends_on: [charge_payment]
    on_failure: skip      # 通知失败不影响主流程

  generate_invoice:
    type: function
    handler: invoice.Generate
    depends_on: [charge_payment]
    # 和 send_notification 并行执行
```

执行拓扑：
```
create_order → deduct_inventory → charge_payment → ┬─ send_notification
                                                    └─ generate_invoice
```

### 5.2 内部 JSON 表示

```json
{
  "tasks": {
    "create_order": {
      "type": "function",
      "handler": "order.Create",
      "depends_on": [],
      "timeout": 30,
      "retries": 2,
      "retry_delay": 0,
      "compensate": "",
      "on_failure": "fail"
    },
    "deduct_inventory": {
      "type": "function",
      "handler": "inventory.Deduct",
      "depends_on": ["create_order"],
      "timeout": 10,
      "retries": 3,
      "retry_delay": 5,
      "compensate": "inventory.Restore",
      "on_failure": "fail"
    }
  }
}
```

## 六、核心模块设计

### 6.1 DAG Resolver — 拓扑排序 + 环检测

```go
package dag

import "fmt"

type DAG struct {
    Tasks    map[string]TaskDef
    graph    map[string][]string // task → 依赖它的 tasks
    inDegree map[string]int
}

func New(tasks map[string]TaskDef) (*DAG, error) {
    d := &DAG{
        Tasks:    tasks,
        graph:    make(map[string][]string),
        inDegree: make(map[string]int),
    }
    d.build()
    if !d.Validate() {
        return nil, fmt.Errorf("DAG contains cycle")
    }
    return d, nil
}

func (d *DAG) build() {
    for key := range d.Tasks {
        d.inDegree[key] = 0
    }
    for key, task := range d.Tasks {
        for _, dep := range task.DependsOn {
            d.graph[dep] = append(d.graph[dep], key)
            d.inDegree[key]++
        }
    }
}

// Validate 使用 Kahn 算法检测是否有环
func (d *DAG) Validate() bool {
    return len(d.TopologicalSort()) == len(d.Tasks)
}

func (d *DAG) TopologicalSort() []string {
    inDeg := make(map[string]int)
    for k, v := range d.inDegree {
        inDeg[k] = v
    }

    var queue []string
    for k, v := range inDeg {
        if v == 0 {
            queue = append(queue, k)
        }
    }

    var result []string
    for len(queue) > 0 {
        node := queue[0]
        queue = queue[1:]
        result = append(result, node)
        for _, neighbor := range d.graph[node] {
            inDeg[neighbor]--
            if inDeg[neighbor] == 0 {
                queue = append(queue, neighbor)
            }
        }
    }
    return result
}

// ReadyTasks 给定已完成集合，返回当前可执行的 task
func (d *DAG) ReadyTasks(completed map[string]bool) []string {
    var ready []string
    for key, task := range d.Tasks {
        if completed[key] {
            continue
        }
        allDepsCompleted := true
        for _, dep := range task.DependsOn {
            if !completed[dep] {
                allDepsCompleted = false
                break
            }
        }
        if allDepsCompleted {
            ready = append(ready, key)
        }
    }
    return ready
}
```

### 6.2 Scheduler — 核心调度循环

```go
package scheduler

import (
    "context"
    "time"
)

type Scheduler struct {
    store     StateStore       // PostgreSQL
    queue     TaskQueue        // Redis Stream
    lock      DistributedLock  // Redis, 保证单实例调度
    interval  time.Duration
}

// Run 是调度主循环，通过分布式锁保证只有一个实例在运行
func (s *Scheduler) Run(ctx context.Context) error {
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        default:
        }

        acquired, err := s.lock.Acquire(ctx, "flowforge:scheduler:lock", s.interval*3)
        if err != nil || !acquired {
            time.Sleep(s.interval)
            continue
        }

        s.tick(ctx)
        s.lock.Extend(ctx, "flowforge:scheduler:lock", s.interval*3)
        time.Sleep(s.interval)
    }
}

func (s *Scheduler) tick(ctx context.Context) {
    instances, _ := s.store.ListRunningInstances(ctx)
    for _, inst := range instances {
        s.processInstance(ctx, inst)
    }
}

func (s *Scheduler) processInstance(ctx context.Context, inst *WorkflowInstance) {
    def, _ := s.store.GetDefinition(ctx, inst.DefinitionID)
    d, _ := dag.New(def.DAG.Tasks)

    tasks, _ := s.store.ListTaskInstances(ctx, inst.ID)
    completed := make(map[string]bool)
    var failedTasks []*TaskInstance

    for _, t := range tasks {
        switch t.Status {
        case StatusSuccess, StatusSkipped:
            completed[t.TaskKey] = true
        case StatusFailed:
            failedTasks = append(failedTasks, t)
        }
    }

    // 处理失败的 task
    for _, ft := range failedTasks {
        taskDef := d.Tasks[ft.TaskKey]
        if ft.RetryCount < ft.MaxRetries {
            s.scheduleRetry(ctx, ft)
            continue
        }
        if taskDef.OnFailure == "skip" {
            s.store.UpdateTaskStatus(ctx, ft.ID, StatusSkipped)
            completed[ft.TaskKey] = true
            continue
        }
        // 不可恢复的失败
        switch def.DAG.Config.OnFailure {
        case "compensate":
            s.startCompensation(ctx, inst, tasks)
        default:
            s.store.UpdateInstanceStatus(ctx, inst.ID, StatusFailed)
        }
        return
    }

    // 全部完成
    if len(completed) == len(d.Tasks) {
        s.store.UpdateInstanceStatus(ctx, inst.ID, StatusSuccess)
        return
    }

    // 找出可执行的 task 并投递
    running := s.runningTaskKeys(tasks)
    ready := d.ReadyTasks(completed)
    for _, taskKey := range ready {
        if running[taskKey] {
            continue
        }
        s.enqueueTask(ctx, inst, taskKey, d.Tasks[taskKey])
    }
}
```

### 6.3 Worker — 任务执行器

```go
package worker

import (
    "context"
    "time"
)

// HandlerFunc 是用户注册的任务处理函数
type HandlerFunc func(ctx context.Context, input map[string]any) (output map[string]any, err error)

type Worker struct {
    id        string
    handlers  map[string]HandlerFunc  // handler_name → function
    queue     TaskQueue
    store     StateStore
    heartbeat time.Duration
}

// Register 注册任务处理函数
func (w *Worker) Register(name string, fn HandlerFunc) {
    w.handlers[name] = fn
}

// Run 启动 worker，竞争消费 Redis Stream
func (w *Worker) Run(ctx context.Context) error {
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        default:
        }

        msg, err := w.queue.Consume(ctx, "flowforge-workers", w.id)
        if err != nil {
            time.Sleep(time.Second)
            continue
        }

        go w.execute(ctx, msg)
    }
}

func (w *Worker) execute(ctx context.Context, msg *TaskMessage) {
    handler, ok := w.handlers[msg.Handler]
    if !ok {
        w.reportFailed(ctx, msg.TaskInstanceID, "handler not found: "+msg.Handler)
        return
    }

    // 标记开始执行
    w.store.UpdateTaskStarted(ctx, msg.TaskInstanceID, w.id)

    // 启动心跳 goroutine
    hbCtx, hbCancel := context.WithCancel(ctx)
    defer hbCancel()
    go w.heartbeatLoop(hbCtx, msg.TaskInstanceID)

    // 带超时执行
    execCtx, cancel := context.WithTimeout(ctx, time.Duration(msg.Timeout)*time.Second)
    defer cancel()

    output, err := handler(execCtx, msg.Input)
    if err != nil {
        if execCtx.Err() == context.DeadlineExceeded {
            w.reportFailed(ctx, msg.TaskInstanceID, "TIMEOUT")
        } else {
            w.reportFailed(ctx, msg.TaskInstanceID, err.Error())
        }
        return
    }

    w.reportSuccess(ctx, msg.TaskInstanceID, output)
    w.queue.Ack(ctx, msg.ID) // 确认消费
}

func (w *Worker) heartbeatLoop(ctx context.Context, taskInstanceID int64) {
    ticker := time.NewTicker(w.heartbeat)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            w.store.UpdateHeartbeat(ctx, taskInstanceID, w.id)
        }
    }
}
```

### 6.4 Saga 补偿

```go
package scheduler

// startCompensation 逆序执行已完成 task 的补偿函数
func (s *Scheduler) startCompensation(ctx context.Context, inst *WorkflowInstance, tasks []*TaskInstance) {
    s.store.UpdateInstanceStatus(ctx, inst.ID, StatusCompensating)

    // 按完成时间倒序
    sort.Slice(tasks, func(i, j int) bool {
        return tasks[i].FinishedAt.After(tasks[j].FinishedAt)
    })

    for _, t := range tasks {
        if t.Status != StatusSuccess {
            continue
        }
        def, _ := s.store.GetDefinition(ctx, inst.DefinitionID)
        taskDef := def.DAG.Tasks[t.TaskKey]

        if taskDef.Compensate == "" {
            continue // 没有补偿函数，跳过
        }

        // 创建补偿任务
        compTask := &TaskInstance{
            WorkflowInstanceID: inst.ID,
            TaskKey:            t.TaskKey + ":compensate",
            TaskType:           "function",
            Status:             StatusPending,
            Input:              t.Output, // 用原始输出作为补偿输入
            MaxRetries:         1,
            TimeoutSeconds:     60,
        }
        s.store.CreateTaskInstance(ctx, compTask)

        // 同步执行补偿（补偿不并行，严格逆序）
        s.enqueueTask(ctx, inst, compTask.TaskKey, TaskDef{
            Type:    "function",
            Handler: taskDef.Compensate,
            Timeout: 60,
        })
    }
}
```

### 6.5 崩溃恢复

```go
package scheduler

// Recover 在 Scheduler 启动时调用，清理僵尸任务
func (s *Scheduler) Recover(ctx context.Context) error {
    staleThreshold := time.Now().Add(-60 * time.Second)

    // 1. 心跳超时的 running task → 标记失败
    staleTasks, _ := s.store.FindStaleTasks(ctx, staleThreshold)
    for _, t := range staleTasks {
        s.store.UpdateTaskStatus(ctx, t.ID, StatusFailed)
        s.store.InsertLog(ctx, t.WorkflowInstanceID, t.ID, LevelWarn,
            "worker_lost", "Worker heartbeat timeout, marking as failed", nil)
    }

    // 2. 重新驱动所有 running 的 workflow
    instances, _ := s.store.ListRunningInstances(ctx)
    for _, inst := range instances {
        s.processInstance(ctx, inst)
    }
    return nil
}
```

## 七、API 设计

### 7.1 工作流定义

```
POST   /api/v1/definitions          创建/更新工作流定义
GET    /api/v1/definitions          列出所有定义
GET    /api/v1/definitions/:id      获取定义详情
DELETE /api/v1/definitions/:id      删除定义
```

### 7.2 工作流实例

```
POST   /api/v1/workflows            触发一次工作流执行
GET    /api/v1/workflows             列出实例（支持状态过滤）
GET    /api/v1/workflows/:id         获取实例详情（含所有 task 状态）
POST   /api/v1/workflows/:id/cancel  取消执行
POST   /api/v1/workflows/:id/pause   暂停
POST   /api/v1/workflows/:id/resume  恢复
POST   /api/v1/workflows/:id/retry   重试失败的 task
```

### 7.3 监控

```
GET    /api/v1/stats                 全局统计（运行中/成功/失败数量）
GET    /metrics                      Prometheus metrics 端点
GET    /healthz                      健康检查
```

## 八、用户使用示例

```go
package main

import "github.com/yourname/flowforge"

func main() {
    engine := flowforge.New(flowforge.Config{
        DatabaseURL: "postgres://localhost:5432/flowforge",
        RedisURL:    "redis://localhost:6379",
    })

    // 注册任务处理函数
    engine.Register("order.Create", func(ctx context.Context, input map[string]any) (map[string]any, error) {
        orderID := generateOrderID()
        // ... 创建订单逻辑
        return map[string]any{"order_id": orderID}, nil
    })

    engine.Register("inventory.Deduct", func(ctx context.Context, input map[string]any) (map[string]any, error) {
        // input 自动包含上游 task 的 output
        orderID := input["order_id"].(string)
        // ... 扣库存逻辑
        return map[string]any{"deducted": true}, nil
    })

    engine.Register("inventory.Restore", func(ctx context.Context, input map[string]any) (map[string]any, error) {
        // 补偿函数：恢复库存
        return nil, nil
    })

    // 从 YAML 加载工作流定义
    engine.LoadDefinition("workflows/order_processing.yaml")

    // 启动引擎（API Server + Scheduler + Worker 一体化）
    engine.Start(":8080")
}
```

## 九、项目结构

```
flowforge/
├── cmd/
│   └── flowforge/
│       └── main.go              # CLI 入口
├── internal/
│   ├── dag/
│   │   ├── dag.go               # DAG 解析 + 拓扑排序
│   │   └── dag_test.go
│   ├── scheduler/
│   │   ├── scheduler.go         # 调度主循环
│   │   ├── compensator.go       # Saga 补偿
│   │   ├── recovery.go          # 崩溃恢复
│   │   └── retry.go             # 重试策略
│   ├── worker/
│   │   ├── worker.go            # 任务执行器
│   │   └── heartbeat.go         # 心跳管理
│   ├── store/
│   │   ├── store.go             # 接口定义
│   │   └── postgres.go          # PostgreSQL 实现
│   ├── queue/
│   │   ├── queue.go             # 接口定义
│   │   └── redis_stream.go      # Redis Stream 实现
│   └── api/
│       ├── server.go            # HTTP Server
│       ├── handler_definition.go
│       ├── handler_workflow.go
│       └── handler_stats.go
├── pkg/
│   └── flowforge.go             # 公开的 Engine 入口（用户 import 这个）
├── migrations/
│   └── 001_init.sql
├── examples/
│   ├── order_processing/
│   └── etl_pipeline/
├── go.mod
├── go.sum
├── Makefile
└── README.md
```

## 十、关键 Metrics

| Metric | 类型 | 说明 |
|--------|------|------|
| `flowforge_workflows_total` | Counter | 工作流实例总数（按状态分标签） |
| `flowforge_tasks_total` | Counter | 任务实例总数（按状态分标签） |
| `flowforge_task_duration_seconds` | Histogram | 任务执行耗时分布 |
| `flowforge_queue_depth` | Gauge | 队列中待消费的任务数 |
| `flowforge_scheduler_tick_duration` | Histogram | 调度循环单次耗时 |
| `flowforge_compensations_total` | Counter | 触发补偿的次数 |
| `flowforge_retries_total` | Counter | 重试次数 |
