# mcp-kanban 架构与设计文档

## 1. 概述与设计原则

`mcp-kanban` 是一个轻量级单进程服务，用于将多模型协作任务编排与可观测性整合到统一的本地看板中。系统通过单一 MCP（Model Context Protocol）服务端对接 Coordinator，由后端直接以子进程方式调度成熟的第三方 CLI Agent 执行具体任务，并通过 Web 看板实时展示执行状态与变更。

### 核心设计原则
* **极简边界**：系统不自研 Agent 执行循环（文件编辑、终端执行、上下文压缩等），直接复用第三方 CLI 作为执行引擎。
* **单一 MCP 入口**：仅 Coordinator 客户端接入 MCP Server；Worker 与 Verifier 以无头 CLI 子进程运行，无需各自维护 MCP 配置。
* **进程即状态**：后端直接持有子进程句柄，进程生命周期与任务运行状态严格一致，无需分布式心跳或租约机制。
* **车道级硬互斥**：通过数据库条件唯一索引约束并发边界，在允许 `code` 与 `doc` 任务并行的同时，杜绝同类型写任务冲突与验收污染。
* **强制验收门禁**：所有写入类任务（`code` / `doc`）在 Worker 完成后自动进入 `REVIEW` 状态，仅在 Verifier 返回明确通过信号后才可流转至 `DONE`。
* **Git 统一存储**：代码与文档产物统一保存在目标 Git 仓库中，不维护独立的产物副本目录。

---

## 2. 系统架构

```mermaid
flowchart TD
    User["User"] <-->|"Interaction"| Coordinator["Coordinator Client (MCP Client)"]
    Coordinator -->|"MCP over Streamable HTTP (/mcp)"| Server["mcp-kanban Server (FastAPI + MCP + SQLite)"]
    Config["agents.yaml & .env"] -.->|"Load Profiles & Env Keys"| Server
    Server -->|"SSE (/api/stream)"| WebUI["Web Kanban Dashboard"]

    Server -->|"subprocess"| Claude["Claude Code (claude -p)"]
    Server -->|"subprocess"| Codex["Codex CLI (codex exec)"]
    Server -->|"subprocess"| OpenCode["OpenCode (opencode run)"]

    Claude --> Repo["Target Git Repository (--repo)"]
    Codex --> Repo
    OpenCode --> Repo
    Server -.->|"Read-only git status / diff"| Repo
```

### 组件职责
* **Coordinator 客户端**：任意支持 MCP 的客户端（如 Claude Code、Codex、Cursor、Antigravity 等）。负责需求拆解、创建任务、派发 Worker 与 Verifier、根据验收结论推进迭代。
* **mcp-kanban 后端**：单进程 Python 服务（`FastAPI` + 官方 `mcp` SDK + `SQLite`），负责维护任务状态机、车道互斥锁、子进程调度、日志采集与 SSE 事件广播。
* **CLI 执行引擎**：由后端通过 `subprocess` 拉起的无头 CLI 进程，执行具体的代码编写、文档撰写、只读调研或代码审查与测试验证。
* **Web 观察看板**：轻量单页前端，通过 SSE 接收实时进度、展示任务列状态、预览 `git diff` 与原始日志，并提供中止运行与人类留言入口。

---

## 3. CLI 适配器与配置规范

不同 CLI 工具对自定义 `base_url` 的底层 API 协议存在硬性要求。系统不引入额外的协议转换代理，而是通过内置适配器按接口协议直接匹配对应 CLI：

| 适配器标识 | 无头调用形态 | 支持协议与认证方式 | 适用场景 |
| :--- | :--- | :--- | :--- |
| `claude` | `claude -p "<prompt>"` | **Anthropic Messages API**（`/v1/messages`）<br>通过 `ANTHROPIC_BASE_URL`、`ANTHROPIC_AUTH_TOKEN`、`ANTHROPIC_MODEL` 注入（需清除 `ANTHROPIC_API_KEY` 避免认证头冲突）；亦支持官方订阅登录 | 原生 Anthropic API 或提供 Anthropic 兼容端点的第三方服务（如 DeepSeek `/anthropic`、百炼/Coding Plan、OpenRouter 等） |
| `codex` | `codex exec "<prompt>"` | **OpenAI Responses API**（`/v1/responses`，不支持旧版 `/v1/chat/completions`）；支持官方订阅登录或自定义 `model_providers` 及 `reasoning_effort` | OpenAI 官方订阅或原生支持 Responses API 的服务端点 |
| `opencode` | `opencode run "<prompt>"` | 支持 OpenAI `/v1/chat/completions`、Responses、Anthropic、Google 等多种协议，通过配置文件声明自定义 `baseURL` 与模型 | 仅提供标准 OpenAI Chat Completions 接口的自定义端点 |

### 凭据隔离与配置文件
敏感凭据（API Key）统一存放在本地 `.env` 文件中（由 `.gitignore` 忽略）；`agents.yaml` 仅声明环境变量名。后端仅向 Coordinator 暴露 Agent 代号、角色、允许车道与模型说明，明文密钥不会进入任何对话上下文。完整配置模板见 [agents.example.yaml](../examples/agents.example.yaml)。

```yaml
repo: "/path/to/your/git-repo"
default_timeout_minutes: 15

agents:
  worker-code-claude:
    adapter: claude
    role: worker
    allowed_lanes: ["code"]
    model: "qwen3-coder-plus"
    base_url: "https://your-anthropic-compatible-endpoint"
    api_key_env: "CN_ANTHROPIC_KEY"
    description: "Code implementation worker (Anthropic-compatible endpoint)"

  worker-doc-opencode:
    adapter: opencode
    role: worker
    allowed_lanes: ["doc", "readonly"]
    model: "my-provider/deepseek-v3"
    base_url: "https://your-chat-completions-endpoint/v1"
    api_key_env: "CN_OPENAI_KEY"
    description: "Documentation and research worker (OpenAI Chat Completions endpoint)"

  verifier-codex:
    adapter: codex
    role: verifier
    allowed_lanes: ["code", "doc"]
    model: "gpt-5.3-codex"
    reasoning_effort: "high"
    auth_mode: "subscription"
    description: "Independent verifier for git diff review and test execution"
```

---

## 4. 进度输出与验收门禁协议

为兼顾看板可读性与接入复杂度，子进程不接入 MCP，而是通过标准输出（`stdout`）的约定行与后端通信。

### 4.1 结构化进度输出
后端在构造发往 Worker / Verifier 的执行指令时，统一附加输出约定：
* 每完成一个关键阶段或遇到阻塞，在 `stdout` 单独输出一行以 `[PROGRESS]` 开头的精简中文摘要（1~2 句），例如：
  ```text
  [PROGRESS] 已更新登录超时校验逻辑，开始执行单元测试
  ```
* 后端逐行流式解析子进程输出：仅将 `[PROGRESS]` 摘要行及生命周期事件（启动、结束、变更文件数）写入 `events` 表并实时推送至看板；完整原始终端日志静默写入 `.board/logs/<run_id>.log`，在前端默认折叠。

### 4.2 任务状态机与强制验收门禁
对于 Verifier 角色，指令额外要求在输出末尾给出明确裁决行：
* 通过：`[VERDICT: PASS]`
* 不通过：`[VERDICT: FAIL] <简明缺陷清单>`

```mermaid
stateDiagram-v2
    [*] --> TODO : create_task
    TODO --> IN_PROGRESS : dispatch_worker (acquire lane)
    IN_PROGRESS --> REVIEW : code or doc exit 0 (keep lane)
    IN_PROGRESS --> DONE : readonly exit 0
    IN_PROGRESS --> TODO : cancel_run or failed (release lane)
    REVIEW --> DONE : verifier PASS (release lane)
    REVIEW --> TODO : verifier FAIL (save feedback, release lane)
```

状态流转由后端强制执行，Coordinator 无法直接将写入类任务置为 `DONE`：
1. `lane` 为 `code` 或 `doc` 的任务，Worker 进程正常退出（`exit_code == 0`）后，后端自动置为 `REVIEW` 并**继续持有该车道锁**；非零退出或超时则退回 `TODO`（或置为 `FAILED`）并释放车道。
2. 处于 `REVIEW` 的任务仅允许通过 `dispatch_verifier` 发起验收。后端解析到 `[VERDICT: PASS]` 且进程正常退出时，将任务置为 `DONE` 并释放车道。
3. 解析到 `[VERDICT: FAIL]` 或缺失有效 `PASS` 裁决时，后端将缺陷清单写入 `tasks.review_feedback`，状态退回 `TODO` 并释放车道，供后续修复迭代。
4. `lane` 为 `readonly` 的纯调研任务不修改仓库文件，Worker 正常退出后直接流转至 `DONE`。

---

## 5. 数据模型与并发控制

### 5.1 SQLite 初始化与事务规范
每次建立 SQLite 连接必须执行以下配置：
```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;
```
所有写操作必须在显式 `BEGIN IMMEDIATE` 事务中执行，避免 `DEFERRED` 事务在锁升级时绕过 `busy_timeout` 直接抛出 `SQLITE_BUSY`。任务状态变更与事件写入必须在同一事务中提交，仅在 `COMMIT` 成功后向 SSE 广播器发布事件。

### 5.2 表结构定义

#### 任务表 (`tasks`)
```sql
CREATE TABLE tasks (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    acceptance_criteria TEXT NOT NULL DEFAULT '',
    lane TEXT NOT NULL DEFAULT 'code'
        CHECK (lane IN ('code', 'doc', 'readonly')),
    status TEXT NOT NULL DEFAULT 'TODO'
        CHECK (status IN ('TODO', 'IN_PROGRESS', 'REVIEW', 'DONE', 'FAILED')),
    review_feedback TEXT NOT NULL DEFAULT '',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- 同一时刻 code / doc 车道各自最多存在 1 个未验收完成的活跃任务（覆盖 IN_PROGRESS 与 REVIEW）
CREATE UNIQUE INDEX idx_tasks_single_active_lane
ON tasks(lane)
WHERE status IN ('IN_PROGRESS', 'REVIEW') AND lane IN ('code', 'doc');
```

#### 运行记录表 (`runs`)
```sql
CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('worker', 'verifier')),
    lane TEXT NOT NULL CHECK (lane IN ('code', 'doc', 'readonly')),
    agent_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELED')),
    exit_code INTEGER,
    summary TEXT NOT NULL DEFAULT '',
    changed_files TEXT NOT NULL DEFAULT '[]',
    log_path TEXT NOT NULL DEFAULT '',
    started_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    finished_at DATETIME,
    FOREIGN KEY (task_id) REFERENCES tasks(id)
);

-- 同一时刻 code / doc 车道各自最多存在 1 个运行中的子进程
CREATE UNIQUE INDEX idx_runs_single_active_lane
ON runs(lane)
WHERE status = 'RUNNING' AND lane IN ('code', 'doc');
```

#### 事件流表 (`events`)
```sql
CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT,
    run_id TEXT,
    source TEXT NOT NULL,
    event_type TEXT NOT NULL,
    summary TEXT NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);
```

### 5.3 车道唯一性保证与并发矩阵
派发任务遵循**先占槽位、后拉进程**原则：`dispatch_worker` 与 `dispatch_verifier` 须先在 `BEGIN IMMEDIATE` 事务内更新 `tasks` 并插入 `runs` 记录；仅在事务提交成功后才执行 `subprocess.Popen`。两条条件唯一索引构成数据库级硬约束，即使发生毫秒级并发调用也会直接拦截冲突请求。

Verifier 运行时自动继承目标任务的 `lane`，确保验收期间工作区 `git diff` 与测试环境不被新的同类型写任务干扰：

| 并发组合 | 是否允许 | 说明 |
| :--- | :---: | :--- |
| `code` Worker + `doc` Worker | 允许 | 车道独立，约定 `doc` Worker 仅修改文档路径 |
| `code` Worker + `doc` Verifier | 允许 | 车道独立，互不阻塞 |
| `code` Verifier + `doc` Worker | 允许 | 车道独立，互不阻塞 |
| 任意车道 + `readonly` 任务 | 允许 | `readonly` 不受唯一索引约束 |
| `code` Worker + `code` Worker | 拒绝 | `code` 车道唯一互斥 |
| `code` Worker + `code` Verifier（或已有 `code` 任务处于 `REVIEW`） | 拒绝 | 保持 `REVIEW` 期车道锁定，防止 `git diff` 与测试结果污染 |

---

## 6. MCP 工具接口规范

服务端暴露单一 Streamable HTTP 端点 `http://127.0.0.1:8765/mcp`。为避免长耗时任务触发 MCP 客户端超时限制，所有执行类工具均采用**异步派发 + 短轮询等待**模式。

| 工具名称 | 参数 | 行为与约束 |
| :--- | :--- | :--- |
| `list_agents` | 无 | 读取 `agents.yaml`，返回可用 Agent 的 `name`、`role`、`allowed_lanes`、`model` 与 `description`（不包含任何密钥信息）。 |
| `create_task` | `title`, `description`, `acceptance_criteria`, `lane="code"` | 创建新任务（`lane` 取值 `code` / `doc` / `readonly`），返回 `task_id`。 |
| `dispatch_worker` | `task_id`, `agent_name`, `extra_instruction?` | 校验角色与 `allowed_lanes`，在事务内占用车道后异步启动 Worker 子进程并立即返回 `run_id`。若存在历史 `review_feedback`，自动注入本次指令。 |
| `dispatch_verifier` | `task_id`, `agent_name`, `extra_instruction?` | 仅允许对 `REVIEW` 状态任务调用；继承任务 `lane` 占用子进程槽位，异步启动 Verifier 并立即返回 `run_id`。 |
| `wait_runs` | `run_ids?`, `timeout_seconds=30` | 最多等待指定秒数；期间有任意子进程结束则立即返回运行结果、变更文件清单与最新任务状态，超时则返回当前最新 `[PROGRESS]` 进度。每次调用自动附带未读的 `HUMAN_NOTE`。 |
| `cancel_run` | `run_id`, `reason?` | 终止指定运行中的子进程，释放子进程槽位，并将任务状态恢复为 `TODO`（若为 Verifier 运行则恢复为 `REVIEW`）。 |
| `read_board` | `recent_events_limit=20` | 返回任务列表快照、活跃运行记录、最近事件流与未读 `HUMAN_NOTE`。 |

---

## 7. Web 观察看板与实时推送

服务默认监听 `127.0.0.1:8765`，提供轻量单页观察界面。

### 7.1 HTTP 与 SSE 接口
* `GET /`：返回单页看板 HTML。
* `GET /api/board`：返回当前任务、运行记录与最近事件的全量快照。
* `GET /api/stream`：SSE 实时事件流。后端采用每连接独立有界 `asyncio.Queue` 实现 Pub/Sub 广播，避免多标签页争抢消费；消息 `id` 对应 `events.id`，断线重连携带 `Last-Event-ID` 时自动从数据库补发缺失事件。
* `GET /api/diff`：返回目标 Git 仓库当前只读 `git diff`（限制单次响应体积）。
* `GET /api/runs/{run_id}/log`：按需读取指定运行的原始日志文件。
* `POST /api/runs/{run_id}/cancel`：供人工紧急中止失控或卡死的子进程。
* `POST /api/human-note`：写入 `source="human"` 的 `HUMAN_NOTE` 事件并推送 SSE，同时在 Coordinator 下一次调用 `wait_runs` 或 `read_board` 时自动带回。

### 7.2 界面结构
* **任务看板区**：按 `TODO` / `IN_PROGRESS` / `REVIEW` / `DONE` 四列展示任务卡片，标明车道类型、执行中的 Agent、已运行耗时及中止按钮。
* **实时事件流区**：按时间顺序展示精简中文 `[PROGRESS]` 摘要与状态流转记录，底部提供人工留言输入框。
* **任务详情抽屉**：点击任务卡片可查看实时 `git diff`、历史 `review_feedback` 以及默认折叠的原始运行日志。

---

## 8. 实施路线图

* **Phase 1：存储内核、状态机与 CLI 适配器**
  * 实现 SQLite 3 张表、条件唯一索引与 `BEGIN IMMEDIATE` 事务封装。
  * 实现 `agents.yaml` / `.env` 加载器、`claude` / `codex` / `opencode` 异步子进程适配器、`[PROGRESS]` 与 `[VERDICT]` 流式解析器及超时终止机制。
  * 补齐单元测试：验证 `code`/`doc` 车道并发、同车道互斥（含 `REVIEW` 期占位）、强制验收流转及失败打回逻辑。
* **Phase 2：MCP 服务端集成**
  * 基于 `FastAPI` 与官方 `mcp` Python SDK 在 `/mcp` 暴露 7 个工具接口。
  * 完成与 Coordinator 客户端的端到端联调（创建任务 → 派发 Worker → 自动进入 `REVIEW` → 派发 Verifier → 裁决通过/打回修复）。
* **Phase 3：SSE 广播与 Web 观察看板**
  * 实现每连接独立队列广播、`Last-Event-ID` 重放、`/api/diff`、日志查看、人工中止与留言接口。
  * 完成零构建依赖的单页观察看板。
