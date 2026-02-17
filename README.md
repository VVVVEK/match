# MatchMaster

硬件交易数据自动化分析与语义对单系统（FastAPI + LLM + ChromaDB）。

本项目面向 IT 硬件交易场景，目标是把“聊天消息”自动转成可检索、可追溯、可筛选的结构化供需数据，并进一步完成语义级对单。

---

## 目录

1. [项目定位](#项目定位)
2. [核心能力](#核心能力)
3. [系统架构与数据流](#系统架构与数据流)
4. [仓库结构说明](#仓库结构说明)
5. [运行环境要求](#运行环境要求)
6. [安装与启动](#安装与启动)
7. [配置说明](#配置说明)
8. [源数据与数据库约定](#源数据与数据库约定)
9. [四阶段流水线详解](#四阶段流水线详解)
10. [Web API 说明](#web-api-说明)
11. [WebSocket 消息协议](#websocket-消息协议)
12. [产物与目录规范](#产物与目录规范)
13. [实时找货机制](#实时找货机制)
14. [前端工作台能力](#前端工作台能力)
15. [性能与并发调优](#性能与并发调优)
16. [排障手册](#排障手册)
17. [安全与合规建议](#安全与合规建议)
18. [调试与辅助脚本](#调试与辅助脚本)
19. [扩展开发指南](#扩展开发指南)
20. [已知限制](#已知限制)

---

## 项目定位

### 解决的问题

- 聊天群和私聊中的交易信息格式混乱、噪声多、重复高。
- 同一型号存在简称、别称、错拼，关键词检索召回不足。
- 纯人工对单效率低，且缺少消息来源追溯。
- 实时信息增量更新困难，容易漏单。

### 设计原则

- 先结构化，再匹配：先做提取与归一，再做向量检索与语义判断。
- 追溯优先：结果中保留 `_source_indices` 与 `_original_messages`。
- 可视化运行：Web 端提供阶段进度、日志、历史任务与结果导出。
- 增量实时：定时抓取窗口内新消息，更新实时快照与提醒计数。

---

## 核心能力

1. 多数据库聚合抓取（单库 / 多库模式）。
2. 自动识别消息时间字段类型（`timestamp/text/epoch_s/epoch_ms`）。
3. 基于 LLM 的需求/供应提取与买卖分类（步骤2）。
4. 基于 Embedding + ChromaDB 的候选召回（步骤3）。
5. 基于 LLM 的候选精排与匹配判定（步骤4）。
6. WebSocket 实时状态推送（日志、进度、实时更新事件）。
7. 历史任务管理（查询、回放、删除）。
8. 实时找货悬浮窗（浏览器弹窗模式 + `pywebview` 客户端置顶模式）。

---

## 系统架构与数据流

### 核心模块

- `read_save1.py`: 从 PostgreSQL 导出原始消息并聚合为 JSONL。
- `dify_agent_batch.py`: 并发调用 LLM，提取买卖结构化字段。
- `match_workflow.py`: 构建向量索引并执行语义对单。
- `web_server.py`: FastAPI 服务、任务编排、实时轮询、历史管理。
- `web_ui.html`: 单页工作台与实时悬浮窗前端。

### 主流水线（任务模式）

```text
PostgreSQL
  -> read_save1.export_messages
  -> messages{num}.jsonl
  -> dify_agent_batch.run_batch_analysis
  -> messages{num}_buy.json + messages{num}_sell.json
  -> match_workflow.run_match_workflow
  -> chroma_db + final_matched_{num}.json
  -> web_data/task_{num}/ 归档
```

### 实时流水线（实时找货模式）

```text
定时轮询 PostgreSQL（窗口 span_days）
  -> 去重增量写入 rt_messages.jsonl
  -> dify_agent_batch.run_batch_analysis (仅提取，不做步骤3/4)
  -> 合并到 realtime/snapshot.json
  -> pending 计数 + WebSocket realtime_update 推送
```

---

## 仓库结构说明

> 当前仓库是 Python 脚本化工程，未拆分为 package。

| 路径 | 作用 |
| --- | --- |
| `web_server.py` | 主服务入口。提供 REST + WebSocket + 实时线程。 |
| `web_ui.html` | 主控制台页面（任务参数、结果展示、历史、悬浮窗）。 |
| `read_save1.py` | 步骤1：数据库导出与跨库去重聚合。 |
| `dify_agent_batch.py` | 步骤2：LLM 提取与买卖分类。 |
| `match_workflow.py` | 步骤3/4：向量召回 + LLM 精排对单。 |
| `main_pipeline.py` | CLI 总入口（交互式，见“已知限制”）。 |
| `llm_local_config.py` | 统一加载 `llm_config.json` 与 YAML Prompt。 |
| `llm_config.json` | LLM 模型、密钥、地址、温度、Prompt 覆盖配置。 |
| `step1.yml` | 步骤2提取 Prompt 来源（兜底）。 |
| `step2.yml` | 步骤4匹配 Prompt 来源（兜底）。 |
| `db_config.json` | Web 任务模式数据库配置（单库/多库/历史）。 |
| `realtime_config.json` | 实时找货配置（开关、窗口、轮询、库配置）。 |
| `web_data/` | 任务与实时产物目录。 |
| `float_client.py` | `pywebview` 启动器，独立置顶悬浮窗客户端。 |
| `generate_cert.py` | 生成自签名证书（`cert.pem` / `key.pem`）。 |
| `debug_dify.py` | Dify streaming 接口调试脚本。 |
| `debug_new_db.py` | 数据库探测脚本（schema/表/采样）。 |
| `need_workflow_bridge.py` | CSV need 字段桥接到 workflow 的独立工具。 |
| `启动实时找货悬浮窗.bat` | Windows 一键启动 `float_client.py`。 |

---

## 运行环境要求

### Python 版本

- 推荐 `Python 3.10+`（代码使用了 `str | list` 等 3.10 语法）。

### 操作系统

- Windows 优先（仓库内含 `.bat`、编码兼容与悬浮窗使用场景均偏 Windows）。
- Linux/macOS 理论可运行服务端脚本，但悬浮窗体验与证书步骤需自行适配。

### 依赖库（按当前源码导入）

- `fastapi`
- `uvicorn`
- `openai`
- `chromadb`
- `psycopg2-binary`
- `pyyaml`
- `cryptography`（仅生成证书时需要）
- `pywebview`（仅桌面悬浮窗客户端需要）

安装命令：

```bash
pip install fastapi uvicorn openai chromadb psycopg2-binary pyyaml cryptography pywebview
```

---

## 安装与启动

### 1) 启动 Web 工作台（推荐）

```bash
python web_server.py
```

默认访问：

- HTTP: `http://localhost:8000`
- 若目录下存在 `cert.pem` + `key.pem`，自动启用 HTTPS。

### 2) 生成本地自签名证书（可选）

```bash
python generate_cert.py
```

生成后再次启动 `web_server.py` 会走 HTTPS 模式。

### 3) 启动独立悬浮窗客户端（可选）

```bash
python float_client.py
```

或双击：

```text
启动实时找货悬浮窗.bat
```

### 4) 单独运行步骤脚本（调试用）

步骤1：

```bash
python read_save1.py
```

步骤2：

```bash
python dify_agent_batch.py --input messagesxxxx.jsonl --threads 20
```

步骤3/4：

```bash
python match_workflow.py --num 260212-15-08 --threads 100
```

---

## 配置说明

### 1. `llm_config.json`

结构：

```json
{
  "llm": {
    "model": "qwen3-235b-a22b-instruct-2507",
    "api_key": "YOUR_API_KEY",
    "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1",
    "temperature": 0.2
  },
  "prompts": {
    "step1": "...",
    "step2": "..."
  }
}
```

说明：

- `llm` 被步骤2与步骤4复用。
- 如果 `prompts.step1/step2` 为空，`llm_local_config.py` 会回退读取 `step1.yml/step2.yml` 中 `model_config.pre_prompt`。

### 2. `db_config.json`

任务模式数据库配置：

- `mode`: `single` / `multi`
- `dsn`: 单库主 DSN
- `selected_dsns`: 多库模式的勾选 DSN
- `history`: 历史 DSN 列表（UI 下拉联想来源）

### 3. `realtime_config.json`

实时模式配置：

- `enabled`: 是否开启实时轮询
- `span_days`: 轮询窗口天数
- `refresh_interval_sec`: 轮询间隔秒数
- `mode/dsn/selected_dsns/history`: 与任务模式同逻辑

### 4. 环境变量（可选）

- `PG_DSN`: 步骤1默认 DSN（覆盖内置默认值）
- `PG_SCHEMA`: 表 schema（默认 `public`）
- `OPENAI_API_KEY` / `OPENAI_BASE_URL` / `OPENAI_MODEL`: 步骤脚本 CLI 参数兜底来源之一

---

## 源数据与数据库约定

### 目标表

- 群聊表：`group_chat_records`
- 私聊表：`user_chat_records`

### 必需字段（按查询语句）

- `source`
- `sender_id`（群聊表）或 `user_id`（私聊表）
- `message_content`
- `timestamp`

### 时间字段兼容

`read_save1._detect_timestamp_mode` 会自动识别：

- `timestamp` 类型（datetime）
- `text`（字符串日期）
- `epoch_s`
- `epoch_ms`

### 导出规则

- 时间范围包含起止日期。
- `sender_id/user_id` 为空、`self/system`、命中黑名单关键字会过滤。
- 空消息过滤。
- 跨库全局去重键：`(sender_id, message_content)`。
- 输出按 `sender_id` 排序。

### 黑名单关键字（内置）

`["鼎辉", "比特", "中合", "云小圈", "鼎算", "星空", "星熠", "极光"]`

> 目前写死在 `read_save1.py`，不是配置化项。

---

## 四阶段流水线详解

### 阶段1：导出与聚合（`read_save1.py`）

输入：

- PostgreSQL 连接（单个或多个 DSN）
- 时间范围
- 数据类型（群聊/个人/全部）

输出：

- `messages{num}.jsonl`

单行结构示例：

```json
{
  "source": "Combined",
  "sender_id": "某用户",
  "message_content": ["消息1", "消息2"],
  "count": 2
}
```

### 阶段2：LLM 提取（`dify_agent_batch.py`）

处理逻辑：

- 每个 `sender_id` 一条任务。
- 请求体形如：
  - `sender_id`
  - `message_content`: 带索引数组
- 并发线程池 + 每任务最多重试 3 次。
- 单任务输入长度上限 `15000` 字符（超出截断）。

输出：

- `messages{num}_buy.json`
- `messages{num}_sell.json`

聚合结构示例：

```json
[
  {
    "product_name": "5090风扇卡",
    "offers": [
      {
        "supplier": "某用户",
        "price": "无",
        "amount": "100片",
        "_source_indices": [0, 2],
        "_source_dates": ["2026-02-12"],
        "_source_date_max": "2026-02-12",
        "_original_messages": ["..."]
      }
    ]
  }
]
```

### 阶段3：向量嵌入（`match_workflow.py`）

处理逻辑：

- 读取 `*_sell.json`。
- 使用 `text-embedding-v4` 对 `product_name` 向量化。
- 按 `offers` 写入 Chroma collection：`hardware_offers`。
- 每次运行会删除并重建该 collection。

### 阶段4：对单匹配（`match_workflow.py`）

处理逻辑：

- 遍历 `*_buy.json` 需求项。
- 向量 Top-K 召回候选供应。
- 将候选列表交给 LLM 做语义判定与理由输出。

输出：

- `final_matched_{num}.json`

单项结构示例：

```json
{
  "demand_info": {
    "product": "100G QSFP光模块",
    "amount": "8个",
    "buyer": "AI服务器-梁狄林"
  },
  "matched_offers": [
    {
      "product_name": "MCX623106AN-CDAT双口100G",
      "supplier": "夏",
      "price": "无",
      "stock": "无",
      "match_score": "匹配",
      "reason": "型号与语义一致",
      "_source_indices": [0],
      "_original_messages": ["..."]
    }
  ],
  "_original_query": {
    "product_name": "...",
    "buyer": "...",
    "amount": "...",
    "price": "...",
    "source_indices": [0],
    "original_messages": ["..."]
  }
}
```

---

## Web API 说明

服务实现：`web_server.py`

### 页面与配置

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/` | 返回 `web_ui.html` |
| `GET` | `/api/db_config` | 读取任务数据库配置 |
| `POST` | `/api/db_config` | 保存任务数据库配置 |
| `POST` | `/api/test_db` | 测试任务数据库连接 |
| `GET` | `/api/realtime_config` | 读取实时配置 |
| `POST` | `/api/realtime_config` | 保存实时配置 |
| `POST` | `/api/realtime_test_db` | 测试实时数据库连接 |

### 任务管理

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/start` | 启动新任务（后台线程执行） |
| `GET` | `/api/history` | 获取历史任务列表 |
| `DELETE` | `/api/history/{num}` | 删除指定任务目录 |
| `GET` | `/api/results/{num}` | 返回任务对单结果 + 供货数据 + meta |

### 实时找货

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/realtime_state` | 获取实时状态（计数/窗口/配置） |
| `GET` | `/api/realtime_snapshot` | 获取实时快照（buy/sell + meta） |
| `POST` | `/api/realtime_ack` | 清零 pending 计数 |

> FastAPI 默认会提供 OpenAPI 页面：`/docs` 与 `/redoc`（如未被显式关闭）。

---

## WebSocket 消息协议

连接地址：

- `ws://<host>:8000/ws`（或 `wss://`）

消息类型：

- `init`: 初始状态（日志、进度、运行状态、实时状态）
- `log`: 日志增量
- `progress`: 阶段进度
- `stats`: 统计数据（导出量、买卖数量、匹配量）
- `realtime_update`: 实时增量通知（新增消息与买卖数量）

`realtime_update.data` 关键字段：

- `count`/`sell_count`/`buy_count`: 待处理累计计数
- `increment_count`/`increment_sell`/`increment_buy`: 本次轮询增量
- `window_start`/`window_end`
- `updated_at`

---

## 产物与目录规范

### 任务目录

`web_data/task_{num}/`

- `meta.json`: 任务参数、状态、阶段统计
- `messages{num}.jsonl`
- `messages{num}_buy.json`
- `messages{num}_sell.json`
- `final_matched_{num}.json`
- `chroma_db/`（向量库持久化目录）

### 实时目录

`web_data/realtime/`

- `state.json`: 实时状态（含去重索引、pending 计数等）
- `snapshot.json`: 实时聚合快照
- `rt_messages.jsonl`: 本轮增量输入缓存

---

## 实时找货机制

### 周期逻辑

1. 根据 `realtime_config.json` 判断是否启用。
2. 计算窗口 `[today-span_days+1, today]`。
3. 从配置 DSN 抓取群聊+私聊数据。
4. 用 `seen[date]` 去重，生成增量 JSONL。
5. 调用步骤2提取买卖数据。
6. 合并进 `snapshot.json`，更新 `pending_*` 计数。
7. 通过 WebSocket 推送 `realtime_update`。

### 注意点

- 实时模式不执行步骤3/4，不直接产出 `final_matched`。
- `snapshot` 在查询接口层会按窗口再次过滤，确保展示与窗口一致。
- `POST /api/realtime_ack` 仅清零 pending 计数，不清空快照内容。

---

## 前端工作台能力

### 主任务页

- 参数输入：编号、日期范围、数据类型、LLM线程、向量线程、Top-K、测试限制。
- 执行状态：阶段名、百分比、ETA、滚动日志。
- 结果视图：
  - 对单模式（需求视角）
  - 找货模式（供应视角）
- 筛选：
  - 显示存疑
  - 显示不匹配
  - 屏蔽自买自卖
  - 型号高亮
- 搜索联想：型号、用户。
- 结果导出：CSV（对单/找货两种格式）。

### 历史页

- 查看任务列表（含实时卡片）。
- 加载历史结果回放。
- 删除历史任务目录。

### 悬浮窗能力

- 浏览器内独立弹窗模式。
- `client_mode=true` 客户端模式（配合 `float_client.py`）。
- 悬浮窗内支持：
  - 实时刷新
  - 产品搜索与联想
  - 任务切换
  - 原始消息详情查看

---

## 性能与并发调优

### 关键参数

- `threads`（LLM并发线程）
  - 同时影响步骤2与步骤4。
- `embed_threads`
  - 控制 Embedding 并发（`Semaphore`）。
- `top_k`
  - 每条需求召回候选数，增大可提高召回但会增加步骤4 token 与延迟。
- `limit`
  - 测试时仅处理前 N 条，快速验证流程。

### 调优建议

1. 先用小数据集验证 Prompt 与字段质量，再扩大并发。
2. Embedding 与 Chat 请求使用同一 LLM 平台时，注意总 QPS 限流。
3. Top-K 不宜盲目拉高，建议 20~30 试验。
4. 如果步骤2失败率高，优先降低 `threads` 再看重试日志。

---

## 排障手册

### 1) 启动时报 LLM API key 为空

- 检查 `llm_config.json` 的 `llm.api_key`。
- 或通过调用参数传入 `api_key`。

### 2) PostgreSQL 连接失败

- 先用 `/api/test_db` 或 `/api/realtime_test_db` 验证 DSN。
- 检查网络连通、防火墙、端口、账户权限、SSL 策略。

### 3) 实时模式不更新

- 检查 `realtime_config.enabled=true`。
- 确认 `refresh_interval_sec` > 0。
- 查看 `web_data/realtime/state.json` 的 `last_fetch_at` 是否变化。

### 4) 删除历史任务失败（Windows）

- 可能是 Chroma 文件句柄尚未释放。
- 服务端已有重试机制，稍后再试。

### 5) 浏览器无法原生置顶悬浮

- 局域网 HTTP 下受浏览器安全策略限制。
- 建议启用 HTTPS 或使用 `float_client.py` 桌面客户端模式。

---

## 安全与合规建议

1. 禁止把真实 `api_key` 提交到仓库。
2. 建议将 `llm_config.json`、`db_config.json`、`realtime_config.json` 加入忽略规则或改为模板文件。
3. `snapshot/state` 可能包含大量原始消息，需按业务合规策略管理保存周期。
4. 建议为数据库账号配置最小权限（只读）。
5. 对外部署时务必加鉴权与访问控制（当前 API 默认无鉴权）。

---

## 调试与辅助脚本

### `debug_dify.py`

- 用 streaming 方式验证 Dify 接口连通与响应内容。

### `debug_new_db.py`

- 扫描数据库 schema、表、字段、样本行。
- 适合新环境接入前做结构确认。

### `need_workflow_bridge.py`

- 从 `analyze*.csv` 提取 `need` 字段。
- 调用 `/workflows/run` 并解析返回结构。
- 用于外部工作流桥接实验，不在主流程中调用。

### `generate_cert.py`

- 生成本地自签名证书，帮助 Web 服务切换 HTTPS。

### `float_client.py`

- 通过 `pywebview` 创建置顶悬浮窗。
- 支持保存历史连接地址并快速回连。

---

## 扩展开发指南

### 1) 替换/升级模型

- 在 `llm_config.json` 修改 `model/base_url/api_key/temperature`。
- 需要区分步骤2和步骤4策略时，可扩展为分步模型配置。

### 2) 调整 Prompt

- 优先在 `llm_config.json.prompts.step1/step2` 覆盖。
- 若留空，将自动回退 `step1.yml/step2.yml`。

### 3) 扩展数据库来源

- 现有是 DSN 列表聚合。
- 可在 `read_save1.export_messages` 外层扩展数据源适配器，再统一输出 JSONL。

### 4) 增加后处理规则

- 可在步骤2与步骤4之间增加规则层（规格归一、品牌词典、别名映射）。
- 保持 `_source_indices` 与 `_original_messages` 不丢失，保证可追溯。

### 5) 服务化改造建议

- 增加鉴权（JWT/API Key）与多租户隔离。
- 为长任务引入任务队列（如 Celery/RQ）与持久化日志。
- 为结果和快照增加 TTL 与归档策略。

---

## 已知限制

1. `main_pipeline.py` 调用 `match_workflow.run_match_workflow` 传入了 `use_existing_db`，但当前 `match_workflow.py` 的函数签名无该参数，CLI 总入口可能报参数错误。
2. 实时模式目前只做“提取与找货快照”，不做实时对单。
3. API 未内置鉴权，默认适合内网受控环境。
4. `db_config.json`、`realtime_config.json`、`llm_config.json` 含敏感连接信息风险较高，需自行加密或改造配置管理。
5. 前端依赖 CDN（Tailwind/Lucide），离线环境需替换为本地静态资源。

---

## 快速上手（推荐路径）

1. 配置 `llm_config.json`（尤其 `api_key/base_url/model`）。
2. 启动服务：`python web_server.py`。
3. 进入页面 `http://localhost:8000`。
4. 先在数据库配置中测试 DSN 连通。
5. 选择日期范围与参数，启动任务。
6. 在结果页切换“对单模式/找货模式”，并按需导出 CSV。
7. 需要增量监控时，打开实时配置并启用实时找货。

---

如果你准备继续维护这个仓库，建议下一步先做三件事：

1. 修复 `main_pipeline.py` 与 `match_workflow.py` 的参数不一致。
2. 引入 `.env` 或密钥管理，移除仓库明文凭据。
3. 补一份 `requirements.txt` 与最小化部署脚本。
