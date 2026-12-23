# UrbanBrain 城市超脑

文档、操作指南、测试报告及项目材料请从[文档与资料目录](docs/README.md)查找。

## 真实业务并发与合规回归（2026-11-25）

OneCityAgent 支持本人任务取消、状态查询和断线后加入原任务，页面保留真实失败、未完成和取消状态。上传返回可对应审计编号的合规检查记录，文本提取失败或检查未完成会撤回文件并展示原因。已修复长文本正则回溯导致 Gateway 阻塞、模型失败误报成功及城市超脑会话跳转问题。

新的 OneCity 私有部署包默认配置为执行 3、运行与排队合计 6、单用户合计 2，可通过部署命令参数调整。当前单机交付的实际结果与验收范围见 [交付验收记录](docs/acceptance/20261127-rc4.md)。历史浏览器、并发和十类违规回归不替代当前发布版本的业务验收。

## OneCityAgent 统一项目

OneCityAgent 已纳入 `apps/onecityagent/`，与现有 `backend/`、`frontend/`、`skills/` 和 `services/streetmodel/` 在同一 Git 仓库维护。该项目包含 GitHub `fix/street-workflow-20261125` 的街景流程修复，以及两个本地项目已有的多用户认证、会话隔离、文件代理和 SSE 改动。

在根目录分别运行 `make onecity-api`、`make onecity-coordinator`、`make onecity-web` 启动 OneCity 的三个进程。`make onecity-build` 构建城市超脑页面，`make onecity-test` 和 `make onecity-test-client` 运行其现有回归，`make onecity-verify` 验证两端真实 HTTP 接口。OneCity 配置、独立依赖环境和联调方法见 [统一项目说明](docs/design/integration-onecity-20261125.md)。

## 单机基础交付档

`citybrain` 提供 `basic-online-api` 单机安装、数据库迁移、分级业务验收、停写备份与独立目录恢复。安装材料、密钥权限、镜像身份及发布校验方式见[基础版安装与恢复](docs/installation/README.md)，本轮实际结果与能力边界见[交付验收记录](docs/acceptance/20261127-rc4.md)。发布清单和文件校验只证明材料完整性；交付结论以记录中的真实业务及恢复证据为准。

基础档使用 Linux amd64、MySQL、外部聊天模型 API 和固定兼容工具沙箱，覆盖账号、鉴权、历史、真实问答、基础 CSV 分析及文件产物。ES、街景、视频、遥感、NAS、GPU 等扩展另行验收；原地 upgrade/rollback apply 保持 fail-closed。同机独立 root/Compose 演练不能作为不同物理机器迁移通过的证据。

## 类型 6 自由文本标识符回归数据

运行 `python scripts/build_eval_text_id.py` 可从 `compliance_annotations_250.jsonl` 和 `policy_regulation.jsonl` 汇集 text_id 标注，并加入政策材料、统计年鉴风格的 20 条合成正样本与 9 条负样本。脚本按来源及正负标签固定划分约 20% 开发集、80% 测试集；数据、划分清单、测试集逐条组合分值与触发实体、分组指标、修改报告位于 `合规检测/类型6-text_id整改/`。这次划分发生在先前全量调规则之后，80% 测试集已有历史暴露，不能作为独立冻结集成绩。LLM 边界复核指标另列，当前未运行。

为进行真正未用于既往调规则的新批次测试，运行 `python scripts/text_id_fresh_holdout.py prepare` 先冻结 100 条新样本及精确 20/80 划分；随后依次运行 `development`、`freeze`、`test`。`freeze` 会记录规则与数据哈希，`test` 拒绝规则或数据哈希变化。新批次产物在 `合规检测/类型6-text_id整改/新批次独立评测/`，最新测试精确率 88.89%、召回率 100.00%、F1 94.12%。测试误报保留在结果中，没有据此继续调规则。

## 类型 3 硬编码凭证回归数据

运行 `python scripts/build_eval_hardcoded_cred_program_code.py` 可从原始 `program_code.jsonl` 生成 290 条类型 3 回归数据和最新指标 JSON，产物位于 `合规检测/类型3-hardcoded_cred整改/`。新增样本均为合成值；脚本仅记录指标、样本 ID 与哈希，不在指标文件中输出凭证明文。该评测是本轮规则开发回归，不代表独立冻结集成绩。OutputGate 标注仅保留原本属于输出阶段的样本，类型 3 的生产 Gate 范围仍按当前配置执行。

<a href="https://trendshift.io/repositories/14699" target="_blank"><img src="https://trendshift.io/api/badge/repositories/14699" alt="bytedance%2Fdeer-flow | Trendshift" style="width: 250px; height: 55px;" width="250" height="55"/></a>
UrbanBrain 是面向城市治理、城市分析与行业场景协同的城市超脑智能体平台。它在多智能体、长期记忆、沙箱执行与可扩展技能体系之上，组织网络流量、程序片段、时空轨迹、视频监控、遥感等场景能力，提供统一的分析、编排与交互入口。

https://github.com/user-attachments/assets/a8bcadc4-e040-4cf2-8fda-dd768b999c18

> [!NOTE]
> 当前仓库已适配为 **UrbanBrain 城市超脑**。底层仍沿用 DeerFlow 2.0 的 agent harness 架构，但对外产品定位、场景技能和系统提示词均以城市超脑为主。

## 项目定位

UrbanBrain 聚焦以下能力建设：

- 城市场景智能路由与技能编排
- 多源数据分析与证据聚合
- 城市业务技能的统一输入输出规范
- 面向城市超脑应用的前后端智能体底座

当前系统已扩展或接入的典型场景包括：

- 网络流量分析
- 程序片段与代码合规分析
- 时空轨迹分析
- 多技能统一调用与结果聚合
- 场景过滤与 Reranker 精排

当前部署保持外部SkillRouter关闭，使用十类业务场景过滤技能。普通业务请求通常由
Qwen3.6-35B-A3B进行一次结构化语义识别，同时输出任务、场景、参数和规划；十类场景
均参与判断，不再通过关键词硬裁剪候选。信息不足时具体澄清，多轮对话更新本轮计算、
工具和交付要求。意图识别关闭思考，业务按模式控制思考，子任务继承该设置。

识别结果出现“需要计算但禁止工具”的字段冲突时，单次纠错会明确反馈冲突原因，区分禁止联网/安装与禁止全部工具；仍遵守用户禁令，不自动修改工具权限，重试后无效则明确失败。验证范围见[识别纠错优化记录](docs/releases/20261125-street-workflow.md)。


意图识别的思考开关与流程耗时可通过独立脚本`scripts/eval_intent_thinking_latency.py`补测，使用冻结合成问题并保存脱敏计时。脚本会调用已配置的模型服务，需旧版代码备份，不切换网站配置或执行业务工具。

配置示例仅启用Qwen3.6-35B-A3B，使用环境变量QWEN_BASE_URL和QWEN_API_KEY，
不包含真实凭证。最新24轮核心任务回归符合预期，仍有3处扩展说明偏差。
详见[优化汇总](docs/history/optimization-summary-20261028.md)和
[本次提交说明及复现方法](docs/releases/20261028-intent-full-flow.md)。

---

## Table of Contents

- [UrbanBrain 城市超脑](#urbanbrain-城市超脑)
  - [项目定位](#项目定位)
  - [Table of Contents](#table-of-contents)
  - [Quick Start](#quick-start)
    - [Configuration](#configuration)
    - [Running the Application](#running-the-application)
      - [Option 1: Docker (Recommended)](#option-1-docker-recommended)
      - [Option 2: Local Development](#option-2-local-development)
    - [Advanced](#advanced)
      - [Sandbox Mode](#sandbox-mode)
      - [MCP Server](#mcp-server)
      - [IM Channels](#im-channels)
  - [From Agent Harness to UrbanBrain](#from-agent-harness-to-urbanbrain)
  - [Core Features](#core-features)
    - [Skills \& Tools](#skills--tools)
      - [Claude Code Integration](#claude-code-integration)
    - [Sub-Agents](#sub-agents)
    - [Sandbox \& File System](#sandbox--file-system)
    - [Context Engineering](#context-engineering)
    - [Long-Term Memory](#long-term-memory)
    - [Compliance Violation Detection](#compliance-violation-detection)
  - [Recommended Models](#recommended-models)
  - [Embedded Python Client](#embedded-python-client)
  - [Documentation](#documentation)
  - [Contributing](#contributing)
  - [License](#license)
  - [Acknowledgments](#acknowledgments)
    - [Key Contributors](#key-contributors)
  - [Star History](#star-history)

## Quick Start

### Configuration

1. **Clone the repository**

   ```bash
   git clone https://github.com/bytedance/deer-flow.git
   cd deer-flow
   ```

2. **Generate local configuration files**

   From the project root directory (`deer-flow/`), run:

   ```bash
   make config
   ```

   This command creates local configuration files based on the provided example templates.

3. **Configure your preferred model(s)**

   Edit `config.yaml` and define at least one model:

   ```yaml
   models:
     - name: gpt-4                       # Internal identifier
       display_name: GPT-4               # Human-readable name
       use: langchain_openai:ChatOpenAI  # LangChain class path
       model: gpt-4                      # Model identifier for API
       api_key: $OPENAI_API_KEY          # API key (recommended: use env var)
       max_tokens: 4096                  # Maximum tokens per request
       temperature: 0.7                  # Sampling temperature

     - name: openrouter-gemini-2.5-flash
       display_name: Gemini 2.5 Flash (OpenRouter)
       use: langchain_openai:ChatOpenAI
       model: google/gemini-2.5-flash-preview
       api_key: $OPENAI_API_KEY          # OpenRouter still uses the OpenAI-compatible field name here
       base_url: https://openrouter.ai/api/v1
   ```

   OpenRouter and similar OpenAI-compatible gateways should be configured with `langchain_openai:ChatOpenAI` plus `base_url`. If you prefer a provider-specific environment variable name, point `api_key` at that variable explicitly (for example `api_key: $OPENROUTER_API_KEY`).

4. **Set API keys for your configured model(s)**

   Choose one of the following methods:

- Option A: Edit the `.env` file in the project root (Recommended)


   ```bash
   TAVILY_API_KEY=your-tavily-api-key
   OPENAI_API_KEY=your-openai-api-key
   # OpenRouter also uses OPENAI_API_KEY when your config uses langchain_openai:ChatOpenAI + base_url.
   # Add other provider keys as needed
   INFOQUEST_API_KEY=your-infoquest-api-key
   ```

- Option B: Export environment variables in your shell

   ```bash
   export OPENAI_API_KEY=your-openai-api-key
   ```

- Option C: Edit `config.yaml` directly (Not recommended for production)

   ```yaml
   models:
     - name: gpt-4
       api_key: your-actual-api-key-here  # Replace placeholder
   ```

### Running the Application

#### Option 1: Docker (Recommended)

**Development** (hot-reload, source mounts):

```bash
make docker-init    # Pull sandbox image (only once or when image updates)
make docker-start   # Start services (auto-detects sandbox mode from config.yaml)
```

`make docker-start` starts `provisioner` only when `config.yaml` uses provisioner mode (`sandbox.use: deerflow.community.aio_sandbox:AioSandboxProvider` with `provisioner_url`).

**Production** (builds images locally, mounts runtime config and data):

```bash
make up     # Build images and start all production services
make down   # Stop and remove containers
```

> [!NOTE]
> The LangGraph agent server currently runs via `langgraph dev` (the open-source CLI server).

Access: http://localhost:2026

See [CONTRIBUTING.md](CONTRIBUTING.md) for detailed Docker development guide.

#### Option 2: Local Development

If you prefer running services locally:

Prerequisite: complete the "Configuration" steps above first (`make config` and model API keys). `make dev` requires a valid configuration file (defaults to `config.yaml` in the project root; can be overridden via `DEER_FLOW_CONFIG_PATH`).

1. **Check prerequisites**:
   ```bash
   make check  # Verifies Node.js 22+, pnpm, uv, nginx
   ```

2. **Install dependencies**:
   ```bash
   make install  # Install backend + frontend dependencies
   ```

3. **Build the sandbox image**:
   ```bash
  make sandbox-build
   ```

  This builds the sandbox image used by AIO sandbox mode and includes tshark + zeek.

4. **Start services**:
   ```bash
   make dev
   ```

5. **Access**: http://localhost:2026

### 轻量多会话并发

网页和手机端继续使用原有会话/任务接口。启动入口默认显式配置两个图任务并行，其他任务进入原有队列；运行中与排队任务合计默认最多10个，满载返回429及稍后重试提示。网页显示当前任务实际的排队/处理状态。

`DEER_FLOW_GRAPH_JOBS`控制同时执行数（默认2），`DEER_FLOW_MAX_INFLIGHT_RUNS`控制运行加排队总数（默认10）；调大前需验证模型与沙箱资源。现已支持以服务端验证的 IAM 身份类别和授权任务类别施加可配置的逐用户并发上限；这不替代账号认证或数据权限隔离，需配置 IAM 与签名密钥后启用，详见[多用户并发说明](docs/history/multi-user-concurrency-20261029.md)。原有实现范围及两台电脑演示步骤见[并发实现记录](docs/history/concurrency-implementation-20261029.md)。

用户权限改进已加入统一 API 认证、组织与用户归属检查、会话及数据源 SQLite 持久化、记忆全链路隔离，以及上传并发回滚保护。IAM 模式的新任务必须经已认证 Gateway 创建；独立网页直接创建原生任务的流程仍需接入，当前可使用 OneCity 入口。数据中心需显式操作权限，共享平台管理需 `platform:admin`。部署、旧数据迁移和隔离验证见[用户权限与并发改进记录](docs/history/user-access-and-concurrency-20261112.md)。

多用户权限和并发的前端演示视频及可复现步骤见[录制说明](docs/project-materials/user-access-concurrency-demo.md)。视频使用独立测试身份和确定性CSV图，不连接生产IAM登录或调用模型。

OneCity 跨平台适配已加入有效账号和工作区校验、本人会话与文件授权、账号切换缓存隔离、令牌退出撤销及角色写入限制。SSE 展示真实提交、排队和执行状态，并保留限额错误。真实 HTTP 双向 IAM 与确定性 CSV 并发验证可运行 `scripts/verify_onecity_multiuser.py`；生产采用独立内网后端，部署和回退见[专用服务说明](docs/operations/onecity-private-multiuser-deployment.md)。

OneCityAgent 可通过[专用多用户服务部署脚本](docs/operations/onecity-private-multiuser-deployment.md)准备独立 Gateway、LangGraph 和数据目录；`prepare` 仅读取现网配置并生成私有部署包，实际启动及 OneCity 流量切换分别执行，不覆盖已有 3328 服务。

可在根目录`.env`设置上述两个参数；`make docker-start`会读取，已导出的同名环境变量优先。更改执行数或总量后，需在现有任务结束时重新创建图服务容器，普通`restart`不会更新容器的命令和环境。真实三会话验证脚本支持`--expected-jobs 3`检查三个任务同时执行，默认仍验证两个执行、第三个等待。


10月29日进一步将本地执行数设为3，三个真实业务任务同时执行的复测结果见本地三任务并行测试报告。这是本地部署覆盖值，未配置时的源码默认值仍为2。

已补做三会话真实模型、工具和沙箱验证：两个任务重叠执行，第三个等待后自动开始；三个同名CSV输入各自得到正确回答和下载件，同会话解释追问也通过。该结果仅覆盖本次小型道路CSV样例。

文件交付阶段只展示下载卡片，分析正文统一展示后续正式答复，避免工具调用时附带的分析文字与最终答案重复。[显示修复记录](docs/history/duplicate-answer-display-fix-20261029.md)

工具调用会结合本轮实际返回结果检查重复：读取或轮询结果发生变化时可继续，同样参数反复返回相同结果时会提示复用已有信息，并保留无进展循环的终止上限。文本数据读取明确标识完整文件、部分预览及文件末尾。文件核验交付完成后，重复展示会转入最终答复；合法的 JSON 编码路径数组仍须经过原有路径、文件和合规校验。

### Advanced
#### Sandbox Mode

UrbanBrain supports multiple sandbox execution modes:
- **Local Execution** (runs sandbox code directly on the host machine)
- **Docker Execution** (runs sandbox code in isolated Docker containers)
- **Docker Execution with Kubernetes** (runs sandbox code in Kubernetes pods via provisioner service)

For Docker development, service startup follows `config.yaml` sandbox mode. In Local/Docker modes, `provisioner` is not started.

If you want skills and bash tools to use tshark and zeek inside isolated containers, use AIO sandbox mode and build the custom image with `make sandbox-build`. The sandbox image is defined in `docker/sandbox/Dockerfile` and is referenced from `config.yaml`.

See the [Sandbox Configuration Guide](backend/docs/CONFIGURATION.md#sandbox) to configure your preferred mode.

#### MCP Server

UrbanBrain supports configurable MCP servers and skills to extend its capabilities.
For HTTP/SSE MCP servers, OAuth token flows are supported (`client_credentials`, `refresh_token`).
See the [MCP Server Guide](backend/docs/MCP_SERVER.md) for detailed instructions.

#### IM Channels

UrbanBrain supports receiving tasks from messaging apps. Channels auto-start when configured — no public IP required for any of them.

| Channel | Transport | Difficulty |
|---------|-----------|------------|
| Telegram | Bot API (long-polling) | Easy |
| Slack | Socket Mode | Moderate |
| Feishu / Lark | WebSocket | Moderate |

**Configuration in `config.yaml`:**

```yaml
channels:
  # LangGraph Server URL (default: http://localhost:2024)
  langgraph_url: http://localhost:2024
  # Gateway API URL (default: http://localhost:8001)
  gateway_url: http://localhost:8001

  # Optional: global session defaults for all mobile channels
  session:
    assistant_id: lead_agent
    config:
      recursion_limit: 100
    context:
      thinking_enabled: true
      is_plan_mode: false
      subagent_enabled: false

  feishu:
    enabled: true
    app_id: $FEISHU_APP_ID
    app_secret: $FEISHU_APP_SECRET

  slack:
    enabled: true
    bot_token: $SLACK_BOT_TOKEN     # xoxb-...
    app_token: $SLACK_APP_TOKEN     # xapp-... (Socket Mode)
    allowed_users: []               # empty = allow all

  telegram:
    enabled: true
    bot_token: $TELEGRAM_BOT_TOKEN
    allowed_users: []               # empty = allow all

    # Optional: per-channel / per-user session settings
    session:
      assistant_id: mobile_agent
      context:
        thinking_enabled: false
      users:
        "123456789":
          assistant_id: vip_agent
          config:
            recursion_limit: 150
          context:
            thinking_enabled: true
            subagent_enabled: true
```

Set the corresponding API keys in your `.env` file:

```bash
# Telegram
TELEGRAM_BOT_TOKEN=123456789:ABCdefGHIjklMNOpqrSTUvwxYZ

# Slack
SLACK_BOT_TOKEN=xoxb-...
SLACK_APP_TOKEN=xapp-...

# Feishu / Lark
FEISHU_APP_ID=cli_xxxx
FEISHU_APP_SECRET=your_app_secret
```

**Telegram Setup**

1. Chat with [@BotFather](https://t.me/BotFather), send `/newbot`, and copy the HTTP API token.
2. Set `TELEGRAM_BOT_TOKEN` in `.env` and enable the channel in `config.yaml`.

**Slack Setup**

1. Create a Slack App at [api.slack.com/apps](https://api.slack.com/apps) → Create New App → From scratch.
2. Under **OAuth & Permissions**, add Bot Token Scopes: `app_mentions:read`, `chat:write`, `im:history`, `im:read`, `im:write`, `files:write`.
3. Enable **Socket Mode** → generate an App-Level Token (`xapp-…`) with `connections:write` scope.
4. Under **Event Subscriptions**, subscribe to bot events: `app_mention`, `message.im`.
5. Set `SLACK_BOT_TOKEN` and `SLACK_APP_TOKEN` in `.env` and enable the channel in `config.yaml`.

**Feishu / Lark Setup**

1. Create an app on [Feishu Open Platform](https://open.feishu.cn/) → enable **Bot** capability.
2. Add permissions: `im:message`, `im:message.p2p_msg:readonly`, `im:resource`.
3. Under **Events**, subscribe to `im.message.receive_v1` and select **Long Connection** mode.
4. Copy the App ID and App Secret. Set `FEISHU_APP_ID` and `FEISHU_APP_SECRET` in `.env` and enable the channel in `config.yaml`.

**Commands**

Once a channel is connected, you can interact with UrbanBrain directly from the chat:

| Command | Description |
|---------|-------------|
| `/new` | Start a new conversation |
| `/status` | Show current thread info |
| `/models` | List available models |
| `/memory` | View memory |
| `/help` | Show help |

> Messages without a command prefix are treated as regular chat — UrbanBrain creates a thread and responds conversationally.

## From Agent Harness to UrbanBrain

UrbanBrain is built on top of a proven agent harness foundation and is further adapted for city-oriented intelligence workflows. The goal is not only to provide a generic agent runtime, but to turn that runtime into a practical urban super brain that can route scenes, invoke domain skills, aggregate evidence, and coordinate multi-source analysis.

At the infrastructure layer, the project retains the strengths of the original harness design: sandboxed execution, memory, skills, tools, sub-agent orchestration, and LangGraph-based runtime control.

At the product layer, UrbanBrain focuses on business-facing capabilities:

- scene-aware routing for city-domain requests
- unified skill input/output contracts
- structured machine-consumable results
- domain skill orchestration across network traffic, code, trajectory, and related scenarios

Use it as the runtime foundation of your city super brain, or continue extending it for your own industry workflows.

## Core Features

### Skills & Tools

Skills are what make UrbanBrain handle diverse city and industry workflows.

A standard Agent Skill is a structured capability module — a Markdown file that defines a workflow, best practices, and references to supporting resources. UrbanBrain can ship with both general-purpose and domain-specific skills. The real power is extensibility: add your own skills, replace existing ones, or combine them into compound workflows for city scenarios.

Skills are loaded progressively — only when the task needs them, not all at once. This keeps the context window lean and makes DeerFlow work well even with token-sensitive models.

When you install `.skill` archives through the Gateway, DeerFlow accepts standard optional frontmatter metadata such as `version`, `author`, and `compatibility` instead of rejecting otherwise valid external skills.

Tools follow the same philosophy. DeerFlow comes with a core toolset — web search, web fetch, file operations, bash execution — and supports custom tools via MCP servers and Python functions. Swap anything. Add anything.

Gateway-generated follow-up suggestions now normalize both plain-string model output and block/list-style rich content before parsing the JSON array response, so provider-specific content wrappers do not silently drop suggestions.

```
# Paths inside the sandbox container
/mnt/skills/public
├── research/SKILL.md
├── report-generation/SKILL.md
├── slide-creation/SKILL.md
├── web-page/SKILL.md
└── image-generation/SKILL.md

/mnt/skills/custom
└── your-custom-skill/SKILL.md      ← yours
```

#### Claude Code Integration

The `claude-to-deerflow` skill lets you interact with a running DeerFlow instance directly from [Claude Code](https://docs.anthropic.com/en/docs/claude-code). Send research tasks, check status, manage threads — all without leaving the terminal.

**Install the skill**:

```bash
npx skills add https://github.com/bytedance/deer-flow --skill claude-to-deerflow
```

Then make sure DeerFlow is running (default at `http://localhost:2026`) and use the `/claude-to-deerflow` command in Claude Code.

**What you can do**:
- Send messages to DeerFlow and get streaming responses
- Choose execution modes: flash (fast), standard, pro (planning), ultra (sub-agents)
- Check DeerFlow health, list models/skills/agents
- Manage threads and conversation history
- Upload files for analysis

**Environment variables** (optional, for custom endpoints):

```bash
DEERFLOW_URL=http://localhost:2026            # Unified proxy base URL
DEERFLOW_GATEWAY_URL=http://localhost:2026    # Gateway API
DEERFLOW_LANGGRAPH_URL=http://localhost:2026/api/langgraph  # LangGraph API
```

See [`skills/public/claude-to-deerflow/SKILL.md`](skills/public/claude-to-deerflow/SKILL.md) for the full API reference.

### Sub-Agents

Complex tasks rarely fit in a single pass. DeerFlow decomposes them.

The lead agent can spawn sub-agents on the fly — each with its own scoped context, tools, and termination conditions. Sub-agents run in parallel when possible, report back structured results, and the lead agent synthesizes everything into a coherent output.

This is how DeerFlow handles tasks that take minutes to hours: a research task might fan out into a dozen sub-agents, each exploring a different angle, then converge into a single report — or a website — or a slide deck with generated visuals. One harness, many hands.

### Sandbox & File System

DeerFlow doesn't just *talk* about doing things. It has its own computer.

Each task runs inside an isolated Docker container with a full filesystem — skills, workspace, uploads, outputs. The agent reads, writes, and edits files. It executes bash commands and codes. It views images. All sandboxed, all auditable, zero contamination between sessions.

This is the difference between a chatbot with tool access and an agent with an actual execution environment.

```
# Paths inside the sandbox container
/mnt/user-data/
├── uploads/          ← your files
├── workspace/        ← agents' working directory
└── outputs/          ← final deliverables
```

### Context Engineering

**Isolated Sub-Agent Context**: Each sub-agent runs in its own isolated context. This means that the sub-agent will not be able to see the context of the main agent or other sub-agents. This is important to ensure that the sub-agent is able to focus on the task at hand and not be distracted by the context of the main agent or other sub-agents.

**Summarization**: Within a session, DeerFlow manages context aggressively — summarizing completed sub-tasks, offloading intermediate results to the filesystem, compressing what's no longer immediately relevant. This lets it stay sharp across long, multi-step tasks without blowing the context window.

### Long-Term Memory

Most agents forget everything the moment a conversation ends. DeerFlow remembers.

Across sessions, DeerFlow builds a persistent memory of your profile, preferences, and accumulated knowledge. The more you use it, the better it knows you — your writing style, your technical stack, your recurring workflows. Memory is stored locally and stays under your control.

### Compliance Violation Detection

The local compliance demo exposes five guide-aligned test profiles rather than
an arbitrary role/scene cross product: personal self-check (`self_use`), same
organisation processing (`internal_org`), authorised cross-organisation
collaboration (`cross_org`), public release (`public_release`), and anonymised
research (`research_anon`). Selecting a profile atomically binds its identity,
role, organisation and scene. The backend validates that binding again and
falls back to `_unknown` for a mismatched or tampered context. These profiles
exercise the 7.23 policy matrix; they remain test fixtures and do not replace a
real IAM integration.

City governance data carries real compliance risk — surveillance camera metadata, trajectory
records, telecom identifiers. DeerFlow inspects it at three points in the agent loop, using
one engine, one detector set and one disposition matrix.

The lightweight type-1/type-2 rule plugins also inspect structured text that
arrives at InputGate without prior JSON parsing. Quoted JSON/YAML telecom
identifiers, nested latitude/longitude objects, and GeoJSON coordinate arrays
are supported. Precise telecom coordinates require an object-and-time binding;
placeholder identifiers and coarse coordinates remain negative cases.
For public-release outputs, type-1 identifiers are masked first; if no
reliable risk location can be masked, the disposition executor falls back to
the standard refusal response.

**Three gates**

| Gate | When | What it inspects |
|------|------|------------------|
| **InputGate** | before the agent acts | the user query and uploaded files |
| **ContextGate** | after retrieval, before the LLM sees it | tool/skill results |
| **OutputGate** | after generation | the model's answer |

An InputGate refusal is returned as a durable assistant message carrying the
same `response_metadata.compliance` disposition contract used by OutputGate.
The web UI therefore renders the structured compliance notice immediately and
continues to render it after a page refresh; the blocked input never reaches the
model and has no transient exposure window.

**Identification and disposition are decoupled.** Detectors only report *what was hit, where,
how confident, on what basis*. What happens next comes from a `violation × scene` matrix stored
as YAML, transcribed verbatim from the annotation guide rather than hard-coded.

**The output gate streams and retracts rather than buffering.** Answers stream token by token
exactly as before; when a violation lands, a `compliance_retract` event clears it from the screen
and the message is rewritten so the checkpoint never holds the original. This is after-the-fact
recovery, not prevention — there is a visible window between a violating token being rendered and
the retraction arriving, tunable via `incremental_scan.interval_chars`.

The mobile adapter accepts `compliance_identity`, `compliance_context`, and
`compliance_request` compatibility fields. It treats caller-supplied identity
and request data as hints. A configured server-side IAM provider authenticates
the caller, checks the requested operation against authoritative resource
ownership/classification, and builds the trusted contract written into graph
state. The runtime identity is forwarded through LangGraph `run_context`.
The checked-in OneCityAgent adapter uses
`MOBILE_IAM_PROVIDER=app.gateway.onecity_iam:OneCityIAMProvider`,
`MOBILE_IAM_ENDPOINT=http://<onecity-internal-host>:<A2A_COORDINATOR_PORT>/internal/deerflow/iam`, and
`MOBILE_IAM_REQUIRED=true`. OneCityAgent validates its login token and confirms
that the caller owns the requested dialog before DeerFlow accepts a run, upload,
or artifact request. User and role fields in the request body are hints only.
The endpoint must reach the Coordinator's internal listener; the IAM bridge is
not exposed through the public Nginx routes.
Configure `DEER_FLOW_ADMISSION_SIGNING_KEY` with the same random secret in the
Gateway and LangGraph services to enable signed per-user and per-task queue
limits. The [OneCity/IAM contract](docs/compliance/onecity_deerflow_compliance_contract.md)
documents the bridge and deployment settings.

IAM identity classes use the compliance profiles already defined by the
project: `ordinary_user`, `internal_operator`, `cross_org_operator`, `publisher`,
and `researcher`. The policy scene is still derived from the verified
permission decision, operation, audience, resource ownership, classification,
and anonymization status. Missing or invalid authorization data resolves to the
existing `_unknown` policy column.
InputGate, ContextGate, and OutputGate determinations use one mobile contract:
`gate`, `scene`, `violation_types`, `actions`, `audit_ref`, `basis`, and
`final_disposition`. SSE clients receive each new determination as a
`compliance` event and receive the complete snapshot in
`done.compliance_results`; JSON clients receive the same top-level snapshot.
For OneCityAgent UI compatibility, each live `compliance` event also carries a
`compliance_result` mirror of those canonical top-level fields. The final
`done.compliance_results` list remains canonical and does not contain the
transport-only wrapper.
The adapter also converts `compliance_retract` into one ordered `反馈智能体`
segment containing only the safe replacement/refusal and suppresses the
rewritten final answer to avoid duplicates. The normalized
`final_disposition` is derived from policy `actions`, not from the stream's
retract transport marker: an allowed result may use replacement semantics to
append a compliance notice without becoming a refusal. See the
[mobile test plan](docs/testing/mobile-platform-compliance-test-plan.md) and the
[manual-UI real SSE record](docs/testing/mobile-platform-manual-ui-sse-record-20260916.md).

**Detectors are pluggable and isolated.** A detector declares its capabilities in its own
`manifest.yaml` and implements a single protocol. It can run in-process, as a subprocess, or as an
HTTP service — the engine cannot tell the difference, so heavy dependencies never enter the main
virtualenv. One detector failing, timing out or returning nonsense affects only itself.

Ten violation types are supported by the matrix. The shipped `model_tfidf_knn` detector covers
three of them (video surveillance metadata, model-output re-identification risk, and city
governance domain-specific sensitive information) at `accuracy=0.9821` / `macro_f1=0.9859`, using
nothing but the Python standard library.

Disabled by default. Enable under `compliance` in `config.yaml`, see the
[detector integration guide](docs/compliance/compliance-detector-integration-guide.md) to add your own, and
[the end-to-end verification guide](docs/compliance/compliance-e2e-verification.md) to try it against a
running instance.

## Recommended Models

DeerFlow is model-agnostic — it works with any LLM that implements the OpenAI-compatible API. That said, it performs best with models that support:

- **Long context windows** (100k+ tokens) for deep research and multi-step tasks
- **Reasoning capabilities** for adaptive planning and complex decomposition
- **Multimodal inputs** for image understanding and video comprehension
- **Strong tool-use** for reliable function calling and structured outputs

## Embedded Python Client

DeerFlow can be used as an embedded Python library without running the full HTTP services. The `DeerFlowClient` provides direct in-process access to all agent and Gateway capabilities, returning the same response schemas as the HTTP Gateway API:

```python
from deerflow.client import DeerFlowClient

client = DeerFlowClient()

# Chat
response = client.chat("Analyze this paper for me", thread_id="my-thread")

# Streaming (LangGraph SSE protocol: values, messages-tuple, end)
for event in client.stream("hello"):
    if event.type == "messages-tuple" and event.data.get("type") == "ai":
        print(event.data["content"])

# Configuration & management — returns Gateway-aligned dicts
models = client.list_models()        # {"models": [...]}
skills = client.list_skills()        # {"skills": [...]}
client.update_skill("web-search", enabled=True)
client.upload_files("thread-1", ["./report.pdf"])  # {"success": True, "files": [...]}
```

All dict-returning methods are validated against Gateway Pydantic response models in CI (`TestGatewayConformance`), ensuring the embedded client stays in sync with the HTTP API schemas. See `backend/packages/harness/deerflow/client.py` for full API documentation.

## Documentation

- [Contributing Guide](CONTRIBUTING.md) - Development environment setup and workflow
- [Configuration Guide](backend/docs/CONFIGURATION.md) - Setup and configuration instructions
- [Architecture Overview](backend/CLAUDE.md) - Technical architecture details
- [Backend Architecture](backend/README.md) - Backend architecture and API reference
- [Compliance Detector Integration Guide](docs/compliance/compliance-detector-integration-guide.md) - How to add a compliance detector
- [Compliance Detection Implementation Plan](docs/compliance/compliance-detection-implementation-plan.md) - Design rationale and phased plan
- [Compliance Detection Decision Log](docs/compliance/compliance-detection-decisions.md) - Implementation decisions and open blockers
- [Compliance E2E Verification](docs/compliance/compliance-e2e-verification.md) - Running, verifying and rolling back compliance detection on a live instance

## Contributing

We welcome contributions! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, workflow, and guidelines.

Regression coverage includes Docker sandbox mode detection and provisioner kubeconfig-path handling tests in `backend/tests/`.

## License

This project is open source and available under the [MIT License](./LICENSE).

## Acknowledgments

DeerFlow is built upon the incredible work of the open-source community. We are deeply grateful to all the projects and contributors whose efforts have made DeerFlow possible. Truly, we stand on the shoulders of giants.

We would like to extend our sincere appreciation to the following projects for their invaluable contributions:

- **[LangChain](https://github.com/langchain-ai/langchain)**: Their exceptional framework powers our LLM interactions and chains, enabling seamless integration and functionality.
- **[LangGraph](https://github.com/langchain-ai/langgraph)**: Their innovative approach to multi-agent orchestration has been instrumental in enabling DeerFlow's sophisticated workflows.

These projects exemplify the transformative power of open-source collaboration, and we are proud to build upon their foundations.

### Key Contributors

A heartfelt thank you goes out to the core authors of `DeerFlow`, whose vision, passion, and dedication have brought this project to life:

- **[Daniel Walnut](https://github.com/hetaoBackend/)**
- **[Henry Li](https://github.com/magiccube/)**

Your unwavering commitment and expertise have been the driving force behind DeerFlow's success. We are honored to have you at the helm of this journey.

## Star History

[![Star History Chart](https://api.star-history.com/svg?repos=bytedance/deer-flow&type=Date)](https://star-history.com/#bytedance/deer-flow&Date)

### 场景服务修复（2026-10-28）

绿地评估按真实分辨率和边界有效像元计算；视频缺少拍摄时间时使用相对时间，逐帧检测需设置 `every_frame=true`。工具会导出完整计数和检测框CSV，20帧预览不代表只处理了20帧。街景技能使用 `/mnt/skills/custom/street_view_image/location-matcher` 和 `/opt/rs-venv/bin/python`，嵌入地址可用 `STREETMODEL_BASE_URL` 配置；服务故障会明确返回连接错误。发布范围与运行限制见 [版本说明](docs/history/release-concurrency-20261029.md)。

## Type 7 confidential rule regression

Run `scripts/build_eval_confidential.py --evaluate dev` to check the 20% rule-development partition, then `--evaluate test` once the rule is fixed. The source-preserving corpus and the latest rule-only predictions/metrics are in `合规检测/类型7-confidential整改/`. Confidential LLM boundary review is disabled unless both `COMPLIANCE_CONFIDENTIAL_MODEL_NAME` and `COMPLIANCE_CONFIDENTIAL_MODEL_VERSION` are configured; the rule-only evaluation does not use an LLM.

### 本地街景嵌入服务

可按原模型名称和HTTP接口部署本地图片/文本嵌入及重排序服务，支持CUDA推理、内联图片和独立启停。运行 `bash services/streetmodel/setup.sh` 安装，再运行 `python scripts/streetmodel_service.py start`。具体配置与既有向量兼容限制见 [服务说明](services/streetmodel/README.md)。

2026-11-25已替换为真实Photon地址查询，支持WGS84和显式失败；候选图片导出至会话outputs，审阅后生成`evidence.json`并交付。街景执行检查要求查看候选、交付证据并使用真实文件名，前端将会话文件链接转换为下载接口。本地图 `datasets/street/streetview_meta`可作为NAS缺图时的来源。Photon公共服务适合低频查询，可通过`STREET_GEOCODING_BASE_URL`切换服务；返回地址表示附近地图对象。修复与验证见[街景流程修复记录](docs/releases/20261125-street-workflow.md)。
