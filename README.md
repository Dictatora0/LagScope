# LagScope · Kafka 消费积压根因分析平台

LagScope 是一个个人后端项目。它将 Alertmanager 告警、PostgreSQL 任务队列、消息链路取证与受限 Agent 串成一次可重放的调查。每条结论都能追到这次任务实际读过的证据。技术栈包括 Python、FastAPI、PostgreSQL、Kafka 和 OpenTelemetry。

**消费者在线，生产速率稳定，积压一直上涨。先查数据库，还是先查连接池？** 三次真实采集有相同的七点积压曲线，答案却不同。调查从 Alertmanager 进入 LagScope，沿一条 Kafka 消息找到消费尝试、库存 HTTP、获取连接和执行 SQL 的时间，再核验等待证据。

|同一告警下的三种结果|关键证据|值班动作|
|---|---|---|
|[行锁等待](experiments/results/captures/run-00/job.json)|消费 351 ms，SQL 299 ms，等待后端与阻塞者匹配|查阻塞事务及持锁区间|
|[连接池耗尽](experiments/results/captures/run-01/job.json)|连接获取约 295 ms，SQL 约 1 ms，池满且有排队|查连接持有时间与归还路径|
|[同期异常无关](experiments/results/captures/run-02/job.json)|被阻塞请求属于其他 Trace，目标库存调用很快|只确认消费变慢，查其他依赖和处理代码|

**默认使用自适应规则树。** 12 次独立真实注入中，8 次有可确认的库存等待，4 次只有其他请求受阻。另在实验室合成封存集的 6 个可判定单因中，规则树命中 6 个，真实模型自主取证命中 3 个。两类数据分开统计。下面给出复现、失败轨迹和适用边界。

[快速开始](#start) · [接入与查询](#api) · [架构与并发](#design) · [真实故障](#captures) · [模型对照](#model) · [压测与可靠性](#load) · [验收和证据](#evidence) · [来源](#sources) · [面试附录](#interview)

<a id="start"></a>

## 快速开始

在 LagScope 根目录以普通用户运行。需要 Python 3.12、uv、make 和 PostgreSQL 14 或更高版本的命令行工具。确保 initdb、pg_ctl 和 pg_isready 在 PATH 上。首次安装用 Poetry 1.8.5 导出锁定依赖并在项目内创建专用虚拟环境。已有环境可直接从第二行开始。

```bash
rtk make setup
rtk .rca/venv/bin/lagscope --version
rtk make demo
rtk make trace
rtk make audit
```

演示创建私有 PostgreSQL 和独立 schema，按顺序执行告警入队、等观测、Worker 领取、子进程诊断、发布和 CLI 查询。replay 固定先前快照，latest 读取解除后的观测。退出自动清理。每次运行重新生成任务和证据 ID，归档只需在对应的 job.json 内按其自身 ID 核对。

### 项目结构

|目录|职责|
|---|---|
|[lagscope](lagscope/)|安装包与服务入口。包含接入、任务状态机、证据、诊断、报告、数据库迁移和只读页面。|
|[tests](tests/)|业务测试、跨入口集成测试与故障回归。|
|[experiments](experiments/)|隔离实验控制器、合成样本、独立评分器和正式采集记录。服务不导入实验代码。|
|[vendor](vendor/)|保留 Apache-2.0 署名的工具调用引擎、告警数据源与上游兼容测试。|

开发命令见 `rtk make help`。在虚拟环境内可直接运行 `lagscope`，从源码目录也可运行 `rtk .rca/venv/bin/python -m lagscope --help`。安装包提供独立命令，默认安装 PostgreSQL 驱动。运行演示和测试无需模型、API 密钥或外部告警源。

### 按目标选择入口

|目标|命令|范围|
|---|---|---|
|完整回归|`rtk make verify`|业务与集成测试、上游选测、证据审计|
|三例演示|`rtk make demo`|临时数据库与真实采集回放|
|指定轨迹|`rtk make trace SAMPLE=2a679106`|对照双等待样本的五种策略|
|故障恢复|`rtk make test-fault`|独立 API、两个 Worker、进程终止、超时、限流与取消|
|专项测试|`rtk make test-rca`|隔离数据库、证据复核和故障反例|
|离线对照|`rtk make eval-rca`|12 个录制样本、开发集和测试集，D/E 用契约替身|
|只读审计|`rtk make audit`|重算配对、引用、费用、服务记录及文件摘要|
|安装包验证|`rtk make wheel`|临时环境构建并安装，运行原生拉取与三例回放|
|服务压测|`rtk make stress-rca`|本机 HTTP、PostgreSQL 和独立 Worker|
|检查清理|`rtk make down-rca`|只检查演示集群是否残留，不关闭其他任务|

`experiments/results/` 是唯一的正式记录目录。复跑写到 `.rca/runs/`，各次 RCA 实验使用独立目录，普通回放不会覆盖验收证据。故障控制器在 [lab](experiments/lab/)，配对评测器在 [bench/rca](experiments/bench/rca/)。

<a id="api"></a>

## 接入与查询

在根目录逐条运行。用返回的 job_id 替换 JOB_ID。若已有旧任务，`--once` 会领取最早到期的可用任务。重复发送同一告警只会增加投递计数。

```bash
rtk make db-up
rtk .rca/venv/bin/lagscope import lagscope/examples/observations.json
rtk .rca/venv/bin/lagscope pull --file lagscope/examples/alertmanager.json
rtk .rca/venv/bin/lagscope worker --once --policy tree
rtk .rca/venv/bin/lagscope list
rtk .rca/venv/bin/lagscope show JOB_ID --summary
```

`lagscope pull` 接受本地 JSON 数组或通过 `--url` 指定的已授权 Alertmanager。使用 `--filter` 限定远端标签，`--alertname` 匹配告警 ID，`-n` 限制返回量，`--output` 保存入队回执。Basic Auth 从 `LAGSCOPE_ALERT_USER` 和 `LAGSCOPE_ALERT_PASSWORD` 读取。仅适用于带 env、group、alertname 标签的消费告警，最多 200 条。API 拉取的 active 与 webhook 的 firing 共享事件键，仅收到明确的 resolved 才认定恢复。不会根据拉取结果缺失推断恢复。示例列表和 webhook 信封是两种不同格式。用真实行锁录制生成一份可持续查询的报告时，可在启动项目数据库后执行以下命令。

```bash
rtk .rca/venv/bin/lagscope import experiments/results/captures/run-00/snapshot.json
rtk .rca/venv/bin/lagscope submit experiments/results/captures/run-00/alert.json
rtk .rca/venv/bin/lagscope worker --once --policy tree
rtk .rca/venv/bin/lagscope show JOB_ID --summary
```

`lagscope restart INCIDENT_ID` 选最新匹配快照，附加 `--replay` 可复用上次调查固定的快照。活动任务可用 `lagscope cancel JOB_ID` 取消。快照必须匹配环境、消费组、覆盖时间和决策时刻，缺少必要观测则报告证据不足。当前 CLI Worker 默认 tree，可选 fixed、dynamic（离线契约）和兼容策略 hybrid、rules、agent。无消息字段的旧快照在 tree 下使用旧 hybrid 离线兼容路径。真实模型仅由实验室评测脚本启动。

数据库保存在 `.rca/db/data`，使用权限 0700 的 `.rca/db` 中的 Unix socket，不监听 TCP。`make db-up` 同时执行迁移。跨工作目录使用同一库时需设置 `LAGSCOPE_DB_DIR` 为 socket 目录绝对路径，并保持 `RCA_SCHEMA` 一致。停止常驻服务和 Worker 后运行 `rtk make down`，保留已有数据。

### HTTP 服务和只读事故页

运行 `rtk make api`，另开终端运行 `rtk make worker`。需要单独填充持久示例时，可先执行 `rtk make demo-db`。访问[只读事故页](http://127.0.0.1:8741/api/incident/ui)，通过证据 ID 核对原始读数与时间戳。开发服务只绑定本机回环地址。服务入口为 `lagscope.server:app`。根路径 `/healthz` 可检查进程存活。配置 `LAGSCOPE_API_KEY` 后，查询、写入、监控和界面请求均需携带 `X-API-Key` 或 Bearer 凭据。浏览器直接访问不会自动带入请求头。以下示例适用于本机未设置密钥的开发服务。

```bash
rtk .rca/venv/bin/lagscope import experiments/bench/recorded/test.jsonl
rtk curl -sS http://127.0.0.1:8741/api/incident/incidents
rtk curl -sS -H 'Content-Type: application/json' --data-binary @lagscope/examples/alerts.json http://127.0.0.1:8741/api/incident/alerts
```

下表路径都相对于 `/api/incident`。

|操作|路径|说明|
|---|---|---|
|POST|/alerts|最多 200 个 firing 或 resolved，成功返回 202，包含两个 ID 与事件键|
|GET|/incidents、/incidents/{id}|offset 默认 0，limit 默认 20，最高 100|
|POST|/incidents/{id}/investigations|默认 mode=latest，mode=replay 复用上次调查固定的快照，无可复用快照返回 422，活动中返回 409|
|GET|/ui、/ui/incidents/{id}、/ui/investigations/{id}|事故列表、最新调查、指定代次的只读视图|
|GET|/readyz、/metrics|数据库就绪检查与 Prometheus 文本指标|
|GET|/investigations/{id}|状态、版本、排队时间、尝试列表、最新尝试证据、报告|
|GET|/investigations/{id}/evidence/{ref}|按调查限定证据，找不到返回 404|
|POST|/investigations/{id}/cancel|只允许从非终态取消，终态冲突返回 409|

队列最多 256 个活动任务，最多 4 个有效租约。新增任务触顶返回 429，数据库暂不可用返回 503，均带 Retry-After。批次未成功时整批重投。输入无效返回 422，避免在错误响应中回显用户内容。

<a id="design"></a>

## 架构与并发

[lagscope pull](lagscope/cli.py) 通过 [AlertManagerSource.fetch_alerts](vendor/holmes/plugins/sources/prometheus/plugin.py) 读取结构化告警，保留 fingerprint 和生命周期时间。命令行拉取和 HTTP 推送共用 Webhook 校验、幂等键与事务。接入阶段不构造通用 Agent，也不发现外部工具。

[HTTP 服务](lagscope/server.py) 只暴露存活探针和 `/api/incident` 业务接口，在应用启动和退出时管理连接池。值班时先查 `GET /api/incident/incidents/{id}` 看通知和调查次数，再查 `GET /api/incident/investigations/{id}` 看尝试时间线、证据与报告。历史尝试可用各自的 evidence_ids 点查，不能把旧证据当成新结论的依据。

```mermaid
sequenceDiagram
    participant A as Alertmanager
    participant CLI as lagscope pull
    participant API as lagscope.server
    participant DB as PostgreSQL
    participant W as lagscope worker
    participant H as ToolCallingLLM
    alt CLI 拉取
        CLI->>A: 读取告警与原过滤条件
        A-->>CLI: active
        CLI->>DB: Store.receive 写事故、事件、首个任务
        DB-->>CLI: 提交后输出 JSON 回执
    else webhook 推送
        A->>API: POST /api/incident/alerts
        API->>DB: 同一 Store.receive 事务
        DB-->>API: COMMIT
        API-->>A: 202 + incident_id + job_id
    end
    W->>DB: SKIP LOCKED 领取并提交
    W->>W: 独立进程核验时间窗，按需补查
    opt 需要补充取证或使用完整 Agent 策略
    W->>H: 当前尝试的受限执行器
    loop 最多六次模型请求
        H->>H: 工具选择、并发取证、结果回填
        W->>DB: 长调用期间按秒续租
    end
    H-->>W: 结构化提议与证据
    end
    W->>DB: 受版本约束的尝试证据
    W->>W: 从快照复算提议
    W->>DB: 同事务发布报告并置为成功
```

### 事故、通知与执行尝试

聚合键包含环境、组、告警名和作用域。以来源 fingerprint 与 UTC startsAt 确定生命周期，缺 fingerprint 时回退到白名单标签，再加 firing 或 resolved 得到事件键。

[Store.receive](lagscope/store.py) 按固定顺序在事务内锁定批次涉及的聚合键。哈希碰撞只多等待，查询仍对比完整业务键摘要。生命周期匹配优先于滑窗。首次开始时间可早于事故最早时间五分钟，活动事故接受 last_at 后五分钟以内的新触发，均含端点。仍活跃的同一生命周期提醒可延长窗口。恢复先到时记录已关闭事故和取消的首次任务，后到的同次触发补历史。全部已知触发均恢复后才关闭，关闭时刻之后的独立触发新建事故。迟到事件若命中两个窗口，优先选择已经开始且开始时间最近的事故，不追溯合并已经发布的调查。没有恢复、持续长时间静默再出现全新 fingerprint 时可能分成两场。发送方需避免复用旧 startsAt。

`events.event_key`、`(cycle,status)`、`(incident_id,generation)` 唯一。接收批次全成或全败，重投只增加 deliveries。同批同键一并写入，按投递顺序返回累积计数。迟到的独立活动周期可以重开已关闭的事故，仅恢复先到造成的自动取消允许自动补上次。用户主动取消不自动恢复。迟到事件不会移动观测锚点。重查模式和回执代次见 [002.sql](lagscope/sql/002.sql) 与[乱序测试说明](tests/unit/test_postgres.py)。显式重查锁事故行，仅在上次调查终态后创建新 generation。若要按证据变化自动重查，需要额外定义新鲜度、成本和冷却期。当前选择手动控制。

把写库和推送队列拆开会出现一个成功另一个失败的窗口。当前同库事务省去双写和消息中继，代价是热点聚合键串行和空轮询。API 每进程最多 8 个池连接，Worker 按短事务建连，一个进程同时执行一个任务。不同进程共用 [queue_policy](lagscope/sql/003.sql) 的配额，接纳新任务和领取使用行独占锁，续租使用共享锁，解决并发提交导致的超额问题。[接入压测](experiments/results/regression/ingest.json)显示只有重复负载能进一步受益于批内合并。没有跨主机高可用的实测。

### 租约与唯一发布

[001.sql](lagscope/sql/001.sql) 与 [claim.sql](lagscope/sql/claim.sql) 为 PostgreSQL 14 设计。queued 或 retry 到期后转 running，也可接管到期的 running。领取短事务递增 version，创建 attempts 行，设置 holder、lease_until，令 due 等于租约截止。领取与过期清理都跳过其他事务已锁定的行。队列中等待优先级按 due 和 id 排序，被锁行不保证严格 FIFO。

- 租约默认 12 秒，端到端截止 120 秒，最多三次执行。等待子进程时每秒续租。DB 以 statement_timestamp 选取候选，clock_timestamp 判写权。所有权由任务 ID、holder、version、running、租约和截止共同约束。取消和成功竞争同一行，先提交者生效。
- 进度及证据独立提交，外键指向尝试。子进程正常返回错误时，在调度重试的同一事务内保存已有证据和实际收到的用量。强杀过程中未回传的观测不可恢复。调查详情用只读可重复读事务，防止同一响应中混合发布前后的状态。发布事务检查引用属于当前尝试，写报告后用同一个条件更新终态。过期导致回滚。reports.job_id 为主键。正在恢复的旧进程无法通过刷新当前版本重新获得资格。
- 暂时性连接错误、超时、限流和子进程异常退出退避重试。Tenacity 生成带抖动的指数等待，写回 due，释放 Worker。无效输入、权限错误与明确的 quota 耗尽直接失败。最后一次租约过期和整体截止由下一次 claim 的清扫步骤收尾。没有 Worker 在线时清扫也会暂停。
- 执行可能重复，外部调用也可能重复计费。重试从头开始。成功只说明报告已发布，insufficient 也是一种成功报告，closed_at 表示告警恢复，三者相互独立。

[单候选执行计划](experiments/results/reliability/claim-plan.json)与[积压执行计划](experiments/results/reliability/claim-backlog.json)保留真实查询计划。仅一条到期时也可能选用截止时间索引，不能把固定的索引名当成正确性条件。

### 观测与核验边界

- [事件](lagscope/events.py)只接受 OrderEventLag、环境和组，cluster 与 topic 成对出现，service 缺省或为 consumer、order-processing、order-consumer。显式服务按原值匹配，旧格式走空路由。active 与 firing 归一，恢复沿原生命周期归并。非法混合批次整体拒绝，库存告警不自行触发 Kafka 报告。[CLI](lagscope/cli.py) 与 [API](lagscope/api.py) 共用 [Store](lagscope/store.py)。
- [存储](lagscope/store.py)按时间水位和路由匹配不可变快照。[004 迁移](lagscope/sql/004.sql)保留旧行。带路由的新告警最多等待 12 秒，领取时若未就绪，把 due 推后 250 ms 并释放事务。到期仍无数据则发布缺证。首次领取固定视图，重试和 replay 不更换。latest 显式新建代次，要求沿用原健康前缀的来源、时间和计数摘要。旧报告和证据保持可查。没有后台自动重查。
- [基础判定](lagscope/diagnosis.py)按事件时间和可见时间过滤。用四点健康前缀与最新三点，窗口发生间隔时只对连续观测段求速率，起点标为上界。健康前缀由采集器指定，旧格式约定从首点起算，不能从任意历史自动学习健康状态。退出不要求 API 延迟存在。成员断流、计数回退、位点和提交计数矛盾、业务处理与耗时矛盾时降级。旧数据缺处理计数时用提交速率作代理。Prometheus 四秒抓取率保留供交叉检查，不能直接替代同边界计数。
- [受限调查](lagscope/deep.py)按时间分层抽取，消息工具返回批次键，再独立读取子跨度、池或会话。核验消息归属、消费尝试、父子关系、成功状态、可见性、等待时刻及 PID 或池占用。等待阶段至少 20 ms 且占消费时间 55%。缺 SQL 可能是采集不全，不能单凭缺失判定池耗尽。语句超时同样不能单凭 SQLSTATE 推断行锁。规则只复核策略实际引用的结果，拒绝截断、错尝试或跨范围数据。[Worker](lagscope/worker.py)在发布前再复算一次。
- 局部等待上升到组解释还要求单成员串行、持续观察、至少三条抽样、六成受影响、积压增长、业务处理落后于输入，且总体样本量与处理计数相差至多两条。用样本数除以消费总秒数估计串行能力，再只扣主导子阶段估计乐观上限。扣除的是整个阶段，可能高估可消除延迟，不能代替匹配负载实测。多成员和并行执行需额外建模。

<a id="captures"></a>

## 真实故障与恢复验证

### 在隔离环境中复现

归档故障注入的实测环境为 arm64、Python 3.12.12、PostgreSQL 14.24、Java 17、Kafka 3.9.1、Prometheus 3.5.0。安装好实验依赖后可跳过 lab-install。注入默认关闭。确认回环端口 39192 至 39195 空闲，脚本会新建数据目录、topic、消费组、私有 schema 和随机 HTTP 端口。失败显式退出并留存可用的恢复记录。

```bash
rtk make lab-install
rtk make lab-rca RCA_INJECT=1
```

对新采集运行策略评测时，将 `rtk make eval-rca RCA_CAPTURE=目录名` 中的目录名替换为采集命令输出的 `.rca/runs/` 下子目录名。默认评测只使用正式记录。

### 消费、阻塞和解除

[实验消费者](experiments/lab/chain.py)把 W3C Trace Context 放入 Kafka 消息头，消费时提取，HTTP 再注入和提取。topic、partition、offset 确定消息，delivery 识别本进程重试，order 识别业务操作。处理成功先累加 completed，再同步提交该消息的下一位点。提交等待和错误独立计数。HTTP 异常只重试同一消息，提交失败只重试提交，均最多两次，持续失败停止该消费者。进程重启后 delivery 可重置，业务幂等靠数据库唯一键。

[库存服务](experiments/lab/inventory.py)在同一事务内取得目标行锁，插入唯一预留，仅在插入成功时扣减。已处理但未提交就宕机仍可能重投。事务测试还实际触发 CHECK 失败和 HTTP 503，核对预留回滚及重试。实验控制器先确认持锁或借满两个连接，再放行目标请求。只查询目标后端和本次阻塞者，观察 pg_blocking_pids、锁事件、目标表及等待区间，或池可用数和排队数。取得正证据后再持续占用约 290 ms。无关组在另一个 trace 和 SKU 上制造真实阻塞，目标处理器在库存返回后有额外耗时。控制器知道这段延迟，诊断器看不到注入开关、恢复点和标签。

[全部 12 个样本](experiments/results/captures/)按独立注入编号，每次注入只计一次。每个阶段 3 个两秒区间。速率取边界计数差，耗时取该阶段可见已提交消息的跨度中位数。箭头表示注入到解除，最后才停止生产。详细三阶段数值见[独立核对](experiments/results/offline/recorded-labels.json)。

|运行|输入 /s|处理 /s|积压斜率 /s|关键阶段 ms|组级判断|
|---|---:|---:|---:|---|---|
|00 行锁|5.83 → 5.83|2.83 → 8.83|+3 → −3|SQL 298 → 1|支持|
|01 池占满|5.83 → 5.83|2.83 → 9|+3 → −3.17|获取 295 → 0|支持|
|02 无关|5.83 → 5.83|2.83 → 9|+3 → −3.17|处理 347 → 46|仅一级|
|03 行锁|6.83 → 6.83|2.67 → 10.83|+4.17 → −4|SQL 299 → 1|支持|
|04 池占满|6.83 → 6.83|2.83 → 10.83|+4 → −4|获取 295 → 0|支持|
|05 无关|6.83 → 6.83|2.67 → 11|+4.17 → −4.17|处理 348 → 46|仅一级|
|06 行锁|5.83 → 6|2.67 → 9|+3.17 → −3|SQL 298 → 0|支持|
|07 池占满|5.83 → 5.83|2.83 → 9|+3 → −3.17|获取 293 → 0|支持|
|08 无关|5.83 → 6|2.83 → 8.83|+3 → −2.83|处理 346 → 46|仅一级|
|09 行锁|6.67 → 6.83|2.83 → 10.83|+3.83 → −4|SQL 296 → 1|支持|
|10 池占满|6.83 → 6.67|2.83 → 10.67|+4 → −4|获取 293 → 0|支持|
|11 无关|6.83 → 6.83|2.67 → 11|+4.17 → −4.17|处理 347 → 46.5|仅一级|

前 3 例七点积压均为 0、0、0、1、6、13、19。00 的分区 1、offset 41、第 1 次消费持续 351 ms，HTTP 客户端 301 ms，SQL 299 ms。目标 PID 85063 由 85153 阻塞，事件为 transactionid。子跨度嵌套，不相加。01 的连接获取占去约 295 ms，执行 SQL 约 1 ms。02 的目标调用很快，同期锁事件来自其他请求。8 个库存等待样本各自都匹配到 16 条等待记录，核验器只抽取至多五条，不会借评分器扩充证据。毫秒取整的零值表示低于当前分辨率或同一毫秒内完成。

[样本 06 至 11](experiments/results/offline/recorded-labels.json)重新启动整个实验，六例均发布，等待匹配和拒答方向相同。12 次注入共处理 1,757 条订单，逐次核对生产、独立预留、库存差、处理、提交和分区末端。解除窗口只用于核验，未计为新样本。用同一批记录回放，C 和 B 都在可确认单因上命中 8/8，工具读取总计分别为 68 和 84 次。D/E 在真实录制上仅验证工具契约。批量提交、短暂再均衡、语句超时、复合等待、证据缺失和流量突增由合成数据或回归测试覆盖。

<a id="model"></a>

## 规则与 Agent 的配对评测

[预先记录的协议](experiments/bench/rca/protocol.txt)、[原始封存包及清单](experiments/results/model/sealed.tgz)、[生成器](experiments/bench/rca/samples.py)、[独立评分器](experiments/bench/rca/score.py)、[原始轨迹](experiments/results/model/test/rows.jsonl)、[服务端请求](experiments/results/model/test/http.log)、[重算汇总](experiments/results/audit.json)。按生成组划分，开发集 3 组 5 条，封存集 11 组 15 条。同组的行锁、池等待和反例共享一级信号。开发集未包含双等待、再均衡、批量提交等组合。输入侧改变负载、分区和同步依赖，打乱跨度返回顺序，增加无关等待和日志噪声。主调用路径仍是同一类库存依赖，不能外推到任意服务图。日志噪声没有暴露给这条只查结构化字段的模型路径。

全部组先执行相同的三项核心查询，最多补查一次。A 到此停止。B 固定继续读消息、跨度、数据库会话和池。C 只查已观察到的主导阶段，若有两种主导等待就查两种。D 使用 [Planner](lagscope/planner.py) 经 ToolCallingLLM 与 FixedToolExecutor 选择动作。E 重放 B 全部原始证据，只重新绑定尝试，按 B 计费。两种模型模式共享最终判定提示、引用映射和核验器。线上默认 worker 用 tree，fixed 与 dynamic 可显式验证流程。CLI 的 dynamic 使用确定性替身。缺少 messages 字段的旧快照兼容旧 hybrid 离线模式。

计费上限为每尝试七次实际读取，同时两次，单读一秒，超时工作真正退出才释放并发槽。模型不获得 shell、URL、SQL、任意事故 ID 或快照。参数只能引用已返回的批次，每步保存工具用途、参数、状态、结果和剩余次数，不保存私有思维链。D 最多五轮规划加一次判定，E 一次判定，单轮最多 400 输出 token、40 秒，合计 85 秒，外层子进程 95 秒，零模型重试。D/E 使用同一实验室 Qwen3.5 9B Q4_K_M、Ollama 0.21.0 和 temperature 0，详见[模型回执](experiments/results/model/test/meta.json)。

|组|一级|单因组件与机制|多因命中/提议，命中/真值|完整覆盖|全量读取|请求|输入 / 输出 token|取证 / 推理 ms|
|---|---:|---:|---|---:|---:|---:|---:|---:|
|A|15/15|0/6|0/0，0/2|0/15|45|0|无|10.9 / 0|
|B|15/15|6/6|2/2，2/2|7/15|89|0|无|17.5 / 0|
|C|15/15|6/6|2/2，2/2|7/15|76|0|无|12.6 / 0|
|D|15/15|3/6|1/1，1/2|3/15|77|54|206328 / 1284|20.8 / 49981.7|
|E|15/15|6/6|2/2，2/2|7/15|89|11|63823 / 501|17.5 / 19397.9|

B 至 E 均升级 11/15。困难子集按 A 的 slow 统一选出，11 条 7 组，一级均为 11/11。五组读取依次为 33、77、64、65、77 次，B/C/E 各完整覆盖 7/11，D 为 3/11，A 为 0。所有组在缺证或断链样本均拒绝二级 4/4，无关误连 0/1。A 只提供一级下限。零执行错误，零超时，零模型重试。多因样本仅一条。D 的严格 wrong 为 1，来自双因中仅答中一因，单独看无根据的额外确认是零。其余四组 wrong 均为零。0/0 表示没有可计的提议。

单因仅跨四个独立组。D/C 与 D/E 都是双方对 3、仅左对 0、仅右对 3、双方错 0。按组 bootstrap 2,000 次，种子 7303，联合命中差的经验 95% 区间均为 −80 至 −20 个百分点。B/E 为 6、0、0、0，区间为 0 至 0。独立组太少，重抽样结果对个别组敏感，零差区间也不证明普遍等效。

**失败发生在查询选择。** D 在封存集中十次查池、一次读完跨度就停止，没查过 sessions。7a5dfca2 的 SQL 占主导，但 D 在第六次读取查池后就停，提议两因，缺匹配会话且池样本来自其他 Trace，两因都被拒。907adbde 只查到跨度便提议行锁，缺阻塞观测。f67eba99 的池等待被证实，模型附加的行锁被拒。2a679106 的双等待被 D 降为局部池等待。7a8eda2a 中同期锁属于另一个请求，所有组均未关联。D 有 11 份、E 有 8 份提议至少一项被拒，核准结果不能当作原始模型全部答对。没有 D 独赢的单因。以后只有在新增拓扑或未知组合中存在可事前筛选的规则盲区，且新的独立测试能证明收益抵偿延迟，才考虑升级。目前只保留可选实验入口。

### 回归对照与模型边界

[一级回归集](experiments/results/regression/)单独验证早期诊断能力。按[一级评分器](experiments/bench/score.py)重算 15 个单因的组件与原因联合命中，时间窗规则 A2 为 9/15，规则补查 A3 为 12/15，完整 Agent 为 4/15，混合策略为 12/15，混合策略在 15 条上共请求模型 30 次。这里的标签、策略和主要指标与上表不同，不能直接比较百分比。

[固定查询对照](experiments/bench/rca/baseline.py)使用原冻结输入与 first_empty 标记，复用混合路由的升级条件后只查依赖和日志。结论、组件、原因、起点、缺失项、工具数、补查和新增引用数在 [30/30 条可比记录](experiments/results/regression/control.jsonl)中相同。补充工具按集合比较，历史记录无法恢复随机 ID 或核心工具的完整先后顺序。升级样本仅有一种日志与依赖组合，旧 Kafka 录制也没有触发模型升级。

[开发校准](experiments/results/model/calibration/)留存了代理环境导致的客户端初始化失败、枚举错误及缺引用，三类运行分别有 0、20、24 次请求。提示明确扁平结构和可用引用后，[开发集](experiments/results/model/dev/)使用 23 次模型请求，D 单因 1/2。冻结后只运行一次封存测试，共 65 次实际请求，低于 105 次上限。样本与模型版本见封存包内的 inputs.json 和[回执](experiments/results/model/test/meta.json)。

真实模型只在获得授权的实验室目录中运行。对外只允许发送白名单增量和可重建合成输入摘要，不能上传私有遥测、真实录制、凭据或整个仓库。重新校准要划出新的独立测试组。旧封存集只能用于回归。

### 需要再次验证真实模型时

1. 在项目根目录用 `rtk .rca/venv/bin/python -m experiments.bench.rca.pack` 生成独立目录和上传包。核对输出路径和 SHA256。包内仅包含白名单文件以及清单。
2. 在隔离 Linux 目录预置同版 vendor/holmes 运行库（放在接收目录的 holmes/ 下）、全部依赖、私有 Python 环境及可读的指定模型。通过文件通道传输并核对包摘要。先执行 `rtk python -m experiments.bench.rca.remote_run dev`，核对 finished.json、模型摘要及请求日志，再在预算内执行 test。缺少授权时只运行本地离线流程。
3. 控制器检查 GPU、重建输入、使用专用推理服务并在退出时关闭。保存结果和日志，清理本任务独占的临时模型副本。不得停止共享服务或修改服务器授权。

<a id="load"></a>

## 服务压测与可靠性

[锁交错](experiments/bench/rca/lock_order.py)用两条并发业务连接和观察连接。旧事故 I 已取消，混合批次建完新事故后暂停，持有配额行。手工重查先锁 I 再等配额。观察到等待后放行批次，使其请求 I，[旧结果](experiments/results/reliability/locks-before.json)中重查被 PostgreSQL 以 40P01 终止，批次提交。修复后重查在锁事故行前取得和批次一致的分组事务咨询锁，批次按分组排序预锁，重查先等待 advisory。[新结果](experiments/results/reliability/locks-after.json)两边提交，整批再投后事件仍为两个、任务仍为三个。这个交错的环已消除，无法保证所有 SQL 永不死锁。

**LagScope 独立服务验证**　[双 Worker 故障记录](experiments/results/integration/worker-fault.json)包含四个不同任务。人为终止持有者后，首个任务因租约过期被接管。超时和限流任务各重试一次。三个任务均由版本 2 发布，取消的任务没有报告。共 7 次执行、3 份报告、0 条跨任务引用。可用 `rtk make test-fault` 在私有数据库复现。实验使用受控延迟与错误替身，不涉及模型推理。

下列 20 次服务测量来自项目拆分前的原始采集，入口使用当时挂载事故路由的服务。当前 `make stress-rca` 使用 LagScope 独立 HTTP 服务，结果写入新的运行目录。表中的延迟和吞吐仅描述原采集环境。

[服务实验](experiments/bench/rca/load.py)用独立 uvicorn、带认证的 HTTP、真实 PostgreSQL、独立 Worker 进程。40 路提交，执行替身等待 45 ms 并运行 A3，隔离排队成本。下表列出[负载记录](experiments/results/load/)中首次测量的九个常规配置。每个文件两行，分别对应独立测量与复测，故障配置单列。接入吞吐按接受数除以投递区间，完成吞吐按报告数除以投递至排空总时长。排队从数据库建单至首次尝试，端到端从建单至终态，不含网络投递。峰值按 20 ms 采样，可能漏掉瞬时峰值。拒绝数、投递延迟、每个任务及尝试均保留。未出现被遗漏的未终态任务。

|负载 / Worker|接受 / 投递|接受 / 发布每秒|排队 P50 / P95 ms|端到端 P50 / P95 ms|队列峰值|末次投递后排空 s|
|---|---:|---:|---:|---:|---:|---:|
|热点 1|100/100|448.11 / 4.37|10.71 / 10.71|65.70 / 65.70|0|0.01|
|热点 2|100/100|415.41 / 4.09|9.82 / 9.82|91.79 / 91.79|0|<0.01|
|热点 4|100/100|776.43 / 7.57|14.10 / 14.10|64.11 / 64.11|0|<0.01|
|不同 1|100/100|659.78 / 18.50|2539 / 4898|2588 / 4954|97|5.25|
|不同 2|100/100|612.45 / 34.93|1268 / 2499|1321 / 2553|94|2.70|
|不同 4|100/100|378.76 / 59.97|675 / 1236|729 / 1294|86|1.40|
|超额 1|264/340|453.23 / 17.31|7606 / 14064|7663 / 14124|255|14.67|
|超额 2|271/340|471.85 / 35.77|3613 / 6764|3666 / 6817|254|7.00|
|超额 4|287/340|491.66 / 71.64|1800 / 3331|1851 / 3384|253|3.42|

热点每次只生成一个事件、事故、任务、尝试和报告，所以任务分位数只有一个观测。表中非热点行每项计数等于接受数。超额负载拒绝率分别为 22.35%、20.29%、15.59%，均为 HTTP 429。活动上限为 256，投递期间仍持续完成任务，故累计接受可超过 256。所有配置按数据库回查没有跨尝试引用。独立[复测](experiments/results/load/)的 100 个不同事故完成吞吐分别为 17.14、34.91、61.38 每秒。复跑期间还有其他本机验证，不能据此推导生产容量。

[故障注入](experiments/results/load/fault-2.jsonl)有四个任务、七次尝试、三份报告和一次取消，超时、限流、租约到期各一次。杀死持有者和调用取消接口使用真实进程与数据库，超时和限流是执行器注入的错误码，另有子进程硬超时测试。[旧持有者恢复](experiments/results/reliability/takeover.json)后续租、进度与发布全被拒，版本 2 唯一发布。执行可能重复，正式发布每代最多一次，不能保证外部调用恰好一次。发布回执丢失后按当前占有者和版本查证。新接口汇总同一任务全部尝试的成本，丢失用量保留未知。

<a id="evidence"></a>

## 验收和证据索引

|需要核对|证据|
|---|---|
|告警到报告|[12 份独立注入](experiments/results/captures/)中各有 alert、snapshot、job、release、recovery。前 6 份和后 6 份各覆盖两档负载。|
|等待是否足以解释积压|[逐次观测与核对](experiments/results/offline/recorded-labels.json)保留基线、故障和解除阶段的计数、耗时及关联等待数。|
|模型提议与最终结论|[封存轨迹](experiments/results/model/test/rows.jsonl)按每例 A 到 E 排列，配合[服务端计数](experiments/results/model/test/http.log)核验。|
|服务并发与故障隔离|[负载](experiments/results/load/) · [锁序与接管](experiments/results/reliability/) · [CLI 和 HTTP](experiments/results/integration/)|
|结果复核|[唯一汇总](experiments/results/audit.json) · [测试记录](experiments/results/verification.txt) · [文件摘要](experiments/results/checksums.json)|

`rtk make audit` 先校验原始上传包及其内嵌摘要，再按明确的包名映射核对核心源码、生成器、提示与评分器。原始证据和封存包保留实验时的内容与内部路径。文件摘要覆盖实验记录、基准输入与协议，源码与项目手册由本地 Git 记录。当前版本重建合成样本并复核报告，不重复发起模型请求。旧报告内的随机 ID 只能在对应的调查内查询。

LagScope 0.1.0 通过 160 项业务及集成测试与 53 项上游选测，主包行覆盖率 86%，见[测试记录](experiments/results/verification.txt)。[公开入口测试](tests/integration/test_lagscope.py)覆盖命令行和 HTTP 共享任务、认证拒绝、数据库连接池释放、重复停止信号。已验证数据库、缺证回放、旧报告读取和安装包独立运行。仅选测相关上游测试，未运行完整 Kubernetes、所有第三方集成或付费模型套件。没有在生产订单流量、跨机时钟偏差、真实多成员再均衡或真实模型加全服务并发下验证。单机样本、固定库存拓扑、五条抽样和阶段阈值均限制推广。

<a id="sources"></a>

## 来源和复用边界

LagScope 复用并改造了 HolmesGPT 源码快照，原始下载目录没有 Git 历史。[源码归档元数据](vendor/holmes/.git_archival.json) 标记的上游提交为 `0075c46b02737230c01892eed41b365e27b7b441`。该值来自归档声明。下表列明来源和参考范围。

|来源与版本|核对的文件和行为|本次实现和核验|
|---|---|---|
|[HolmesGPT](https://github.com/HolmesGPT/holmesgpt)，本地 tool_calling_llm.py SHA256 2693b974acbeea51633fe83bcf5ae37a9fa4513e9d55cf272a3b4085389fb407|docs/reference/python-sdk.md，holmes/config.py 的 create_toolcalling_llm，holmes/core 下 tool_calling_llm.py、tools.py、tools_utils/tool_executor.py、models.py、llm.py，tests/core/test_tool_calling_llm_errors.py。工厂默认自动发现，循环最后一轮关闭工具，模型请求失败向外传播，单轮最多 16 个执行线程|直接构造 ToolCallingLLM，限制 executor，封装传输、预算与复核。test_real_holmes_feedback 检查连续三次真实 call 链路内的反馈。复用原模型循环，扩展核心执行器，见下文|
|[OpsHarness](https://github.com/bytedance/OpsHarness/tree/7d4d1611a73e02a9ce1d3d1c0dbea0a19bde3621) 7d4d161|skills/diagnose/SKILL.md、skills/verify/SKILL.md、evaluation/audit_splits.py 的 audit、turnover，tests/evolve/test_gates.py。对最强竞争解释取反证，避免同一事故和查询泄漏，成本与效果分开|runbook.v1.md、bench/freeze.py、test_frozen_inputs。只做离线回归，不在线改写手册|
|[OpenRCA](https://github.com/microsoft/OpenRCA/tree/2a481ae63cb045c3eadbeca9eddaa10ec1151979) 2a481ae|main/task_specification.json、main/evaluate.py 的 evaluate、file_evaluate、tests/test_sandbox_worker.py。按组件、原因与时间分项，官方多因有排列匹配|bench/score.py 的 openrca_example 转换完整三元组并按 UTC 解释，test_openrca_conversion。自建 Top-1、集合和拒答指标，未运行官方数据集|
|[AIOpsLab](https://github.com/microsoft/AIOpsLab/tree/576c3f080c7ae2459a972afd4a2f8d5f01828430) 576c3f0|aiopslab/orchestrator/orchestrator.py 的 init_problem、start_problem，problems/ad_service_failure/ad_service_failure.py 操作 adFailure，tests/orchestrator/test_mitigation_settle.py 检查依赖恢复|lab/record.py 的 capture 在 finally 恢复并等待位点追平，native.py 管理进程。make lab|
|[OpenTelemetry Demo](https://github.com/open-telemetry/opentelemetry-demo/tree/312df1f4dd3e8e32800bf1be195d85057e0daf20) 312df1f|src/flagd/demo.flagd.json、src/checkout/main.go 666 行、src/fraud-detection/src/main/kotlin/frauddetection/main.kt 107 行及 MainTest.kt、src/otel-collector/otelcol-config.yml 与 -full.yml、compose.yaml、compose.full.yaml。扩展层才包含 Kafka 和 kafkametrics|正值 N 会同时启动 N 个额外发送协程并让消费端每条睡眠 N 毫秒。1000 档每单最多尝试 1001 次发送。未启用此开关。自建生产与消费控制变量，实际消息链由本项目采集|

### 实现与复用范围

|原有能力|本次改动|验证|
|---|---|---|
|[命令行](lagscope/cli.py)、[告警源](vendor/holmes/plugins/sources/prometheus/plugin.py)|将告警源结构化读取接入 LagScope，独立实现 pull、submit、worker 和 show，保留上游同步入口的兼容适配|[独立入口与推拉合流](tests/integration/test_lagscope.py) · [适配验证](tests/integration/test_holmes.py)|
|[HTTP 服务](lagscope/server.py)与[业务路由](lagscope/api.py)|独立管理连接池、鉴权和只读页，复用 API Key 解析器。业务路由亦可挂载到原服务|[独立 HTTP 验证](experiments/bench/http_smoke.py)|
|[ToolExecutor](vendor/holmes/core/tools_utils/tool_executor.py)、ToolCallingLLM.call、Tool.invoke|增加 FixedToolExecutor，固定本次工具实例，拒绝动态扩展，复用原模型循环、工具调用与消息回填|[执行器测试](vendor/tests/core/test_fixed_tool_executor.py)|
|[LagScope 安装包](pyproject.toml)|[lagscope](lagscope/) 实现事件关联、租约队列、证据核验和策略路由。只打包应用与依赖运行库，实验样本、标签与控制器独立存放|[安装验证脚本](experiments/bench/wheel.sh) · [回归记录](experiments/results/verification.txt)|

[LICENSE](LICENSE) 和 [NOTICE](NOTICE) 保留上游许可和来源说明。项目独立维护，未向上游提交或发布。使用 Poetry 1.8.5 将数据库驱动纳入默认安装，沿用原锁定依赖版本。由于发行包内含上游运行库，建议使用专用虚拟环境，避免与另装的同名依赖发生模块冲突。

---

<a id="interview"></a>

## 面试附录

本附录单独用于面试准备。上游提供通用调查、工具循环、工具体系与告警源。LagScope 实现了独立的服务入口、告警队列、租约、证据归档、消息到库存等待的调查、配对评测与故障验证。请按本人亲自参与、复现和能解释的范围使用以下第一人称表述。项目使用 Codex 协助开发，不据此认领上游代码、实习经历、线上事故或生产收益。

### 约 90 秒口述

我的个人项目叫 LagScope，解决的是 Kafka 消费积压之后如何定位原因。最初遇到的难点是，Kafka 消费者在线，生产速度稳定，积压在涨。一级指标能说明消费变慢，但还回答不了值班同学最关心的问题，先查数据库还是先查连接池？

我用真实 Kafka、库存 HTTP 服务和 PostgreSQL 做了三组对照。相同负载下三组的积压曲线完全相同。沿着一条消息看，其中一组 351 毫秒的消费里，299 毫秒花在数据库操作上，能对上阻塞进程。另一组花了约 295 毫秒拿连接，SQL 本身只花了约 1 毫秒。第三组同期也有人等锁，但属于另一条请求，所以报告只确认消费变慢。为了判断它能不能解释整组积压，我还在维持生产速率时解除等待，看到处理速度回升，积压开始下降。

后端用 PostgreSQL 控制领取、租约和正式发布。我还复现了批量入队与手工重查的死锁，统一锁序后用相同交错验证。最后我让真实模型和规则树在同一个预算下对照。六个可判定单因里，动态模型只命中三个，漏掉的都是行锁。看轨迹才发现它没查阻塞关系。所以默认用规则树，把动态模型保留为可审计的可选实验路径。

### 五分钟演示

先按[快速开始](#start)安装依赖。在项目根目录用普通用户执行，演示无需密钥或模型服务。

|时间|现场动作|讲解重点|
|---|---|---|
|0:00–0:45|运行 `rtk make demo`|解释三次相同类型告警，先排队再获得观测，跟踪 job、attempt、快照和引用。|
|0:45–1:40|回到第一个报告，打开 [run-00](experiments/results/captures/run-00/job.json)|从分区 1、offset 41 找到消费、HTTP、SQL 及等待 PID。讲清嵌套跨度。|
|1:40–2:30|并排看 [run-01](experiments/results/captures/run-01/job.json) 和 [run-02](experiments/results/captures/run-02/job.json)|池占用与等待者、快速 SQL、无关 Trace。明确拒绝的层级。|
|2:30–3:10|打开[三阶段计数](experiments/results/offline/recorded-labels.json)|输入保持，处理加快，积压斜率转负。replay 仍是原事故，latest 看到恢复。|
|3:10–4:10|运行 `rtk make trace`|对比 C 的 sessions、D 的 connections 和 E 复用的证据，逐步说明为什么拒绝。|
|4:10–5:00|运行 `rtk make audit`，并看[接管记录](experiments/results/reliability/takeover.json)|复核请求数、命中与成本。旧持有者即使恢复也不能覆盖正式结果。|

### 简历草稿，按本人职责选用

- 开发 LagScope 消费积压根因分析平台，贯通 Kafka 消息、库存 HTTP 与 PostgreSQL，通过消息身份、父子跨度和现场等待区分行锁、连接池排队及无关告警。
- 为异步调查增加有界遥测等待与基线固定，复现批量入队和手工重查的 PostgreSQL 死锁，统一锁序并验证整批重投、租约接管和旧执行隔离。
- 实现受限调查与提议核验，设计五组配对评测，模型漏查会话导致行锁漏诊，保留自适应规则树为默认策略。
- 在本机独立 HTTP 服务和 PostgreSQL 上测试 100 个不同事故，使用 45 ms 执行替身，1 至 4 个 Worker 的首批完成吞吐由 18.50 增至 59.97 份/秒。

### 连续追问

#### 1. 为什么不用规则树？模型还有什么价值？

现在默认就用规则树。只有两个可确认机制，时长和资源信号都可结构化，规则既能早停也能处理多因。动态模型的工程价值要用更好的诊断或更低的总成本证明。

**追问，怎么知道是选工具出了问题？** D 和 E 使用同一个模型及判定提示。D 漏了三个行锁，E 用 B 取到的完整证据全部通过。封存 D 从未查 sessions。**继续问，是否证明模型不适合运维？** 只能说这批任务上没显示收益。独立单因组仅四个，换拓扑或工具质量后要重划测试集。

核对 [Planner.decide](lagscope/planner.py)、[test_paired_actions](tests/unit/test_diagnosis.py)、`rtk make trace` 与[原始第 4、9、24 行](experiments/results/model/test/rows.jsonl)。

#### 2. 怎么证明锁等待拖慢了消费，而非碰巧同窗？

先核对消费尝试里的父子链，再核对 SQL 区间内同一 PID、锁事件、目标关系与阻塞后端。一次等待只能证明局部异常，还要看抽样覆盖和处理能力。

**追问，为什么不把四段耗时相加？** 父跨度包含子跨度，重复相加会夸大延迟。**继续问，停产后排空能证明什么？** 只能检查库存与位点。更有区分力的是不减输入就释放锁，首次 SQL 中位数从 298 降至 1 ms，积压斜率由 +3 变为 −3 条/秒。

核对 [Injection.observe](experiments/lab/inventory.py)、[proofs 与 validate](lagscope/deep.py)、test_live_release_records、`rtk make lab-rca RCA_INJECT=1` 与 [run-00](experiments/results/captures/run-00/)。

#### 3. 何时必须拒绝继续归因？

只有慢消费、没有匹配目标请求的等待时，确认一级并停止。缺失 SQL 可能是采样缺口。锁等待超时、语句超时和下游超时不能互相代替。

**追问，没有 SQL 时能不能确认连接池？** 有合法的获取连接跨度、占比达标、同一时刻池满且有人排队，可以确认这一阶段，即使 SQL 遗漏。**继续问，能否断言连接泄漏？** 还要核对连接借出、持有、归还、池容量和到达率。慢 SQL 也可能令池耗尽。

核对 [matches](lagscope/deep.py)、test_pool_missing_sql_needs_positive_wait、test_unrelated_and_partial_wait、`rtk make test-rca` 与 [run-02](experiments/results/captures/run-02/)。

#### 4. 消费成功，提交失败，会不会重复扣库存？

会重复投递。库存事务内按 order_id 唯一预留，插入成功才扣减。业务成功和位点提交分开记账。同步提交失败优先重提位点，持续失败结束本次消费。

**追问，业务返回 503 怎么办？** 不提交，先重试同一消息。约束异常会回滚预留和扣减。**继续问，提交落后就一定消费慢吗？** 批量提交或提交失败也会积压。看对齐后的 completed、committed_count 和错误增量，矛盾时降级。跨系统没有分布式原子提交。

核对 [Orders.consume](experiments/lab/chain.py)、[Inventory.reserve](experiments/lab/inventory.py)、test_real_inventory_redelivery_and_rollback、test_processing_counters、`rtk make test-rca` 与[库存对账](experiments/results/captures/run-01/recovery.json)。

#### 5. 租约失效后谁有权发布？

只有数据库中当前运行、未过租约与任务截止时间、holder 与 version 均匹配的执行。领取递增版本，条件更新和报告写入同一事务，报告以 job_id 唯一。

**追问，旧进程只是在暂停，后来醒了呢？** 续租、进度和发布都要重新通过相同校验。**继续问，COMMIT 成功但客户端没收到确认？** 先按本次身份查证报告归属，不能把别人提交的报告计作自己的。模型调用可能重复，按尝试汇总，丢失的用量保留未知。

核对 [Store._lock 与 published](lagscope/store.py)、[publish_checked](lagscope/worker.py)、test_stale_owner_fenced、test_publish_connection_loss、`rtk make test-recovery` 与[接管结果](experiments/results/reliability/takeover.json)。

#### 6. 为什么有 SKIP LOCKED 还会死锁？

领取队列和业务入队是两条 SQL 路径。混合批次创建新事故后持有配额行，接着要访问 I。手工重查先锁 I，再等配额，形成环。

**追问，如何排除随机超时？** 先让旧事故进入终态，用事件同步两条连接，第三条连接看 pg_blocking_pids，旧实现返回 40P01。**继续问，修完还有代价吗？** 同组重查与入队需要串行，哈希碰撞也会增加等待。不同组仍竞争配额行，临界区内不做推理。

核对 [race](experiments/bench/rca/lock_order.py)、test_lock_order、test_admission_is_atomic_and_retries_allowed、`rtk make test-rca` 和[前](experiments/results/reliability/locks-before.json)、[后](experiments/results/reliability/locks-after.json)记录。

#### 7. 七次工具预算怎么防并发超支？

每次实际读进入时在锁内扣费，最多两个执行槽，补查共用预算。调用方超时不代表后台线程已经退出，释放槽由任务完成回调负责。

**追问，模型伪造引用呢？** 核对本次尝试、事故范围、时间、查询参数、是否截断、返回内容和证据关联。**继续问，模型提错能不能帮它改？** 不补查隐藏字段，不替换解释。双因只查到池就只发布已证实部分，标注能否解释整体积压。

核对 [Session.perform](lagscope/telemetry.py)、test_residual_work_and_atomic_budget、test_verify_only_retrieved、`rtk make trace SAMPLE=2a679106` 和[第 54 行](experiments/results/model/test/rows.jsonl)。

#### 8. 如何防止事故滑窗吞掉基线？为什么重放没有看到恢复？

把可信健康前缀与最新连续观察段分开，真正更新的是后者。跨段不能把中间缺口当作正常采样。首次可见异常可能只是起点上界。

**追问，告警先到呢？** 有截止时间的等待，每次检查后释放事务。**继续问，晚来的采集能否改写已发布报告？** 原代次固定证据，latest 建新代并核对健康前缀。旧报告不变。无权把未来恢复信息带回历史决策。

核对 [available](lagscope/store.py)、[measure](lagscope/diagnosis.py)、test_persistent_then_recovered、test_scope_pin_before_retry_and_old_report、`rtk make demo` 和[前后快照](experiments/results/captures/run-00/)。
