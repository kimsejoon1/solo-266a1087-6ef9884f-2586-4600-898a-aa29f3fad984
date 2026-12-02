# 滚动发布放量核验页

滚动发布期间，新旧版本实例的 Prometheus 延迟分桶（`le` 边界）可能不同。
本工具用两次抓取之间的**新增累计桶**计算全站延迟达标比例的**上下界**，
在分桶精度不足时也能给出可证明的放量/暂停结论。

## 判定原理

Prometheus Histogram 暴露的是累计桶：`C_i = 延迟 <= b_i 的累计请求数`，
末位 `+Inf` 桶等于 `_count`。同一实例、同一分桶布局下，两次成功抓取
逐桶相减即得到窗口内新增请求的分布。

给定延迟门槛 T（秒），令桶边界数组为 `bounds`：

- `j = bisect_right(bounds, T) - 1` → 窗口内 `C_j` 个请求**必然**达标
  （延迟 <= b_j <= T），构成达标下界；
- `k = bisect_left(bounds, T)` → 窗口内 `C_k` 个请求**可能**达标
  （边界 b_k >= T 的桶里可能混入 <= T 的请求），构成达标上界；
- T 恰好落在桶边界上时 `j+1 == k`，上下界相等，结果为精确值；
- 各实例的必然达标数、可能达标数、新增总数分别求和后：

```
lower_ratio = 必然达标总数 / 全站新增总数
upper_ratio = 可能达标总数 / 全站新增总数

lower_ratio >= 目标  -> 可放量 (go)
upper_ratio <  目标  -> 暂停 (pause)
其余                  -> 证据不足 (inconclusive)
```

以下情况一律**证据不足**，不做猜测：

- 实例重启（`_count` 回退）或分桶布局变化（滚动发布换了桶定义），
  旧基线作废并以新快照重建；
- 任一实例抓取超时 / HTTP 500 / 指标解析失败；
- 首轮抓取仅建立基线、无上一轮可相减；
- 两次抓取之间全站新增请求数为 0。

**离线复算**：每轮记录自包含上一轮基线快照，换门槛/目标只做两次二分
查找（O(log 桶数)），不回源、不重新抓取、不逐桶重算。

## 目录结构

```
web/                 核验页（FastAPI）
  evaluation.py      纯函数判定引擎 + 数据模型（无 IO，可单测）
  promparser.py      Prometheus 文本格式 Histogram 解析（标准库）
  scraper.py         并发抓取、重启检测、轮次存储
  drill.py           限时抓取超时演练编排（单场会话、跨机交接状态机）
  app.py             HTTP 路由、后台定时取样、故障模拟代理、演练 API
  static/            原生 HTML/JS/CSS 页面
sample_instance/     样例 HTTP 实例（FastAPI + prometheus_client）
  app.py             /work 产生流量；/metrics 暴露 Histogram；
                     /control/restart 模拟重启+换桶；/control/fault
                     模拟抓取超时或 500；/control/drill/* 限时演练执行端
tests/               判定引擎/解析器/演练状态机单测 + 三进程端到端自测
docker-compose.yml   instance-a(v1 桶) + instance-b(v2 桶) + web
```

两套分桶布局（模拟新旧版本桶定义差异）：

| 布局 | 桶边界（秒） |
| --- | --- |
| v1 | 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5 |
| v2 | 0.02, 0.05, 0.1, 0.2, 0.4, 0.8, 1.5, 3.0 |

## 用 Docker Compose 启动

```bash
docker compose up --build
# 核验页     http://localhost:8080
# 实例 A 指标 http://localhost:8001/metrics
# 实例 B 指标 http://localhost:8002/metrics
```

页面操作顺序：

1. **取样**：设置间隔后「开始取样」，或随时「立即抓取一轮」，可「结束取样」；
2. **样例流量**：选择全站或单实例、请求数、可选固定延迟（留空按指数分布随机）；
3. **故障模拟**：重启实例（可切换 v1/v2 桶布局）、让下一次抓取超时或返回 500；
4. **限时抓取超时演练**（见下节）：选实例与持续秒数启动，可勾选「模拟解除回执丢失」
   后把演练转移到另一台，页面实时显示当前目标、倒计时与交接等待状态；
5. **放量判定**：选轮次、填延迟门槛(ms)与目标达标比例(%)，点「试算」。
   门槛/目标改动会自动重新试算，不产生新抓取；
6. **轮次列表**：每轮标注「采齐 / 证据不足」及原因。

## 限时抓取超时演练（两台实例切换）

值班员在核验页「④ 限时抓取超时演练」卡片操作：

- 选 **instance-a / instance-b** 与**持续秒数 D**（1~3600），点「启动演练」：
  编排器向目标实例 `/control/drill/arm` 武装一段限时卡顿，该实例的 `/metrics`
  在 D 秒内等待解除事件，抓取方会超时；**`/work` 不经过演练锁，照常快速响应**。
- **一次只跑一场**：编排器是进程内单例会话，进行中再次启动返回 409；
  交接完成前不会武装另一台，因此**任一时刻最多一台的 `/metrics` 被卡住**。
- **到期自行恢复 / 解除立即放行**：实例端看门狗在 D 秒后自动结束；
  「解除演练」或转移时的解除指令立即 `set` 释放事件，所有仍在等待的
  `/metrics` handler 被唤醒并返回最新指标（客户端已断开的请求按原语义结束）。
- **迟到开启指令直接丢弃**：arm 指令携带绝对 `expires_at`；实例送达时若
  `now >= expires_at`，返回 `armed=false, reason=expired_delivery`，不武装。
  每个段还有 `token` 代际栅栏，旧段的解除/迟到回执不会误放新段。
- **转移与自动接手**：点「转移到另一台」（默认即另一台）后，编排器在后台执行：
  1. 向原目标发送带 token 的解除；勾选「模拟解除回执丢失」时，实例**先解除生效**，
     再把 HTTP 响应延迟到 web 调用超时之后（默认实例延迟 10s、web 解除超时 5s）；
  2. 轮询原实例 `/control/drill/state` 并用短超时探针抓 `/metrics`，
     **确认原实例恢复**即继续；确认不了则**等到原段截止时刻 + 宽限**
     （实例看门狗到期自愈）；
  3. 原目标确保放行后，向另一台武装**同样 D 秒**的新段，页面当前目标切换、
     事件流水记录 `receipt_lost → recovered_confirmed → handover_done`。

  丢回执的时序由两个超时/延迟参数夹住：实例端解除已生效后把响应延迟
  `DRILL_RECEIPT_LOSS_DELAY_SECONDS`（代码默认 10s，compose 调为 4s），
  web 端解除调用 `DRILL_RELEASE_TIMEOUT_SECONDS`（代码默认 5s，compose 调为 2s）
  先超时，于是 web 判定回执丢失并转入状态确认。
- 页面每秒轮询 `GET /api/drill/status`，展示相位（进行中/交接等待中/
  到期恢复/已解除/过期丢弃/异常）、当前目标与段倒计时、交接阶段与原因、
  两台实例的实时卡顿/等待抓取数、最近事件流水；③ 实例面板也会显示演练徽标。

相关 API：

| 方法与路径 | 作用 |
| --- | --- |
| `POST /api/drill/start` | `{instance_id, duration_seconds}` 启动唯一一场演练 |
| `POST /api/drill/transfer` | `{target_instance_id?, lose_receipt}` 后台交接给另一台 |
| `POST /api/drill/stop` | 解除当前段并放行等待中的抓取 |
| `GET  /api/drill/status` | 相位/当前段/交接状态/事件/两实例 live 快照 |
| `POST /control/drill/arm`（实例） | 武装限时卡顿，校验 `expires_at` 与 token |
| `POST /control/drill/release`（实例） | 解除；`lose_receipt=true` 模拟回执丢失 |
| `GET  /control/drill/state`（实例） | 演练执行端状态（剩余秒数、等待抓取数等） |

可调环境变量（docker-compose.yml 已显式给出默认值）：

- 实例：`DRILL_RECEIPT_LOSS_DELAY_SECONDS`（丢回执时响应延迟，需大于 web 解除超时）；
- web：`DRILL_RELEASE_TIMEOUT_SECONDS`、`DRILL_CONTROL_TIMEOUT_SECONDS`、
  `DRILL_CONFIRM_TIMEOUT_SECONDS`、`DRILL_POLL_INTERVAL_SECONDS`、
  `DRILL_RECOVERY_GRACE_SECONDS`。

自测中的快速参数见 `tests/test_e2e.py`（丢回执延迟 3s / 解除超时 1.2s）。

## 本地无 Docker 时运行

```bash
pip install -r web/requirements.txt -r sample_instance/requirements.txt

# 终端 1 / 2：两个样例实例（不同桶布局）
INSTANCE_ID=instance-a BUCKET_LAYOUT=v1 \
  uvicorn app:app --app-dir sample_instance --port 8001
INSTANCE_ID=instance-b BUCKET_LAYOUT=v2 \
  uvicorn app:app --app-dir sample_instance --port 8002

# 终端 3：核验页
INSTANCES="instance-a:http://127.0.0.1:8001,instance-b:http://127.0.0.1:8002" \
  uvicorn web.app:app --port 8080
```

## 测试

```bash
python -m unittest discover -s tests -v
```

- `test_evaluation.py`：跨桶上下界、桶边界精确值、两实例聚合、
  重启/抓取失败/零流量/换桶保护、换门槛离线复算；
- `test_promparser.py`：乱序桶、零观测 Histogram、缺桶报错；
- `test_drill.py`：演练编排状态机（单场互斥、过期指令丢弃、
  丢回执后确认恢复、确认失败等到原段到期、新段同长、解除中止交接）
  与实例端 `DrillController`（到期/解除事件放行、token 栅栏）；
- `test_e2e.py`：拉起两个真实 uvicorn 实例，覆盖正常判定、跨桶
  inconclusive、换门槛试算不回源、抓取超时、500、重启换桶后恢复，
  以及演练三进程链路：到期放行长抓取且 `/work` 不受影响、
  网页抓取轮次记录超时与恢复、勾选丢回执后 A→B 同长接手、
  解除即时放行 B 的等待抓取、过期 arm 被丢弃、重复启动 409。

本机无 Docker 时也可按上面的「本地无 Docker 时运行」起三进程，
然后用任意 HTTP 客户端按 `web/static/app.js` 的调用顺序操作
`/api/drill/*` 复核；页面本身为原生 JS，可用浏览器直接打开
`http://localhost:8080` 操作。

## 设计取舍与限制

- 轮次保存在内存（上限 100 轮），核验页重启后历史丢失；生产化需换持久存储；
- 抓取器与页面为单用户设计，状态为进程内单例，未做鉴权与多租户；
- 模拟的是「同一实例进程重启」语义（计数器清零/可换桶），不模拟
  实例地址漂移；服务发现需在部署层解决；
- 抓取失败的实例不推进基线，下一次成功抓取的窗口自动覆盖失败期间；
- 样例实例用单 worker uvicorn 运行，故障与计数器语义依赖进程内状态；
- 演练编排同样是进程内单例（与抓取器一致的单用户假设），交接状态不持久化，
  web 重启会丢失进行中的演练会话；实例端演练段自带看门狗，web 失联后
  已武装的段仍会按时到期自愈，不会永久卡住 `/metrics`；
- 「解除回执丢失」模拟的是**回执响应**超时（解除指令已在实例端生效）；
  指令完全不可达时，编排器按「确认恢复或等到原故障到期」兜底，
  该路径由 `tests/test_drill.py` 的假协议状态机测试覆盖。
