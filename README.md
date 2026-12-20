# FLOP Agent Fleet (`v5.4.4`)

面向 **FLOP Testnet** 的多钱包自愈自动化推理车队：支持批量生成钱包、按代理 `/24` 网段防撞领水、**防女巫 `4~7` 轮随机纯 Prefill 长通道推理引擎**、宽幅随机押金、自动滚雪球续水、自动超时退款回收、矿工健康分级隔离、零泄漏单实例 HTTP 读池、Dwellir 每日重置分级冷却与昼夜自动升降档。

> **安全声明**：本仓库仅包含纯脱敏源码与配置模板，不包含任何私钥、助记词、代理账密、私人 RPC Key 或个人运行状态文件；`.gitignore` 已默认屏蔽 `vault/`、`secrets/`、`proxies.txt`、`state/`、`logs/`。

---

## 核心特性

- **严格 Fail-Closed 代理隔离**：所有钱包与外网代理按 `/24` 网段均匀一对一绑定（`state/proxy-bindings.json` 不落盘密码），推理与领水绝不回退宿主机本机 IP，杜绝同 IP 并发碰撞。
- **防女巫 `4~7` 轮随机真 APC 纯 Prefill 长通道引擎（`v5.4.4`）**：
  - 全量覆盖 `rate >= 3,800` 的 `14B / 32B` 大中卡矿工，按实时链上 `offer.maxDuration` 的 `77%~81.5%` 动态吃满长通道寿命（支持 `1,200` 块及 `1,800` 块长通道，安全封顶 `1,500` 块）；
  - 每单 `crypto.randomBytes` 真随机数字流 + **前 90% 字节级一致共享前缀（`Segment-S<t>` 后置，确保第 2~7 轮 100% 命中矿工 vLLM 真 APC KV-Cache，提速 5~8 倍）** + 末尾 10% 独立随机尾段；配合 `4~7` 轮随机、每轮长度抖动、`max_tokens: 2~24` 随机及**贴边微随机精益押金**（`max(minEscrow, 0.29) + 0.012~0.068 FLOP`，6 位有机小数防指纹且零冤枉押金损耗，并 0-Gas 自动跳过高押金低产中卡）；
  - 内置小上下文矿工 `400/413` 自动缩容重试，以及 `@polkadot/api` `RPC 60s` 抖动免误伤矿工保护。
- **零泄漏单实例无状态 `HttpProvider` 读池 + Dwellir 每日重置分级冷却**：
  - 守护进程侧全局复用单实例无状态 HTTP RPC（默认免费 `PublicNode` + 官方 `https://testnet.flop.network` 自动兜底），内置 `src/http-fetch-fix.mjs` 解决 `undici` 与 `@polkadot/rpc-provider` 的 `Content-Length` 冲突，彻底消除长跑内存泄漏与 `1000 Normal Closure` 断连。
  - 若配置了免费/付费 Dwellir RPC 节点，`429`（超 20 RPS）仅短退避 `20~25s`，`401/403` 日上限冷却至次日 UTC `00:05` 重置点（最长 4h 复探），绝不误锁长冷却。
  - **热冷分级 Watchdog**：20 秒高频仅扫描高额通道（`escrow >= 8 FLOP`）或近 2 小时新开通道；旧尘单每 30 分钟（或低 Gas 期）200 槽分片扫链。
- **抢尾槽 0-Gas 熔断与矿工分级隔离**：
  - 下单前实测链上矿工剩余槽位（要求 `free >= 2 * rate`），避免抢尾槽触发 `D-0542 MinerCapacityFullyReserved` 白烧 Gas。
  - 熟卡（近期有成功结算）仅短休 `10m/15m/25m`；0 胜僵尸卡逐级拉黑 `25m/90m/240m` 并持久化到 `state/miner-quarantine.json`。
  - 默认自动动态探测 `m01..m70.flopmesh.com` 及主流社区 `14B` 集群，严格单卡单单防自卷。
- **常驻热工池 + 昼夜自动升降档**：
  - 预热常驻子进程池（`--persistent`）消除冷启动耗时，单进程按作业数/RSS 自动优雅回收。
  - 支持白天/夜间（`00:10–07:00 UTC+8`）零重启自动切换并发数，并内置 `/proc/meminfo` 内存硬刹保护（默认可用内存 `< 1,600 MB` 自动降档防 OOM/Swap）。
- **全自动运维闭环**：自动滚雪球异步领水（`+10 FLOP/日`）、自动超时退款回收（`reclaim`）、检测到新版本 `@flop-labs/sdk` 或触发 `state/DRAIN` 时无损排空在途单后无缝热重启，并自动轮转 `> 50 MB` 日志。

---

## 环境要求

- **操作系统**：Linux VPS（推荐 Ubuntu 22.04 / 24.04，4C / 8GB RAM 可稳跑 `12~20` 并发；2C / 4GB 建议 `4~6` 并发）
- **Node.js**：`v20+` 或 `v22+`（推荐 `v22 LTS`）
- **工具**：`tmux`（推荐用于后台常驻）
- **代理**：外部 HTTP/HTTPS 代理列表（推荐多 `/24` 网段，每个并发槽至少配独立代理 IP）

---

## 快速上手（5 步跑起来）

### 1. 克隆并安装依赖
```bash
git clone https://github.com/tz8899/flop-agent-fleet.git
cd flop-agent-fleet
npm install
chmod +x run-fleet.sh run-faucet.sh
```

### 2. 配置代理池（必填）
复制模板并填入你的 HTTP/HTTPS 代理（每行一条）：
```bash
cp proxies.txt.example proxies.txt
nano proxies.txt
chmod 600 proxies.txt
```
> 若使用 Webshare 代理并希望每 4 小时自动同步 IP，可将 Webshare API Key 写入 `secrets/webshare.key`（每行一个 Key，`chmod 600`），可选。

### 3. 配置 RPC（可选，默认开箱即用）
未配置 `secrets/dwellir_rpc.json` 时，程序默认自动走免费的 `PublicNode`（`flop-testnet-rpc.publicnode.com`）+ 官方 `testnet.flop.network` 兜底，无需额外配置即可直接跑。如需接入自定义/付费 Dwellir 节点，可复制模板填写：
```bash
cp secrets/dwellir_rpc.json.example secrets/dwellir_rpc.json
chmod 600 secrets/dwellir_rpc.json
```

### 4. 生成本地钱包并首次领水
生成指定数量的 `ed25519` 钱包（私钥自动以 `600` 权限存在本地 `vault/wallets.json`，切勿外泄）：
```bash
# 例：生成 50 个钱包（不填默认 500 个）
node src/gen-wallets.mjs 50
```
首次领取测试网水龙头（建议在 `tmux` 中跑完，或先领一部分即可开主车队）：
```bash
FAUCET_TARGET=50 FAUCET_CONCURRENCY=6 bash run-faucet.sh
```

### 5. 启动自愈主车队（建议放入 `tmux`）
```bash
tmux new-session -d -s flop-fleet 'cd /path/to/flop-agent-fleet && bash run-fleet.sh'
```
查看实时日志与面板：
```bash
tail -f logs/fleet.log
cat state/fleet-status.json
```

---

## 常用环境变量与调参

启动 `run-fleet.sh` 前可按自己机器配置覆盖环境变量：

| 环境变量 | 默认值 | 说明 |
| :--- | :---: | :--- |
| `FLEET_CONCURRENCY` | `15` | 白天稳态并发槽数（4G 内存机器建议调为 `4~6`） |
| `FLEET_WARM_POOL` | `18` | 白天常驻预热 worker 数（建议比并发数多 `2~3`） |
| `FLOP_NIGHT_CONCURRENCY` | `20` | 夜间超频并发槽数（`00:10–07:00 UTC+8` 自动生效；不想夜间升档则设为与 `FLEET_CONCURRENCY` 相同） |
| `FLOP_NIGHT_WARM_POOL` | `22` | 夜间预热 worker 数 |
| `FLOP_NIGHT_MEM_FLOOR_MB` | `1600` | 内存硬刹线（MB）：可用内存低于该值自动回落白天并发 |
| `FLOP_DISABLE_PREFILL` | `0` | 设为 `1` 时关闭纯 Prefill 引擎，回退常规多轮对话模式 |
| `FLOP_HOLD_SPEND` | `0` | 设为 `1` 时暂停推理消费、只跑领水与退款回收 |
| `FLOP_BIGDOC_SLOTS` | `0` | 肥单金丝雀槽位数，默认关闭保持稳态 |
| `FLOP_RPC` | 官方测试网 | 可选自定义备用 RPC |

示例（低配 2C4G 机器稳跑 5 并发、不启用夜间升档）：
```bash
FLEET_CONCURRENCY=5 FLEET_WARM_POOL=7 FLOP_NIGHT_CONCURRENCY=5 FLOP_NIGHT_WARM_POOL=7 bash run-fleet.sh
```

---

## 日常运维命令

- **查看实时状态面板**（胜场、累计 `G_n`、Voucher、余额、内存占用）：
  ```bash
  cat state/fleet-status.json
  ```
- **优雅排空无缝重启**（停止派新单，等所有在途推理与结算安全完成后自动重启，**零中断、零烧水**）：
  ```bash
  touch state/DRAIN
  ```
- **手动补充社区矿工（可选）**：参考 `miners.example.json` 创建 `miners.json`，车队每 2 分钟自动刷新并测活。

---

## 安全与风控提示

1. **严禁泄露本地敏感文件**：`vault/wallets.json`（含明文 `seedHex`）、`proxies.txt`、`secrets/` 仅应保留在自己服务器并保持 `chmod 600`，**严禁提交到任何仓库或发给他人**。
2. **严禁同套钱包多机同跑**：同一份 `vault/wallets.json` 只能运行 1 个 `fleet-daemon` 实例，否则会产生链上 `nonce` 冲突。
3. **仅限测试网用途**：本项目仅面向 FLOP Testnet 自动化测试与研究使用，请遵守官方测试网限流与使用条款。
