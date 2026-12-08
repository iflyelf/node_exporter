# 上游问题跟踪（Upstream TODO）

## fibrechannel 采集器：空指针 panic（当前默认禁用）

### 这个采集器是做什么的

`fibrechannel` 是 node_exporter 官方采集器，从 `/sys/class/fc_host/host*/` 读取
**光纤通道 HBA（FC 卡）** 的端口状态和收发统计，用于监控服务器到 SAN 存储链路的健康度。

**指标**

- `node_fibrechannel_info`（标签：`fc_host`、`speed`、`port_state`、`port_type`、`port_id`、
  `port_name`、`fabric_name`、`symbolic_name`、`supported_classes`、`supported_speeds`、`dev_loss_tmo`）
- 计数器：
  - `node_fibrechannel_dumped_frames_total`
  - `node_fibrechannel_error_frames_total`
  - `node_fibrechannel_invalid_crc_total`
  - `node_fibrechannel_rx_frames_total` / `node_fibrechannel_rx_words_total`
  - `node_fibrechannel_tx_frames_total` / `node_fibrechannel_tx_words_total`
  - `node_fibrechannel_seconds_since_last_reset_total`
  - `node_fibrechannel_invalid_tx_words_total`
  - `node_fibrechannel_link_failure_total`
  - `node_fibrechannel_loss_of_sync_total` / `node_fibrechannel_loss_of_signal_total`
  - `node_fibrechannel_nos_total`
  - `node_fibrechannel_fcp_packet_aborts_total`

**典型用途**

- 发现 HBA 链路降级/中断（`port_state`、`link_failure`、`loss_of_signal`、`loss_of_sync`）
- 判断光模块/线缆/交换机端口问题（`invalid_crc`、`invalid_tx_words`、`dumped_frames`、`error_frames`）
- 评估存储链路流量（`rx/tx frames/words`）
- 排查依赖 FC SAN 的数据库、虚拟化、备份等业务性能问题

没有 FC HBA 的主机（普通物理机/云主机）不会有该类指标。

### 为什么当前默认禁用

- 上游缺陷：FC host 缺少 `/sys/class/fc_host/<host>/statistics/*` 文件时，采集器直接解引用
  `*host.Counters.*` / `*host.Name` → `panic: runtime error: invalid memory address`，
  node_exporter 以退出码 2 退出，systemd 反复 auto-restart。
- 上游 issue：`prometheus/node_exporter#3817`
- 上游修复 PR：`prometheus/node_exporter#3816`（`pushCounter` 改为接收 `*uint64` 并跳过 nil）
  —— **截至记录时仍为 open，未合并**。
- 受影响版本：v1.10.2 无任何判空；v1.9.1 / v1.13.1 只对单个计数器判空，
  仍缺少 `host.Counters == nil` 与 `host.Name == nil` 保护。
- 本仓库处理：标准构建与 legacy 构建均在 `.github/workflows/main.yml` 中把
  `registerCollector("fibrechannel", defaultEnabled, ...)` 改为 `defaultDisabled`。

### 官方修复后如何重新启用（checklist）

1. 确认 #3816 已合并，并进入我们构建所用的 node_exporter 版本；
   legacy 构建基于 v1.9.1，需确认该版本有对应修复/backport，否则需本地打补丁。
2. 删除 `.github/workflows/main.yml` 中两个 job 的「禁用 fibrechannel 采集器」步骤
   （或把 `defaultDisabled` 改回 `defaultEnabled`）。
3. 重新构建并发布，在 FC 主机（如 `face01` / `10.0.8.248`）验证：
   - `curl 'http://<host>:16666/metrics?collect[]=fibrechannel'` 返回 200 且包含 `node_fibrechannel_*`；
   - 完整 `/metrics` 连续多次不崩溃，`systemctl status node_exporter` 稳定。
4. 视需要从 unit 的 `ExecStart` 移除临时加的 `--no-collector.fibrechannel`。
5. 更新本文件与 `my_collectors/PORT_PROCESS_COLLECTOR.md` 的「已知问题」说明。
