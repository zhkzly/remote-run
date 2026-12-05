# remote-run

[English](README.md) | **简体中文**

> **本机编写代码与 AI 协作（Claude Code / Codex / Antigravity `agy`），远端任意 Linux 主机透明执行 —— 不限语言、GPU 可选、远端零安装。**

把编辑器、AI Agent 与凭据全部留在本机笔记本；通过 OpenSSH 按需投递唯一一份零外部依赖的 `remote_worker.py`，基于单一清单安全同步，在远端直接以清晰的 `PATH` + `env` 运行 Rust / Go / C++ / Node / Python 等任意工具链。

---

## 核心架构（4 个正交组件 + 统一交互层）

1. **组件 1 · 连接与通道（`remote_run_local/transport.py`）**：OpenSSH ControlMaster 复用（只读超时主动驱逐半开连接）、按需投递并在已初始化节点按内容哈希缓存唯一 `remote_worker.py`（纯 stdlib）、帧式 RPC、SSH 255 缺失 `SSH_AUTH_SOCK` 客户端诊断。
2. **组件 2 · 空间与数据流（`remote_run_local/transfer.py`）**：远端 4 级目录隔离（`<root>/projects/<project>/workspaces/<ws>` 与同级 `shared/` / `runs/<id>`）、无语言黑名单的单一 `sync` 清单、未跟踪体积预算、受控 `push`（本地非 Git/外部数据包上传到 `shared/` 或工作区）、经本机流式校验中转的跨主机 `transfer`（`ForwardAgent=no`）、归属校验幽灵清理与去后缀化的原子 `pull`（支持直拉 `$REMOTE_RUN_SHARED`）。
3. **组件 3 · 执行与环境（`remote_worker.py`）**：纯 `PATH` + 字面量 `env`（项目态自动注入 `$REMOTE_RUN_SHARED`）、严格互斥的 `argv` / `shell`、`tmux` 后台保活 + 可选 `--timeout` 超时护栏 + `--session`（GPU 锁优先于 session 锁不相互阻塞）、UTF-8 日志切片、本地无状态 `run-index.jsonl` 速查提示、只读 `host probe` 与增强只读 `doctor`（含 `is_wsl2`、`workspace_state`、真 `flock` 非阻塞探测与 `check_paths` 数据就绪检查）。
4. **组件 4 · 算力池准入与可选路由（`remote_run_local/placement.py`）**：去项目化算力池，主机不配 `[gpu]` 即纯 CPU 无锁并发（GPU 机上 `--no-gpu` 子进程自动抬高 `oom_score_adj` 礼让 GPU 训练）；按 NVIDIA UUID 排序防死锁 `flock`，支持 `--if-busy fail` 非阻塞抢锁、只读 `--all` 排位及可选 `--auto --policy fit|fast`（未确认提交超时严格硬停绝不重投）。

---

## 三层配置（严格分离所有权，`schema_version = 2`）

| 文件 | 归属与职责 | 是否进 Git / 是否上传 |
| --- | --- | --- |
| `~/.config/remote-run/hosts.toml` | **只描述机器本身**（`ssh`、`port`、`root`、`note` 机器画像、机器全局 `path`/`env`、可选 `[gpu]`），零项目信息 | 否 / 否 |
| `<repo>/.remote-run.toml`（可选） | **团队通用项目策略**（`project`、工作区相对 `path`、通用 `[env]`、`[workspace].shared`、`[sync]`、`[pull]`） | 可提交 / 否 |
| `~/.config/remote-run/bindings/*.toml`（可选） | **本机私有绑定**（`remote-run bind` 写入，按主机分槽 `[hosts.<name>]`，同项目可并存多台孤立主机）：`--scope repo` 由同仓库全部 worktree 自动继承；`--scope checkout` 仅覆盖当前 worktree（含自定义 `workspace`） | 否 / 否（零污染仓库） |

**统一优先级链**（从低到高）：
- `PATH`：`远端 SSH 基准 < hosts.toml < .remote-run.toml < repo 绑定 < checkout 绑定 < 单次 --path`（越具体越靠左）。
- `env`：`SSH 基准 < hosts.toml < .remote-run.toml < repo 绑定 < checkout 绑定 < 可选 session < 单次 --env < 工具保留变量`。

---

## 快速开始

> **Agent 引导配置（推荐）**：只需自己配好本机 `~/.ssh/config`，接上 MCP 和 Skill 后即可直接让 Claude Code / Codex / `agy` 执行只读探测（`remote_host_probe`），输出精简“拍板卡”由你确认后再自动写入配置（详见 [skills/remote-run/references/onboarding.md](skills/remote-run/references/onboarding.md)）。也支持直接用 CLI 配置：

```bash
# 1. 克隆并安装/链接 CLI 与 MCP 启动器
git clone <repository-url> ~/remote-run
mkdir -p ~/.local/bin
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run
ln -sf ~/remote-run/bin/remote-run-mcp ~/.local/bin/remote-run-mcp
# 或通过 pyproject.toml 安装：uv tool install ~/remote-run

# 2. 只读探测远端机器（OS/WSL2、登录用户、CPU/内存、磁盘与候选 root 可写性、GPU）并写入 hosts.toml（也可用 remote-run init）
remote-run host probe linux-builder --pretty
remote-run host upsert builder --ssh linux-builder --note "CPU-only Linux builder" --default

# 3. 可选：为仓库绑定一台或多台孤立主机（所有 worktree 自动继承，新增第二台不覆盖原默认主机）
remote-run bind --scope repo --host builder \
  --note "Prebuilt env ready; invoke python/pytest directly" \
  --path /opt/envs/proj/bin \
  --env DATASET_DIR=/srv/datasets/v2

# 为同一仓库再挂一台孤立大卡机（按主机分槽保存，保留 builder 为默认主机；加 --default 才切换默认）
# remote-run bind --scope repo --host gpu-box --gpus 0,1 --path /data/envs/proj/bin --note "2x24GB heavy runs"

# 4. 查看最终合并配置（含 bound_hosts 摘要）与只读体检（--all 可一键并发对比所有主机实时 CPU/内存/磁盘/显存与持锁状态）
remote-run config --pretty
remote-run doctor --all --pretty
remote-run doctor --check-cmd cargo --check-cmd /opt/envs/proj/bin/python --pretty

# 5. 直接执行任意语言命令（重任务可显式切 --host gpu-box）
remote-run exec --follow -- cargo test
remote-run exec --follow -- python -u -m pytest
remote-run pull ./shared-out --repo . --shared-path reports/metrics.json
```

> **Codex MCP 注意**：Codex 启动 stdio MCP 默认过滤环境变量；如使用 `ssh-agent`，请在 `~/.codex/config.toml` 的 `[mcp_servers.remote-run]` 下增加 `env_vars = ["SSH_AUTH_SOCK"]`。

完整 CLI / MCP / Schema 说明见 [docs/usage.md](docs/usage.md)、[skills/remote-run/references/onboarding.md](skills/remote-run/references/onboarding.md) 与 [skills/remote-run/references/schema-and-setup.md](skills/remote-run/references/schema-and-setup.md)。
