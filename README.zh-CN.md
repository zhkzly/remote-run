# remote-run

[English](README.md) | **简体中文**

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen.svg)](remote_run_local/worker/)
[![MCP Server](https://img.shields.io/badge/MCP-stdio%20server-purple.svg)](remote_run_mcp.py)
[![Agent Skill](https://img.shields.io/badge/Agent%20Skill-SKILL.md-orange.svg)](skills/remote-run/SKILL.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey.svg)](LICENSE)

> **本机编写代码与 AI 协作（Claude Code / Codex / Antigravity `agy`），远端任意 Linux 主机透明执行 —— 不限语言、GPU 可选、远端零安装。**

把编辑器、AI Agent、Git 历史与凭据全部留在本机；通过 OpenSSH 按需投递唯一一份纯标准库 worker，基于单一校验清单增量同步，在远端以清晰可控的 `PATH` + `env` 运行 Rust / Go / C++ / Node / Python 等任意工具链。

---

## 核心架构（5 个正交模块 + 共享核心 + 统一交互与服务层）

- **统一交互与服务层**：[remote_run.py](remote_run.py) CLI、[remote_run_mcp.py](remote_run_mcp.py) stdio MCP 服务（`16` 个工具）、[SKILL.md](skills/remote-run/SKILL.md)，底层统一走 [remote_run_local/service/](remote_run_local/service/)（维护本机只读线索索引 `run-index.jsonl`）。
- **共享核心（[remote_run_local/core.py](remote_run_local/core.py)）**：唯一纯标准库共享原语模块，供全部本机服务与内存化远端 worker 复用（路径/JSON/回执校验、私有原子写入、锁、进程身份、环境解析、流式标记与回复分帧）。
- **1. 连接与通道（[transport.py](remote_run_local/transport.py)）**：OpenSSH ControlMaster 复用（瞬断自动驱逐半开套接字；每主机 `ssh_mux = "managed" | "config" | "off"`）、`SSH_AUTH_SOCK` 诊断、已初始化主机按内容哈希缓存唯一 worker（`<root>/cache/`，只读命令永不写盘）、工作区租约（workspace leases）以及 `ssh_run_stream`（有界 head+tail 流式输出；超时强制本地墙钟截止并仅终止本机 SSH 客户端进程组 — 通道关闭仅尽力发送远端 SIGHUP，脱离终端/nohup 的远端进程可能存活；需要强制远端 PGID 清理时使用 `remote_exec --timeout`）。
- **2. 空间、同步与数据（[transfer.py](remote_run_local/transfer.py)）**：远端 4 级隔离（`workspaces/<ws>`、`shared/`、`runs/<id>`、`adhoc/`）、无语言黑名单单一清单同步（记录 `sync_manifest_sha256` 快照指纹）、幽灵文件归属清理、受控 `push` 以及原子 `pull`（支持直拉 `$REMOTE_RUN_SHARED`）。跨机数据：先 `pull` 再 `push`，或在主机间直接使用 `rsync` / `remote_shell`。
- **3. 直连 Shell 平面（[remote_run_local/shell/](remote_run_local/shell/)）**：`remote-run shell` / `remote_shell` 零远端文件、零 worker/tmux/远端 Python；正常 POSIX 成功路径仅 1 次 SSH（仅 `auto` bash→`/bin/sh` 回退或 Windows 探测时有界的额外探测）；本机持久会话连续性（`<config_id>/<host>/<session>.json`，端点固定 `ssh|port`）、64 KiB 命令上限与分级能力探测/诊断。**主机级临时 Shell 命令走这里；托管项目工作区、同步、锁、artifacts 与持久运行仍走 `remote_exec`。**
- **4. Worker 执行与观测（[remote_run_local/worker/](remote_run_local/worker/)）**：纯 `PATH` + 字面量 `env`（注入 `$REMOTE_RUN_WORKSPACE` / `$REMOTE_RUN_ARTIFACTS` / `$REMOTE_RUN_SHARED`）、`tmux` 保活、`--timeout` 进程组超时回收、`--if-busy fail|queue` 非阻塞抢锁、UUID 排序防死锁 `flock`（当 GPU 机确实存在活跃 GPU 锁时，无 GPU 子进程自动抬高 Linux `oom_score_adj=500`）、持久 `--session` 与只读 `doctor`（`--all`、`--check-cmd`、`--check-path`）。worker 包在内存中通过标准库 `MetaPathFinder` 与确定性 `zlib` 压缩动态组装 — 线缆负载约 70 KiB，远端零安装、仓库内零生成构建文件。
- **5. 配置与隔离绑定（[config.py](remote_run_local/config.py)）**：严格 `schema_version = 2` 三层所有权分离：
  - **Layer 1 `hosts.toml`**：只描述机器（`ssh`、`root`、`note` 硬件画像、机器级 `path`/`env`、可选 `[gpu]`）。
  - **Layer 2 `.remote-run.toml`**（可提交）：团队通用策略（`project`、工作区相对 `path`、`[workspace].shared`、`[sync]`/`[pull]`）。
  - **Layer 3 XDG `bindings/`**（本机私有、按主机分槽）：`--scope repo` 由同仓库全部 Git worktree 自动继承；`--scope checkout` 仅覆盖当前 worktree。统一优先级：**CLI `--arg` > checkout 绑定 > repo 绑定 > project > host > SSH 基准**。

### 远端 4 级目录树

```text
<host.root>/                                    # Level 1: 状态根目录（默认 ~/.local/share/remote-run-v2）
├── projects/<project_id>/                      # Level 2: 跨项目严格隔离
│   ├── shared/<rel_dir>/                       #   跨 worktree 共享目录（$REMOTE_RUN_SHARED）
│   └── workspaces/                             # Level 3: Git worktree 隔离
│       ├── default/                            #   默认工作区
│       └── wt-<hash>/（或 --workspace <id>）   #   独立 worktree 工作区
├── runs/<run_id>/                              # Level 4: 0700 运行回执、日志与 artifacts
├── adhoc/                                      # --no-project --no-sync 临时执行目录
├── cache/                                      # 已初始化主机的 worker 内存包内容哈希缓存
├── locks/                                      # 可选 0700 GPU flock 锁目录
└── sessions/                                   # 可选 0700 持久 shell 会话
```

---

## 快速开始

### 前置依赖
- **本机**：Linux 或 macOS，Python 3.11+，`ssh`、`rsync`（Git 仓库可选）。
- **远端 Linux/WSL2**：托管 `remote_exec` 需要 Python 3.11+、`bash`、`tmux`、`rsync` 与免交互批处理 SSH（`ssh -o BatchMode=yes <target> true`）；`remote_shell` 只需 POSIX `/bin/sh`（远端零安装）。2FA/HPC 主机请设 `ssh_mux = "config"` 并预先建立自己的 ControlMaster。Windows 主机仅做只读探测并以 Phase-2 提示拒绝。

### 1. 安装或链接 CLI 与 MCP

```bash
git clone <repository-url> ~/remote-run
# 方式 A：直接从仓库软链
mkdir -p ~/.local/bin
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run
ln -sf ~/remote-run/bin/remote-run-mcp ~/.local/bin/remote-run-mcp
# 方式 B：通过 pyproject.toml 安装（零第三方依赖）
# uv tool install ~/remote-run
```

### 2. 配置 `~/.config/remote-run/hosts.toml`（仅机器信息）

```bash
remote-run host probe linux-builder --pretty
remote-run host upsert builder --ssh linux-builder --note "CPU-only Linux builder" --default
```

最小 `hosts.toml` 示例（完整配置见 [examples/hosts.example.toml](examples/hosts.example.toml)）：

```toml
schema_version = 2
default_host = "builder"

[hosts.builder]
ssh = "linux-builder"
# root = "~/.local/share/remote-run-v2"
# note = "8 CPU, 32 GiB RAM, NVMe"
# path = ["~/.local/bin", "~/.cargo/bin"]
# ssh_mux = "managed"   # managed | config（遵循 ~/.ssh/config，适合 2FA/HPC） | off
# shell = "auto"        # auto（bash -> /bin/sh 回退） | bash | sh

# [hosts.gpu-workstation]
# ssh = "workstation"
# note = "2x RTX 4090 24GB, /data NVMe"
# [hosts.gpu-workstation.gpu]
# devices = [0, 1]
```

### 3. 可选：为仓库绑定一台或多台隔离主机（零仓库污染）

```bash
remote-run bind --scope repo --host builder \
  --note "Prebuilt project toolchain & data root" \
  --path /opt/envs/proj/bin \
  --env DATASET_DIR=/srv/datasets/v2

# 为同一仓库再挂第二台主机槽位（保留原 default_host，除非显式传 --default）
remote-run bind --scope repo --host gpu-workstation --gpus 0,1 \
  --note "Project env at /srv/envs/proj, datasets at /srv/datasets/v2" \
  --path /srv/envs/proj/bin \
  --env DATASET_DIR=/srv/datasets/v2

remote-run config --pretty
remote-run doctor --all --check-path env:DATASET_DIR --pretty
```

### 4. 接入 Claude Code / Codex / Antigravity (`agy`)

```bash
mkdir -p ~/.agents/skills ~/.claude/skills
ln -sfn ~/remote-run/skills/remote-run ~/.agents/skills/remote-run
ln -sfn ~/remote-run/skills/remote-run ~/.claude/skills/remote-run

claude mcp add -s user remote-run -- ~/.local/bin/remote-run-mcp
codex mcp add remote-run -- ~/.local/bin/remote-run-mcp
agy mcp add remote-run ~/.local/bin/remote-run-mcp
```

> **Codex MCP 提示**：Codex 默认剥离 stdio MCP 子进程环境变量；如使用 `ssh-agent`，请在 `~/.codex/config.toml` 的 `[mcp_servers.remote-run]` 下添加 `env_vars = ["SSH_AUTH_SOCK"]`。

### 5. 跨语言执行、数据同步与直连 Shell

```bash
remote-run exec --follow -- cargo test
remote-run exec --follow -- go test ./...
remote-run exec --follow -- cmake --build build
remote-run exec --host gpu-workstation --gpus 0,1 --if-busy fail --timeout 3600 -- python -u run.py
remote-run exec --no-gpu -- pytest -q
remote-run push ./bundle.tar.gz datasets/v1.tar.gz
remote-run pull ./shared-out --repo . --shared-path datasets/v1.tar.gz
remote-run pull <run_id> ./pulled-run --path build/summary.json

# 直连 Shell 平面：不同步、不启动 worker、不写托管 root
remote-run shell --host builder "cd /var/log && grep -h error app.log | tail"
remote-run shell --host builder --session ops --json "export MODE=debug; cd /srv && pwd"
remote-run shell --host builder --cwd /tmp --timeout 30 "uname -a"
remote-run session list --scope shell --host builder
remote-run session reset ops --scope shell --host builder
```

跨机数据：先 `pull` 再 `push`，或在主机间直接使用 `rsync` / `remote_shell`。

**路由规则**：`remote_shell` / `remote-run shell` 用于主机级只读或临时 Shell 操作（正常 POSIX 成功路径 1 次 SSH，仅 `auto` bash→`/bin/sh` 回退或 Windows 探测时有界额外探测；零远端文件；可选本机持久化 `cwd`/`env`/`umask`）；`remote_exec` / `remote-run exec` 负责托管项目工作区、同步、GPU/工作区锁、artifacts 与持久运行。显式 `shell --cwd` 指向 `<root>/{projects,runs,locks,sessions,cache}` 会在本地（含 `~/` 与绝对路径别名）被拒绝，并在远端 wrapper 解析 `$HOME`/物理路径后再次校验，作为路由提示而非沙箱。`remote_shell` 超时是硬性本机墙钟截止，仅终止本机 SSH 客户端进程组（尽力发送远端 SIGHUP；脱离终端/nohup 的远端进程可能存活，需要强制远端 PGID 清理时使用 `remote_exec --timeout`）。

完整 CLI / MCP / Schema / 终态与多机一致性规范见 [docs/usage.md](docs/usage.md)，Agent 引导流程见 [skills/remote-run/references/onboarding.md](skills/remote-run/references/onboarding.md) 与 [skills/remote-run/references/schema-and-setup.md](skills/remote-run/references/schema-and-setup.md)。
