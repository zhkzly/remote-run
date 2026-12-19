# remote-run

[English](README.md) | **简体中文**

[![Python 3.11+ 本机 / 3.8+ 远端](https://img.shields.io/badge/python-3.11%2B%20local%20%7C%203.8%2B%20remote-blue.svg)](https://www.python.org/downloads/)
[![零第三方依赖](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen.svg)](pyproject.toml)
[![Agent Skill](https://img.shields.io/badge/Agent%20Skill-SKILL.md-orange.svg)](skills/remote-run/SKILL.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey.svg)](LICENSE)

> **在本机用 Claude Code / Codex / Antigravity（`agy`）写代码，透明卸载到远端 Linux / WSL2 GPU 主机执行 —— 远端零安装、零第三方依赖。**

你的笔记本已经拥有编辑器、AI Coding Agent、Git 历史和 SSH 凭据，而算力在远端 Linux/WSL2 GPU 机器上。`remote-run` 通过 **9 动词双模 CLI**（终端默认输出紧凑人类表格、状态卡与单连接实时日志流；全命令支持 `--json` / `REMOTE_RUN_FORMAT=json` 供 Agent 确定性调用）和**内置 Agent Skill**（零常驻 MCP Schema 上下文开销）把两端安全连接起来。

---

## 为什么选择 `remote-run`？

| 能力 | `remote-run` | 手写 `ssh` + `rsync` | VS Code Remote-SSH | SkyPilot / Modal / Slurm |
| --- | --- | --- | --- | --- |
| 远端是否需预装 | **零安装**（内存动态投递 Py3.8+ worker） | 零安装 | 远端 Server（~300 MB） | 云端守护 / 集群调度器 |
| 本机 Agent 与凭据留本地 | **是**（密钥不离本机） | 是 | 编辑器与插件迁往远端 | 视平台而定 |
| 安全清单同步 + 幽灵文件清理 | **是**（`sync_manifest_sha256`、活跃作业保护） | 手工易误删 | 远端实时 FS | 任务级打包上传 |
| 断线保活、实时日志与 GPU 锁 | **是**（`tmux` + UUID 排序 `flock` + 进程组超时） | 手工拼装 | 手工管理 | 支持（云/集群） |
| 零配置直连 `~/.ssh/config` | **是**（Day-0 `--host <alias>`） | 是 | 是 | 否 |
| 直连 Shell + 交互 PTY + 隧道 | **是**（`ssh` 与仅回环 `tunnel`） | 需分开操作 | 内置 | 部分支持 |

---

## 安装

**前置依赖**
- **本机**：Linux 或 macOS，Python 3.11+，`ssh`、`rsync`（建议配合 Git）。
- **远端 Linux / WSL2 主机**：可用免交互 SSH（`ssh -o BatchMode=yes <target> true`）。托管 `run` 需要 Python 3.8+、`bash`、`tmux`、`rsync`；仅跑直连 `remote-run ssh` 命令只需 POSIX `/bin/sh`。

```bash
# 方式 A：uv tool / pipx 安装（纯标准库，wheel 内置 Agent Skill）
uv tool install git+https://github.com/zhkzly/remote-run.git

# 方式 B：从本地仓库链接
git clone https://github.com/zhkzly/remote-run.git ~/remote-run
mkdir -p ~/.local/bin
ln -sf ~/remote-run/bin/remote-run ~/.local/bin/remote-run

# 显式安装 Agent Skill 到 Claude Code / Codex / Antigravity
remote-run skill install
```

*（仓库根目录同时提供 [.claude-plugin/plugin.json](.claude-plugin/plugin.json)，可直接被 Claude Code 插件机制识别。）*

---

## 渐进式上手（Tier 0 → Tier 3）

### Tier 0 — Day-0 零配置（30 秒直跑，不写任何配置文件）

直接复用 `~/.ssh/config` 中的别名或 `user@host`：

```bash
# 直连执行主机命令（零远端文件、不启动 worker）
remote-run ssh my-gpu-box -- nvidia-smi

# 同步当前项目并实时流式查看远端执行输出
remote-run run --host my-gpu-box -- pytest -q

# 打开仅回环（127.0.0.1）TensorBoard / Jupyter 端口转发
remote-run tunnel my-gpu-box 6006
```

### Tier 1 — 保存一台常用主机（开启 GPU 锁与多机健康检查）

```bash
# 只读探测并自动写入检测到的 GPU、磁盘与工具链到 ~/.config/remote-run/hosts.toml
remote-run host probe my-gpu-box
remote-run host add my-gpu-box --probe --name gpu01 --default

# 并发查看全部已配置主机的实时资源与健康度
remote-run host doctor --all
```

### Tier 2 — 绑定项目环境（零仓库污染）

```bash
# 为当前仓库（自动覆盖所有 Git worktree）绑定主机、GPU 与远端 venv
remote-run bind gpu01 --gpus 0 --venv /opt/envs/myproj --env DATA_DIR=/data/v2

# 实时运行、打标签、查看列表、流式日志、取消与原子拉取产物
remote-run run --label train-v1 --timeout 3600 -- python -u train.py
remote-run ps                                # 默认只看当前仓库作业（--all 查看全集群）
remote-run logs train-v1 -f                  # 单连接实时日志流（也支持 `logs last`）
remote-run cancel last                       # SIGTERM -> SIGKILL 远端进程组清理
remote-run pull train-v1                     # 原子拉取产物到 ./<run_id>/
remote-run ssh                               # 交互式 PTY 直达远端已同步工作区
```

### Tier 3 — 多机协作、共享数据与 AI Agent 自动化

```bash
# 上传被 gitignore 的数据集到跨 worktree 共享目录 $REMOTE_RUN_SHARED
remote-run push ./dataset.tar.gz datasets/v2.tar.gz
remote-run pull shared:datasets/v2.tar.gz ./local-copy

# 为同一仓库挂第二台主机并并发比对可用资源
remote-run bind gpu02 --gpus 0,1 --venv /srv/envs/myproj
remote-run host doctor --all --check-path env:DATA_DIR
remote-run run --host gpu02 --if-busy fail -d -- python -u train.py

# AI Coding Agent 专用结构化 JSON 模式（全命令支持 --json / REMOTE_RUN_FORMAT=json）
remote-run host doctor --all --json
remote-run run --host gpu01 --wait 15 --json -- pytest -q
remote-run logs last --wait --json
```

---

## 文档索引

- [docs/usage.md](docs/usage.md) — 完整 9 动词 CLI、双模输出、退出码、三层配置、直连 Shell 平面与多机一致性规范。
- [docs/architecture.md](docs/architecture.md) — 核心模块架构与远端 4 级隔离目录树。
- [skills/remote-run/SKILL.md](skills/remote-run/SKILL.md) — 紧凑 Agent Skill 速查表（附 [onboarding.md](skills/remote-run/references/onboarding.md) 与 [schema-and-setup.md](skills/remote-run/references/schema-and-setup.md)）。
- [examples/hosts.example.toml](examples/hosts.example.toml) 与 [examples/project.example.toml](examples/project.example.toml) — 带注释的 v2 配置示例。
