[English](README.md) | 简体中文

# remote-run

**面向开发者与 AI Coding Agent（Claude Code、Codex、OpenCode）的零远端安装 OpenSSH GPU/CPU 计算卸载工具。**

代码编辑、Git 历史、Worktree 和密钥完全留在本地笔记本；通过原生 OpenSSH 将训练、评测和测试稳定卸载到任意 Linux 或 WSL2 GPU 服务器。

![Python 3.11+ local](https://img.shields.io/badge/local-Python%203.11%2B-3776AB?logo=python&logoColor=white)
![Remote Python 3.8+](https://img.shields.io/badge/remote-Python%203.8%2B-4B8BBE)
![Zero dependencies](https://img.shields.io/badge/deps-zero%20(stdlib)-2ea44f)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)
![Release v3.0.3](https://img.shields.io/badge/release-v3.0.3-orange)

> **v3.0.0**：彻底简化为双文件 TOML 配置（`~/.config/remote-run.toml` + `.remote-run[.local].toml`），支持 `--gpu auto[:N]` 原子选卡锁、直连工作区的原生 `ssh` 与回环 `tunnel`、无静默截断 `pull` 以及非 TTY 自动 JSON 输出。从 v2 升级请看 [v3 迁移指南](docs/v3-migration.md)。

## 10 秒看效果

```text
$ remote-run status
gpu1 * (gpu1)  ready  [CPU:16, RAM:58.2/64.0G, Disk:412.5G free]
  workspace: ~/.local/share/remote-run-v3/projects/my-llm/workspaces/default (synced)  venv:.venv [ok]
GPU  Model                      VRAM Free      Util  Lock  Runs
0    NVIDIA GeForce RTX 4090    23.4/24.0 GiB  0%    free  -
1    NVIDIA GeForce RTX 4090    23.1/24.0 GiB  3%    free  -

$ remote-run run --gpu auto --label sft-v2 -- python train.py --epochs 3
[r-20261220-101500-a1b2c3] completed  host=gpu1  gpus=0  exit=0  elapsed=12m08s

$ remote-run pull outputs/best.pt        # 原子拉回本地仓库，无 10 MiB 截断
$ remote-run ssh                         # 直达已同步工作区并激活 venv
$ remote-run tunnel 6006                 # 仅绑定 127.0.0.1 的本地回环转发
```

## 为什么不用裸 `ssh` / `scp` / `tmux`？

| 常见痛点 | 裸 `ssh` / `scp` / `tmux` | `remote-run` v3 |
| :--- | :--- | :--- |
| **代码同步与密钥保护** | 手拼 `rsync`/`scp`，容易误传 `.env` 或覆盖远端数据 | 基于 Git manifest 增量同步；硬排除 `.env*`/越界软链；活跃任务保护与幽灵文件清理 |
| **多 Worktree 并行实验** | 手动维护远端目录，多分支极易互踩 | Linked worktree 自动共享配置，并按分支隔离远端工作区 |
| **多任务撞卡 OOM** | 靠 `nvidia-smi` 肉眼抢卡，随时撞车 | `flock` 原子 GPU 锁 + `--gpu auto[:N]`（按空闲显存优先）；默认遇忙快速失败，`--queue` 可选排队 |
| **断线中断与残留显存** | SSH 超时直接杀任务，孤儿进程占满显存 | 原生 `tmux` 脱离会话运行；`cancel` 按 PGID 清空整棵进程树后再释放锁 |
| **环境激活与密钥注入** | 反复拼接 shell 字符串，密钥容易进 `ps` / argv | 自动激活 `venv`；`-e VAR` 经 SSH stdin 注入（不进 argv/`ps`）——`ssh` 用后即删 `0600` 临时文件，`run` 存于 `0600` 权限 `request.json` |
| **人类与 AI Agent 双模** | 杂乱文本与提示横幅混在一起，难以解析 | TTY 彩色表格（兼容 `NO_COLOR`）；非 TTY 自动输出统一 JSON 信封 `{"ok","status","data","next","error"}` |

## 工作原理

```mermaid
flowchart LR
    L["Laptop (Editor / Git / Secrets / Claude Code & Codex)"] -->|"OpenSSH ControlMaster + rsync"| R["Remote Linux / WSL2 (Ephemeral 52 KB Py3.8+ bundle · flock GPU locks · tmux · Isolated Workspaces)"]
```

远端零安装、零常驻守护进程：每次 RPC 通过 stdin 临时投递纯标准库 Python 3.8+ bundle（`python3 -I -B` 执行），长任务托管在原生 `tmux` 并受 `flock` GPU 锁隔离。

## 30 秒安装

```bash
# 推荐（uv）
uv tool install git+https://github.com/zhkzly/remote-run.git

# 或 pipx
pipx install git+https://github.com/zhkzly/remote-run.git

# 或源码软链（零额外环境）
git clone https://github.com/zhkzly/remote-run.git
ln -sf "$PWD/remote-run/bin/remote-run" ~/.local/bin/remote-run
```

**接入 AI Coding Agent（Claude Code / Codex / OpenCode）：**

```bash
remote-run skill install
```

仅安装单个 **2.4 KB** 的 [SKILL.md](skills/remote-run/SKILL.md)，零上下文膨胀；Agent 在非 TTY 下调用时自动返回严格 JSON 与 `0/1/2` 退出码。

## 快速上手

```bash
# 1. 初始化向导（只读读取 ~/.ssh/config 并自动探测 GPU）
remote-run init
# 或非交互式：
remote-run init --host gpu1 --venv .venv

# 2. 查看多机或单机 GPU、显存、锁状态与内存/磁盘
remote-run status              # 支持 `remote-run status -w` / `remote-run status -a`

# 3. 同步代码并运行（前台或后台）
remote-run run --gpu auto -- python train.py
remote-run run -d --gpu auto --label exp1 -- python train.py
remote-run logs -f exp1

# 4. 拉回产物、进入远端工作区或转发回环端口
remote-run pull outputs/best.pt
remote-run ssh
remote-run tunnel 6006
```

## 简洁双文件配置（`CLI > Project > Host`）

彻底告别 SHA 哈希绑定和 `.gitignore` 污染。

**全局主机清单**（`~/.config/remote-run.toml`，权限 `0600`）：

```toml
default_host = "gpu1"

[hosts.gpu1]
ssh = "gpu1"                         # 可省略，默认同名 SSH alias
gpus = [0, 1]                        # 可省略以自动探测全部 GPU；[] 表示纯 CPU
path = ["~/.local/bin"]
```

**个人仓库覆盖**（`<repo>/.remote-run.local.toml`，通过 `remote-run init` 创建时自动写入 `.git/info/exclude`，linked worktree 自动继承）：

```toml
host = "gpu1"
venv = ".venv"

[hosts.gpu1]
gpus = "auto"
```

团队共享的同步规则与非敏感环境变量放在可提交的 `<repo>/.remote-run.toml` 中（禁止混入 `host`、`gpus`、`venv`、`workspace` 等个人键）。完整示例见 [examples/](examples/)。

## 安全边界设计

- **远端零常驻程序**：RPC 以 `python3 -I -B` 临时执行，不加载远端磁盘缓存或用户 site-packages。
- **密钥隔离**：默认硬排除 `.env`、`.env.local`、`.env.*`（保留 `.env.example`/`.env.sample`/`.env.template`）、`.ssh/`、`.gnupg/`、`.aws/`、`.kube/`、`.docker/`、`.netrc`、`.pypirc`、`.npmrc`、`.pki/` 和 `.remote-run.local.toml`，并禁止 `push`/`pull`；`-e VARNAME`（不带 `=VALUE`）仅通过 SSH stdin 注入（不进 argv/`ps`）：`ssh` 写入即用即删的 `0600` 临时文件，`run` 存于 `0600` 权限的 `<root>/runs/<run_id>/request.json` 直至 `clean --apply`。
- **软链与越界防御**：基于 repo fingerprint 所有权标记、`O_NOFOLLOW` 文件描述符校验与拒绝全局可写（`0o002`）日志保护同步、拉取和日志流。
- **加固 OpenSSH 与纯回环转发**：非交互 RPC 强制 `BatchMode=yes`、`ForwardAgent=no`、`ClearAllForwardings=yes`、`StrictHostKeyChecking=yes`；`tunnel` 会先用 `ssh -G` 校验 `~/.ssh/config` 未夹带额外转发规则，且仅绑定 `127.0.0.1`。

## 环境要求

- **本地**：Python 3.11+、OpenSSH `ssh`、`rsync`（零第三方 Python 依赖）。
- **远端**：Linux 或 WSL2，自带 Python 3.8+、`tmux`、`bash`、`flock`、`rsync`（GPU 主机需 `nvidia-smi`）。

## 更多文档

- [完整使用、工作流与配置手册](docs/usage.md)
- [架构与安全边界说明](docs/architecture.md)
- [v2 到 v3 迁移指南](docs/v3-migration.md)
- [Agent Skill（`SKILL.md`，2.4 KB）](skills/remote-run/SKILL.md)
- [配置示例](examples/remote-run.global.example.toml)

## 开源协议

[MIT](LICENSE)
