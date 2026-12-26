[English](README.md) | 简体中文

# remote-run

**面向开发者与 AI Coding Agent（Claude Code、Codex、OpenCode）的零远端安装 OpenSSH GPU 算力卸载与确定性优先级排队工具。**

可以把它理解为走原生 OpenSSH 的「零守护进程 mini-Slurm + manifest `rsync` + `tmux`」—— 代码编辑、Git 历史、Worktree 和密钥完全留在本地笔记本，把训练、评测与过夜实验稳定卸载到任意 Linux 或 WSL2 GPU 机器。

![本地 Python 3.11+](https://img.shields.io/badge/local-Python%203.11%2B-3776AB?logo=python&logoColor=white)
![远端 Python 3.8+](https://img.shields.io/badge/remote-Python%203.8%2B-4B8BBE)
![零依赖](https://img.shields.io/badge/deps-zero%20(stdlib)-2ea44f)
![平台支持](https://img.shields.io/badge/platforms-macOS%20%C2%B7%20Linux%20%C2%B7%20WSL2%20%E2%86%92%20Linux%20%C2%B7%20WSL2-6e7681)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)
![Release v3.1.0](https://img.shields.io/badge/release-v3.1.0-orange)

## 10 秒看效果

![remote-run v3.1 终端演示](assets/demo.gif)

提交后合盖休眠或关机都不影响远端 `tmux` 运行：排队任务会按严格的 `(-priority, queue_seq)` 顺序自动接力，开机后直接 `remote-run ps` / `logs` / `pull` 接回结果。

## 为什么不用裸 `ssh` / `scp` / `tmux`？

| 常见痛点 | 裸 `ssh` / `scp` / `tmux` | `remote-run` v3.1 |
| :--- | :--- | :--- |
| **撞卡 OOM 与过夜排队** | 靠 `nvidia-smi` 肉眼抢卡，随时撞车或手动盯梢串行实验 | `flock` 原子 GPU 锁 + `--gpu auto[:N]`（按空闲显存优先）；默认遇忙快速失败，加 `--queue [--priority low\|normal\|high\|N]` 零守护进程确定性排队 |
| **代码同步与密钥泄漏** | 手拼 `rsync`/`scp`，容易误传 `.env` 或覆盖远端 checkpoint | 基于 Git manifest 增量同步；硬排除 `.env*`/凭证/越界软链；活跃任务保护、幽灵文件清理，支持 `[sync].preserve` + `exclude` |
| **多 Worktree 并行实验** | 手动维护远端目录，多分支极易互踩 | Linked worktree 自动继承 `.remote-run.local.toml`，按分支隔离远端工作区，大数据集共用 `shared/` |
| **断线中断与残留显存** | SSH 超时直接杀任务，孤儿进程占满显存 | 原生 `tmux` 脱离会话运行，本地关机不断连；`cancel` 按 PGID 清空整棵进程树后再释放锁 |
| **环境、stdin 与拉回产物** | 反复拼接 shell 字符串，密钥进 `ps`/argv，手动 `scp` | 自动激活 `venv` 与 `path`；`-e VAR` 经 stdin 注入（不进 argv/`ps`）；`ssh -- <cmd>` 透传本地 stdin/heredoc；原子 `pull --exclude PAT` 无静默截断 |
| **人类与 AI Agent 双模** | 杂乱文本与 SSH 横幅混在一起，难以稳定解析 | TTY 彩色表格（兼容 `NO_COLOR`）；非 TTY 自动输出统一 JSON 信封 `{"ok","status","data","next","error"}`，严格 `0/1/2` 退出码与 **2.4 KB** 单文件 `SKILL.md` |

## 工作原理

```mermaid
flowchart LR
    L["Laptop (Editor · Git · Secrets · Claude Code / Codex / OpenCode)"] -->|"OpenSSH ControlMaster + rsync"| R["Remote Linux / WSL2 (Ephemeral 53.5 KB Py3.8+ bundle · flock GPU locks · Priority Queue · tmux · Isolated Workspaces)"]
```

远端零安装、零常驻守护进程：每次 RPC 通过 stdin 临时投递纯标准库 Python 3.8+ bundle（`python3 -I -B` 执行），长任务托管在原生 `tmux` 中，由内核 `flock` GPU 锁与崩溃自清理轮次闸门自动协调接力。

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

仅安装单个 **2.4 KB** 的 [SKILL.md](skills/remote-run/SKILL.md)（同时内置 [.claude-plugin/plugin.json](.claude-plugin/plugin.json) 插件清单），零上下文膨胀；Agent 在非 TTY 下调用时自动返回严格 JSON 与 `0/1/2` 退出码。

## 快速上手

```bash
# 1. 初始化向导（只读读取 ~/.ssh/config 并自动探测 GPU）
remote-run init
# 或非交互式：
remote-run init --host gpu1 --venv .venv

# 2. 查看多机或单机 GPU、显存、锁状态与内存/磁盘
remote-run status              # 支持 `remote-run status -w` / `remote-run status -a`

# 3. 同步代码并运行（前台、后台，或遇忙按优先级自动排队）
remote-run run --gpu auto -- python train.py
remote-run run -d --gpu auto --label sft-v2 -- python train.py
remote-run run -d --gpu 0 --queue --priority high --label eval -- python eval.py
remote-run ps                  # 清晰展示 `queued #1(high)`、`queued #2`、`running`
remote-run logs -f sft-v2

# 4. 拉回产物（支持 glob 排除）、直连工作区或转发回环端口
remote-run pull --exclude '*.tmp' outputs/best.pt
remote-run ssh                 # 也支持 `remote-run ssh -- python - <<'PY'` 管道/heredoc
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

- **本地**：macOS、Linux 或 WSL2，自带 Python 3.11+、OpenSSH `ssh`、`rsync`（零第三方 Python 依赖；原生 Windows 本地客户端暂不支持）。
- **远端**：Linux 或 WSL2，自带 Python 3.8+、`tmux`、`bash`、`flock`、`rsync`（GPU 主机需 `nvidia-smi`）。

## 更多文档

- [完整使用、工作流与配置手册](docs/usage.md)
- [架构与安全边界说明](docs/architecture.md)
- [Agent Skill（`SKILL.md`，2.4 KB）](skills/remote-run/SKILL.md)
- [配置示例](examples/remote-run.global.example.toml)
- [从 v2 升级？v3 迁移指南](docs/v3-migration.md)
- [参与贡献](CONTRIBUTING.md)

## 开源协议

[MIT](LICENSE)
