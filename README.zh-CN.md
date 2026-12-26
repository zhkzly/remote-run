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

## 相比裸 `ssh`、Remote-SSH 与 Claude / Codex 远端模式有什么区别？

| 对比维度 | 裸 `ssh` / `rsync` / `tmux` | Remote-SSH / 直接在 GPU 机跑 Claude Code·Codex / 云端沙箱 | `remote-run` v3.1（本地 Agent + 远端算力） |
| :--- | :--- | :--- | :--- |
| **代码、Git、API Key 与 MCP 在哪** | 留在本地，但手拼 `rsync` 极易漏传 `.env` 或覆盖远端 checkpoint | **留在远端或云端**——每台算力机都要装 Agent、配代理/API Key/Git 密钥/MCP（实验室/共享机往往不通外网或不安全）；云端沙箱（如 Codex Cloud）无法访问你的本地显卡与私有数据 | **严格留在本地笔记本**——远端零安装 Agent 与依赖；硬排除 `.env*`/凭证；`-e VAR` 仅走 SSH stdin 注入 |
| **多算力机切换与多 Worktree 并行** | 手动维护远端目录，多分支极易互踩 | 一个会话绑死一台服务器；在台式机 / 实验室机 / WSL2 / 租卡机之间切换要反复同步仓库和重开 Agent 会话 | **一套本地仓库 + Worktree 调度任意主机**（`--host gpu1\|gpu2`）；Linked worktree 自动按分支隔离远端工作区并共用 `shared/` 数据 |
| **撞卡 OOM 与过夜排队** | 靠 `nvidia-smi` 肉眼抢卡，随时撞车或手动盯梢串行实验 | 没有 GPU 锁和排队——多个 Agent 会话或并行实验同时跑在同一台机器上会互相抢占 `cuda:0` 导致 OOM | **`flock` 原子 GPU 锁 + `--gpu auto[:N]`**（按空闲显存优先）；默认遇忙快速失败，加 **`--queue [--priority low\|normal\|high\|N]`** 零守护进程严格排队 |
| **合盖断连与残留显存** | SSH 断线直接杀任务，孤儿进程占满显存 | 合盖或网络波动容易打断远端 Agent 会话（除非手动套 `tmux`），强杀后子进程易残留显存 | **脱离式 `tmux` + 整棵 PGID 树 `cancel`**——提交后直接合盖/关机，开机 `ps`/`logs`/`pull` 随时接回；取消先清干净子进程再放锁 |
| **Agent 稳定性与 Token 消耗** | Agent 频繁浪费轮次拼接脆弱的 `ssh`/`rsync` 引号转义并解析杂乱输出 | 交互自由，但受限于远端网络环境且缺少结构化状态协议 | **非 TTY 自动 JSON（`0/1/2` 退出码）+ 2.4 KB 单文件 `SKILL.md`**——查卡/排队/等结果/拉产物一步到位；`ssh -- <cmd>` 透传 stdin/heredoc；原子 `pull --exclude PAT` |

**怎么选最合适：**
- **选 `remote-run`**：你的编辑器、Git、网络代理、MCP 工具与 AI Agent（Claude Code / Codex / OpenCode）都在本地笔记本上，只想把一台或多台个人台式机、WSL2 显卡机、实验室服务器或按小时租来的云 GPU 当成**零安装的算力后端**，且需要可靠的 GPU 防撞锁和过夜排队。
- **选 VS Code Remote-SSH / 直接在服务器上装 Claude Code·Codex**：你长期只在一台固定服务器开发、该机器能稳定直连模型 API，且不介意把源码、Git 密钥和 Agent 凭证全部放在服务器上。
- **选 Slurm / Kubernetes**：多人共享集群需要配额计费与抢占式调度（`remote-run` 刻意保持零守护进程，不替代集群调度器）。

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

**零配置直接试跑**——无需新建任何配置文件，直接复用 `~/.ssh/config` 里的主机别名或 `user@host`：

```bash
remote-run status gpu1
remote-run run --host gpu1 --gpu auto -- python train.py
```

**10 秒保存默认配置**（省去每次敲 `--host` 和手动激活 `venv`）：

```bash
# 1. 自动列出 ~/.ssh/config 主机，选编号回车即可（生成 ~/.config/remote-run.toml 与不入库的 .remote-run.local.toml）
remote-run init
# 或非交互式：remote-run init --host gpu1 --venv .venv

# 2. 查看 GPU、显存、锁状态与排队/运行任务
remote-run status              # 支持 `remote-run status -w` / `remote-run status -a`

# 3. 同步代码并运行（前台、后台，或遇忙按优先级自动排队）
remote-run run -d --gpu auto --label sft-v2 -- python train.py
remote-run run -d --gpu 0 --queue --priority high --label eval -- python eval.py
remote-run ps                  # 清晰展示 `queued #1(high)`、`queued #2`、`running`
remote-run logs -f sft-v2

# 4. 拉回产物（支持 glob 排除）、直连工作区或转发回环端口
remote-run pull --exclude '*.tmp' outputs/best.pt
remote-run ssh                 # 也支持 `remote-run ssh -- python - <<'PY'` 管道/heredoc
remote-run tunnel 6006
```

## 配置方式（全部可选）

初次体验零配置即可运行（`--host <ssh-alias>`）。运行 `remote-run init` 后会自动生成两份清晰易读的 TOML 配置，全局统一遵循 `CLI > Project > Host` 优先级（随时可用 `remote-run config` 查看合并结果）：

- **`~/.config/remote-run.toml`**（权限 `0600`）：全局主机清单（`default_host`、可选 `gpus` 白名单、`path`、`env`）。
- **`<repo>/.remote-run.local.toml`**（自动写入 `.git/info/exclude` 不污染 Git，linked worktree 自动继承）：当前仓库的个人 `host`、`venv` 与 `gpus` 覆盖。

<details>
<summary>展开查看可选 TOML 示例与团队共享同步规则（<code>.remote-run.toml</code>）</summary>

**全局主机清单**（`~/.config/remote-run.toml`）：

```toml
default_host = "gpu1"

[hosts.gpu1]
ssh = "gpu1"                         # 可省略，默认同名 SSH alias
gpus = [0, 1]                        # 可省略以自动探测全部 GPU；[] 表示纯 CPU
path = ["~/.local/bin"]
```

**个人仓库覆盖**（`<repo>/.remote-run.local.toml`，不入库）：

```toml
host = "gpu1"
venv = ".venv"

[hosts.gpu1]
gpus = "auto"
```

团队共享的同步规则（`[sync].exclude`、`preserve`、`shared`）与非敏感环境变量可按需放在可提交的 `<repo>/.remote-run.toml` 中（禁止混入 `host`、`gpus`、`venv`、`workspace` 等个人键）。完整示例见 [examples/](examples/) 与 [docs/usage.md](docs/usage.md)。

</details>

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
