# remote-run (v3)

**面向开发者与 AI Coding Agent 的零远端安装 OpenSSH GPU/CPU 计算卸载工具。**

代码编辑、Git 历史和本地密钥完全保留在本机，通过安全可控的 OpenSSH、精确 manifest 同步、`flock` GPU 锁和原生 `tmux` 后台执行将训练与计算无缝运行在远端 Linux/WSL2 主机上。

> **v3.0.0 重大重构**：采用双层简洁配置（`~/.config/remote-run.toml` + `.remote-run.toml` / `.remote-run.local.toml`），移除旧版 `bindings` / `shell` 状态机，新增 `--gpu auto[:N]`、`status [-w]`、原生目录 `pull`/`push`、免密钥 CLI 泄露的 `ssh` / `tunnel` 以及非 TTY 自动 JSON 信封输出。迁移详情见 [v3 迁移指南](docs/v3-migration.md)。

## 核心特性

- **零远端安装**：远端无需安装任何 pip 包或常驻守护进程，仅依赖 OpenSSH 与系统自带 Python 3.8+、`tmux`、`bash`、`flock`、`rsync`。
- **双文件配置体系（唯一优先级：`CLI > Project > Host`）**：
  - 全局主机目录：`~/.config/remote-run.toml`
  - 仓库团队配置：`<repo>/.remote-run.toml`（可提交 Git）与自动忽略的本地覆盖 `.remote-run.local.toml`（支持 `[hosts.<H>]` 分主机覆盖）。
- **GPU 自动挑选与硬隔离**：`--gpu auto` / `--gpu auto:N` 自动避开已锁定的 GPU 并按剩余显存挑选空闲卡；默认遇忙立即返回结构化 `busy`（可加 `--queue` 排队）；纯 CPU 任务强制设置 `CUDA_VISIBLE_DEVICES=""`。
- **精确同步、大数据推送与无静默截断拉取**：仅同步 Git 跟踪文件与受控未跟踪文件，防止与活跃任务冲突；`remote-run pull outputs/ckpt.pt` 原生支持从工作区、共享目录或 `--run` 产物中安全拉取（默认无 10 MiB 截断限制）。
- **直连工作区 Shell 与回环端口转发**：`remote-run ssh` 自动进入远端工作区并激活 `venv`（环境变量通过 `0600` 临时文件安全注入，不暴露在命令行参数中）；`remote-run tunnel 6006` 仅绑定 `127.0.0.1` 本地回环。
- **人机双模输出**：终端交互输出简洁表格与状态徽章（遵守 `NO_COLOR`/`TERM=dumb`）；管道/非 TTY 或 `--json` 自动输出统一 JSON 信封 `{"ok","status","data","next","error"}` 与严格 `0/1/2` 退出码。

## 快速上手

```bash
# 1. 向导式或脚本化初始化主机与项目本地覆盖
remote-run init
remote-run init --host gpu1 --venv .venv

# 2. 查看多机或单机 GPU、显存、锁状态与磁盘/内存概览
remote-run status
remote-run status -w

# 3. 同步代码并自动挑选空闲 GPU 执行
remote-run run --gpu auto -- python train.py

# 4. 后台提交并追踪日志
remote-run run -d --gpu auto --label exp1 -- python train.py
remote-run logs -f exp1

# 5. 将训练产出直接拉回本地工作区
remote-run pull outputs/checkpoint.pt

# 6. 进入远端已同步环境或建立回环隧道
remote-run ssh
remote-run tunnel 6006
```

## 更多文档

- [完整使用与配置手册](docs/usage.md)
- [架构与安全边界说明](docs/architecture.md)
- [v2 到 v3 迁移说明](docs/v3-migration.md)
- [Agent Skill](skills/remote-run/SKILL.md)（执行 `remote-run skill install` 安装）
