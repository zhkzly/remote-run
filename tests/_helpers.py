"""Shared test scaffolding with strict HOME/XDG isolation for remote-run v3."""
from __future__ import annotations

import os
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
CLI_PY = [sys.executable, "-B", str(ROOT / "remote_run.py")]

NVIDIA_SMI_MULTI_STUB = (
    "#!/bin/sh\n"
    "case \"$1\" in\n"
    "  --query-gpu=index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu*)\n"
    "    echo \"0, GPU-AAA0, Fake RTX 3090, 12288, 100, 11800, 0\"\n"
    "    echo \"1, GPU-BBB1, Fake RTX 4090, 24576, 200, 24000, 5\"\n"
    "    ;;\n"
    "  *)\n"
    "    echo \"0, GPU-AAA0, Fake RTX 3090, 12288\"\n"
    "    echo \"1, GPU-BBB1, Fake RTX 4090, 24576\"\n"
    "    ;;\n"
    "esac\n"
)


def make_e2e_env(base: Path, fake_bin: Path, xdg: Path) -> dict[str, str]:
    fake_home = base / "home"
    fake_home.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    for k in ("REMOTE_RUN_FORMAT", "NO_COLOR", "PYTHONPATH"):
        env.pop(k, None)
    env.update({
        "HOME": str(fake_home),
        "PATH": str(fake_bin) + os.pathsep + env.get("PATH", ""),
        "XDG_CONFIG_HOME": str(xdg),
        "XDG_CACHE_HOME": str(base / "xdg_cache"),
        "XDG_STATE_HOME": str(base / "xdg_state"),
        "REMOTE_RUN_SSH_CONTROL": "0",
    })
    return env


def make_exec(path: Path, body: str = "#!/bin/sh\necho ok\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


def git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TEMPLATE_DIR": "",
    }
    res = subprocess.run(["git", *args], cwd=repo, env=env, capture_output=True, text=True, check=True)
    return res.stdout.strip()


def init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    git(repo, "init", "-q", "-b", "main")
    (repo / "train.py").write_text("print('ok')\n", encoding="utf-8")
    git(repo, "add", "train.py")
    git(repo, "-c", "user.name=Test", "-c", "user.email=test@localhost", "commit", "-qm", "init")


FAKE_SSH_PY = r'''#!/usr/bin/env python3
import json, os, shlex, subprocess, sys

args = sys.argv[1:]
i = 0
while i < len(args):
    a = args[i]
    if a in ("-o", "-p", "-l", "-i", "-L"):
        i += 2
    elif a.startswith("-"):
        i += 1
    else:
        break
if i >= len(args):
    sys.exit(2)
host = args[i]
rest = args[i + 1:]
remote_cmd = rest[0] if len(rest) == 1 else shlex.join(rest)

log_p = os.environ.get("FAKE_SSH_LOG")
if log_p:
    fd = os.open(log_p, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps({"host": host, "cmd": remote_cmd}) + "\n").encode("utf-8"))
    finally:
        os.close(fd)

dead = {x for x in os.environ.get("FAKE_SSH_DEAD_HOSTS", "").split(",") if x}
if host in dead:
    sys.stderr.write(f"ssh: connect to host {host}: Connection timed out\n")
    sys.exit(255)

env = dict(os.environ)
env.pop("PYTHONPATH", None)
if os.environ.get("FAKE_SSH_HOME"):
    env["HOME"] = os.environ["FAKE_SSH_HOME"]
cwd = os.environ.get("FAKE_SSH_CWD") or None
proc = subprocess.run(["/bin/bash", "--noprofile", "--norc", "-c", remote_cmd], env=env, cwd=cwd)
sys.exit(proc.returncode)
'''


def install_fake_ssh_tmux(
    fake_bin: Path,
    remote_cwd: Path,
    tmux_state: Path,
    *,
    nvidia_stub: str = NVIDIA_SMI_MULTI_STUB,
) -> None:
    remote_cwd.mkdir(parents=True, exist_ok=True)
    tmux_state.mkdir(parents=True, exist_ok=True)
    make_exec(fake_bin / "ssh", FAKE_SSH_PY)
    make_exec(fake_bin / "nvidia-smi", nvidia_stub)
    make_exec(
        fake_bin / "tmux",
        f"""#!/usr/bin/env python3
import os, pathlib, signal, subprocess, sys
args = sys.argv[1:]
state = pathlib.Path({str(tmux_state)!r})
if args[:1] == ['new-session']:
    sess = args[args.index('-s') + 1]
    cwd = args[args.index('-c') + 1]
    cmd = args[args.index('--') + 1:]
    p = subprocess.Popen(cmd, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    (state / sess).write_text(str(p.pid))
    sys.exit(0)
if args[:1] == ['has-session']:
    sess = args[args.index('-t') + 1].lstrip('=')
    pf = state / sess
    if not pf.is_file():
        sys.exit(1)
    try:
        os.kill(int(pf.read_text().strip()), 0)
        sys.exit(0)
    except OSError:
        sys.exit(1)
if args[:1] == ['kill-session']:
    sess = args[args.index('-t') + 1].lstrip('=')
    pf = state / sess
    if pf.is_file():
        try:
            os.killpg(int(pf.read_text().strip()), signal.SIGTERM)
        except OSError:
            pass
    sys.exit(0)
if args[:1] == ['list-sessions']:
    for f in state.iterdir():
        try:
            os.kill(int(f.read_text().strip()), 0)
            print(f.name)
        except OSError:
            pass
    sys.exit(0)
sys.exit(0)
""",
    )
