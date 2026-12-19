"""Shared test scaffolding for the remote-run unittest suite."""
from __future__ import annotations

import os
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
CLI_PY = [sys.executable, "-B", str(ROOT / "remote_run.py")]

NVIDIA_SMI_STUB = (
    "#!/bin/sh\n"
    "case \"$1\" in\n"
    "  --query-gpu=index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu*)\n"
    "    echo \"0, GPU-0, Fake RTX, 12288 MiB, 100 MiB, 11800 MiB, 0 %\" ;;\n"
    "  *) echo \"0, GPU-0, Fake RTX, 12288 MiB\" ;;\n"
    "esac\n"
)


def make_e2e_env(base: Path, fake_bin: Path, xdg: Path) -> dict[str, str]:
    fake_home = base / "home"
    fake_home.mkdir(parents=True, exist_ok=True)
    return {
        **os.environ,
        "HOME": str(fake_home),
        "PATH": str(fake_bin) + os.pathsep + os.environ.get("PATH", ""),
        "XDG_CONFIG_HOME": str(xdg),
        "XDG_CACHE_HOME": str(base / "xdg_cache"),
        "XDG_STATE_HOME": str(base / "xdg_state"),
        "REMOTE_RUN_SSH_CONTROL": "0",
    }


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
    (repo / "main.rs").write_text("fn main() {}\n")
    git(repo, "add", "main.rs")
    git(repo, "-c", "user.name=Test", "-c", "user.email=test@localhost", "commit", "-qm", "init")


def repr_shell(text: str) -> str:
    return shlex.quote(text)


FAKE_SSH_BODY = r'''#!/usr/bin/env python3
import json, os, re, subprocess, sys
args = sys.argv[1:]
i = 0
while i < len(args):
    a = args[i]
    if a in ("-o", "-p", "-l", "-i"):
        i += 2
    elif a.startswith("-"):
        i += 1
    else:
        break
if i >= len(args):
    sys.exit(2)
host = args[i]
remote_cmd = " ".join(args[i + 1:])
log = os.environ.get("FAKE_SSH_LOG")
if log:
    fd = os.open(log, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps({"host": host, "cmd": remote_cmd}) + "\n").encode("utf-8"))
    finally:
        os.close(fd)
def hset(name):
    return {x for x in os.environ.get(name, "").split(",") if x}
env = dict(os.environ)
if host in hset("FAKE_SSH_DEAD_HOSTS"):
    sys.stderr.write("ssh: connect to host %s port 22: Connection timed out\n" % host)
    sys.exit(255)
if host in hset("FAKE_SSH_WINDOWS_HOSTS"):
    if remote_cmd in ("/bin/sh", "bash --noprofile --norc") or remote_cmd.startswith("bash "):
        if os.environ.get("FAKE_SSH_WINDOWS_NOTFOUND") == "1":
            sys.stderr.write("%s: not found\n" % remote_cmd.split()[0])
            sys.exit(127)
        sys.stderr.write("'%s' is not recognized as an internal or external command\n" % remote_cmd.split()[0])
        sys.exit(1)
    if remote_cmd == "echo %OS%":
        if os.environ.get("FAKE_WINDOWS_DEFAULT_SHELL", "cmd") == "cmd":
            sys.stdout.write("Windows_NT\r\n")
        else:
            sys.stdout.write("%OS%\r\n")
        sys.exit(0)
    if remote_cmd == "cmd /c echo %OS%":
        if os.environ.get("FAKE_SSH_WINDOWS_NO_CMD") == "1":
            sys.stderr.write("'cmd' is not recognized as an internal or external command\n")
            sys.exit(1)
        sys.stdout.write("Windows_NT\r\n")
        sys.exit(0)
    if remote_cmd == "cmd /c ver":
        if os.environ.get("FAKE_SSH_WINDOWS_NO_CMD") == "1":
            sys.stderr.write("'cmd' is not recognized as an internal or external command\n")
            sys.exit(1)
        sys.stdout.write("\r\nMicrosoft Windows [Version 10.0.19045.0]\r\n")
        sys.exit(0)
    if remote_cmd == r"reg query HKLM\SOFTWARE\OpenSSH /v DefaultShell":
        reg = os.environ.get("FAKE_WINDOWS_DEFAULT_SHELL_REG", "")
        if reg:
            paths = {
                "powershell": r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
                "pwsh": r"C:\Program Files\PowerShell\7\pwsh.exe",
                "cmd": r"C:\Windows\System32\cmd.exe",
                "gitbash": r"C:\Program Files\Git\bin\bash.exe",
            }
            sys.stdout.write("HKEY_LOCAL_MACHINE\\SOFTWARE\\OpenSSH\r\n    DefaultShell    REG_SZ    %s\r\n" % paths.get(reg, reg))
            sys.exit(0)
        sys.stderr.write("ERROR: The system was unable to find the specified registry key or value.\r\n")
        sys.exit(1)
    if remote_cmd.startswith("powershell "):
        if os.environ.get("FAKE_WINDOWS_POWERSHELL", "1") == "0":
            sys.stderr.write("'powershell' is not recognized\n")
            sys.exit(1)
        sys.stdout.write("5.1.19041.0\r\n")
        sys.exit(0)
    if remote_cmd.startswith("pwsh "):
        if os.environ.get("FAKE_WINDOWS_PWSH", "0") == "1":
            sys.stdout.write("7.4.1\r\n")
            sys.exit(0)
        sys.stderr.write("'pwsh' is not recognized\n")
        sys.exit(1)
    sys.stderr.write("unexpected windows command: %s\n" % remote_cmd)
    sys.exit(2)
if host in hset("FAKE_SSH_NO_BASH_HOSTS") and remote_cmd == "bash --noprofile --norc":
    sys.stderr.write("/bin/sh: 1: bash: not found\n")
    sys.exit(127)
if host in hset("FAKE_SSH_MINIMAL_HOSTS"):
    env["PATH"] = os.environ.get("FAKE_SSH_MINIMAL_PATH", "")
if host in hset("FAKE_SSH_MSYS_HOSTS"):
    env["PATH"] = os.environ.get("FAKE_SSH_MSYS_BIN", "") + os.pathsep + env.get("PATH", "")
if os.environ.get("FAKE_SSH_HOME"):
    env["HOME"] = os.environ["FAKE_SSH_HOME"]
def _extract_nonce(raw):
    m = re.search(rb"__RRv1:P:([0-9a-f]{32})", raw)
    if m:
        return m.group(1)
    m1 = re.search(rb"__RR_N1='([0-9a-f]+)'", raw)
    m2 = re.search(rb"__RR_N2='([0-9a-f]+)'", raw)
    return (m1.group(1) + m2.group(1)) if (m1 and m2) else None
if host in hset("FAKE_SSH_MID_DROP_HOSTS"):
    data = sys.stdin.buffer.read()
    nonce = _extract_nonce(data)
    if nonce:
        sys.stdout.buffer.write(
            b"__RRv1:P:" + nonce + b"\n"
            + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\n'
        )
        sys.stdout.buffer.flush()
    sys.stderr.write("Connection reset by peer\n")
    sys.exit(255)
if host in hset("FAKE_SSH_PARTIAL_TRAILER_HOSTS"):
    data = sys.stdin.buffer.read()
    nonce = _extract_nonce(data)
    if nonce:
        sys.stdout.buffer.write(
            b"__RRv1:P:" + nonce + b"\n"
            + b'{"v":1,"baseline_env_len":0,"env_state":"disabled"}\n'
            + b"__RRv1:E:" + nonce + b"\n"
            + b'{"v":1,"exit":0'
        )
        sys.stdout.buffer.flush()
    sys.exit(0)
if os.environ.get("FAKE_SSH_ENV0_FAIL") == "1":
    env["PATH"] = os.environ.get("FAKE_SSH_ENV0_PATH", "") + os.pathsep + env.get("PATH", "")
cwd = os.environ.get("FAKE_SSH_CWD") or None
p = subprocess.run(["/bin/sh", "-c", remote_cmd], env=env, cwd=cwd)
sys.exit(p.returncode)
'''


def install_fake_ssh(fake_bin: Path) -> Path:
    return make_exec(fake_bin / "ssh", FAKE_SSH_BODY)


def install_fake_ssh_tmux(fake_bin: Path, remote_cwd: Path, tmux_state: Path) -> None:
    remote_cwd.mkdir(parents=True, exist_ok=True)
    tmux_state.mkdir(parents=True, exist_ok=True)
    make_exec(
        fake_bin / "ssh",
        "#!/bin/sh\n"
        "while [ $# -gt 0 ]; do\n"
        "  case \"$1\" in\n"
        "    -o|-p|-l|-i) shift 2 ;;\n"
        "    -*) shift ;;\n"
        "    *) break ;;\n"
        "  esac\n"
        "done\n"
        "[ $# -gt 0 ] || exit 2\n"
        "shift\n"
        "unset PYTHONPATH\n"
        f"cd {shlex.quote(str(remote_cwd))} || exit 1\n"
        "exec /bin/sh -c \"$*\"\n",
    )
    make_exec(
        fake_bin / "tmux",
        f"#!/usr/bin/env python3\n"
        f"import os, pathlib, subprocess, sys\n"
        f"args = sys.argv[1:]\n"
        f"state = pathlib.Path({str(tmux_state)!r})\n"
        f"if args[:1] == ['new-session']:\n"
        f"    sess = args[args.index('-s') + 1]\n"
        f"    cwd = args[args.index('-c') + 1]\n"
        f"    cmd = args[args.index('--') + 1:]\n"
        f"    p = subprocess.Popen(cmd, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)\n"
        f"    (state / sess).write_text(str(p.pid))\n"
        f"    sys.exit(0)\n"
        f"if args[:1] == ['has-session']:\n"
        f"    sess = args[args.index('-t') + 1].lstrip('=')\n"
        f"    pf = state / sess\n"
        f"    if not pf.is_file(): sys.exit(1)\n"
        f"    try:\n"
        f"        os.kill(int(pf.read_text().strip()), 0)\n"
        f"        sys.exit(0)\n"
        f"    except OSError:\n"
        f"        sys.exit(1)\n"
        f"if args[:1] == ['list-sessions']:\n"
        f"    for f in state.iterdir():\n"
        f"        try:\n"
        f"            os.kill(int(f.read_text().strip()), 0)\n"
        f"            print(f.name)\n"
        f"        except OSError:\n"
        f"            pass\n"
        f"    sys.exit(0)\n"
        f"sys.exit(0)\n",
    )
