"""Worker execution runtime: sessions, lock ordering, PID-pinned wait/timeout, and job lifecycle."""
from __future__ import annotations

from contextlib import ExitStack, suppress
import fcntl
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from remote_run_local.core import (
    RESERVED_ENV_KEYS,
    SKIP_SESSION_ENV,
    SKIP_SESSION_PREFIXES,
    _has_other_pgid_members,
    check_env_map,
    expand_remote_path,
    identifier,
    kill_pgid,
    merge_env_delta,
    now,
    open_lock,
    owns_process,
    parse_env0,
    private_directory,
    process_identity,
    read_json,
    trusted_tool,
    write_json,
)
from remote_run_local.worker import gpu
from remote_run_local.worker.gpu import _any_gpu_lock_held
from remote_run_local.worker.probe import probe_executable
from remote_run_local.worker.runs import _kill_pinned_pgid, queue_holder_runs
from remote_run_local.worker.workspace import validate_remote_shared_dir
def session_file(root: Path, session_key: str) -> Path:
    return root / "sessions" / f"{session_key}.json"


def load_session(root: Path, session_key: str, fallback_cwd: str) -> tuple[str, dict[str, str], set[str]]:
    if not session_key:
        return fallback_cwd, {}, set()
    path = session_file(root, session_key)
    if path.is_symlink():
        raise ValueError("Symlink session metadata")
    if not path.is_file():
        return fallback_cwd, {}, set()
    data = read_json(path)
    cwd = data.get("cwd", fallback_cwd)
    if not isinstance(cwd, str) or not cwd or not Path(cwd).is_dir():
        cwd = fallback_cwd
    raw_env = {
        k: v for k, v in dict(data.get("env", {})).items()
        if k not in SKIP_SESSION_ENV and not k.startswith(SKIP_SESSION_PREFIXES)
    }
    raw_unset = {
        k for k in set(data.get("unset", []))
        if k not in SKIP_SESSION_ENV and not k.startswith(SKIP_SESSION_PREFIXES)
    }
    return cwd, raw_env, raw_unset


def update_session(
    root: Path,
    session_key: str,
    session_name_user: str,
    workdir: str,
    cwd_out: Path,
    env_out: Path,
    baseline_env: dict[str, str],
    prev_session_env: dict[str, str],
    prev_unset: set[str],
) -> str | None:
    if not session_key or not cwd_out.is_file() or not env_out.is_file():
        return None
    raw_cwd = cwd_out.read_bytes()
    new_cwd = os.fsdecode(raw_cwd[:-1] if raw_cwd.endswith(b"\n") else raw_cwd)
    if not new_cwd or not Path(new_cwd).is_dir():
        new_cwd = None
    env_bytes = env_out.read_bytes()
    after_env = parse_env0(env_bytes)
    if not after_env:
        return None
    merged, unset = merge_env_delta(
        prev_session_env,
        sorted(prev_unset),
        baseline_env,
        after_env,
        ignored_exact=SKIP_SESSION_ENV,
        ignored_prefixes=SKIP_SESSION_PREFIXES,
    )
    write_json(session_file(root, session_key), {
        "name": session_name_user,
        "workdir": workdir,
        "cwd": new_cwd or workdir,
        "env": merged,
        "unset": unset,
        "updated_at": now(),
    })
    return new_cwd


def _make_child_preexec(raise_oom_adj: bool):
    if not raise_oom_adj:
        return None

    def _preexec() -> None:
        with suppress(OSError, ValueError):
            with open("/proc/self/oom_score_adj", "rb") as rfh:
                raw = rfh.read().strip()
            cur = int(raw) if raw else 0
            if cur < 500:
                with open("/proc/self/oom_score_adj", "wb") as wfh:
                    wfh.write(b"500")

    return _preexec


def _drain_unreaped_child(proc: subprocess.Popen, lock_keys: list[str]) -> None:
    """Kill and drain a still-un-reaped child PGID while its leader PID stays pinned via WNOWAIT."""
    _kill_pinned_pgid(proc.pid, proc.pid, include_leader=True)
    if lock_keys:
        has_waitid = hasattr(os, "waitid") and hasattr(os, "P_PID") and hasattr(os, "WNOWAIT") and hasattr(os, "WNOHANG")
        leader_exited = False
        while True:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            if has_waitid and not leader_exited:
                try:
                    res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                    leader_exited = res is not None
                except ChildProcessError:
                    leader_exited = True
                except InterruptedError:
                    continue
            elif not has_waitid:
                leader_exited = not _has_other_pgid_members(proc.pid, -1)
            if leader_exited and not _has_other_pgid_members(proc.pid, proc.pid):
                break
            time.sleep(0.05)
        with suppress(OSError):
            proc.wait(timeout=5)
    else:
        with suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        with suppress(OSError):
            proc.wait(timeout=5)


def _wait_child_with_timeout(
    job: Path,
    proc: subprocess.Popen,
    timeout_sec,
    lock_keys: list[str],
    leader_state: dict,
) -> tuple[int | None, bool]:
    """Wait for the child while pinning its PGID; enforce timeout/cancel drain before reaping."""
    rc = None
    timed_out = False
    has_waitid = hasattr(os, "waitid") and hasattr(os, "P_PID") and hasattr(os, "WNOWAIT") and hasattr(os, "WNOHANG")
    has_proc = Path("/proc").is_dir()
    try:
        run_deadline = None if timeout_sec is None else (time.monotonic() + float(timeout_sec))
        poll_steps = (0.02, 0.05, 0.1, 0.2)
        poll_idx = 0
        while True:
            exited = False
            if has_waitid:
                try:
                    res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                    exited = res is not None
                except ChildProcessError:
                    exited = True
                except InterruptedError:
                    continue
            else:
                if proc.poll() is not None:
                    leader_state["reaped"] = True
                    exited = True
            if exited:
                break
            if (job / "cancel.request").exists():
                if not leader_state["reaped"]:
                    req_grace = 1.5
                    with suppress(OSError, ValueError, TypeError):
                        cancel_meta = read_json(job / "cancel.request")
                        if isinstance(cancel_meta, dict):
                            raw_g = cancel_meta.get("grace_sec")
                            if (
                                not isinstance(raw_g, bool)
                                and isinstance(raw_g, (int, float))
                                and math.isfinite(raw_g)
                                and 0.0 <= raw_g <= 60.0
                            ):
                                req_grace = float(raw_g)
                    with suppress(ProcessLookupError):
                        os.killpg(proc.pid, signal.SIGTERM)
                    c_deadline = time.monotonic() + req_grace + 1.0
                    while time.monotonic() < c_deadline:
                        if has_waitid:
                            try:
                                if os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG) is not None:
                                    break
                            except ChildProcessError:
                                break
                            except InterruptedError:
                                continue
                        elif proc.poll() is not None:
                            leader_state["reaped"] = True
                            break
                        time.sleep(0.05)
                    else:
                        with suppress(ProcessLookupError):
                            os.killpg(proc.pid, signal.SIGKILL)
                break
            if run_deadline is not None:
                remaining = run_deadline - time.monotonic()
                if remaining <= 0:
                    timed_out = True
                    with suppress(ProcessLookupError):
                        os.killpg(proc.pid, signal.SIGTERM)
                    grace_deadline = time.monotonic() + 5.0
                    while time.monotonic() < grace_deadline:
                        if has_waitid:
                            try:
                                res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                                leader_done = res is not None
                            except ChildProcessError:
                                leader_done = True
                            except InterruptedError:
                                continue
                            if leader_done and not _has_other_pgid_members(proc.pid, proc.pid):
                                break
                        elif has_proc:
                            if not _has_other_pgid_members(proc.pid, -1):
                                break
                        elif proc.poll() is not None:
                            leader_state["reaped"] = True
                            break
                        time.sleep(min(0.1, max(0.02, grace_deadline - time.monotonic())))
                    else:
                        if not leader_state["reaped"]:
                            with suppress(ProcessLookupError):
                                os.killpg(proc.pid, signal.SIGKILL)
                            kill_deadline = time.monotonic() + 1.0
                            excl = proc.pid if has_waitid else -1
                            while time.monotonic() < kill_deadline and _has_other_pgid_members(proc.pid, excl):
                                with suppress(ProcessLookupError):
                                    os.killpg(proc.pid, signal.SIGKILL)
                                time.sleep(0.05)
                    break
                sleep_s = min(poll_steps[min(poll_idx, len(poll_steps) - 1)], max(0.02, remaining))
            else:
                sleep_s = poll_steps[min(poll_idx, len(poll_steps) - 1)]
            poll_idx += 1
            time.sleep(sleep_s)
        if has_waitid and not leader_state["reaped"]:
            while True:
                try:
                    os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT)
                    break
                except ChildProcessError:
                    break
                except InterruptedError:
                    continue
            if _has_other_pgid_members(proc.pid, proc.pid):
                if timed_out:
                    drain_deadline = time.monotonic() + 1.0
                    while time.monotonic() < drain_deadline and _has_other_pgid_members(proc.pid, proc.pid):
                        with suppress(ProcessLookupError):
                            os.killpg(proc.pid, signal.SIGKILL)
                        time.sleep(0.05)
                elif (job / "cancel.request").exists():
                    _kill_pinned_pgid(proc.pid, proc.pid)
                else:
                    drain_deadline = time.monotonic() + 2.0
                    while time.monotonic() < drain_deadline and _has_other_pgid_members(proc.pid, proc.pid):
                        time.sleep(0.05)
                    if _has_other_pgid_members(proc.pid, proc.pid) and lock_keys:
                        _kill_pinned_pgid(proc.pid, proc.pid)
            if lock_keys:
                while _has_other_pgid_members(proc.pid, proc.pid):
                    with suppress(ProcessLookupError):
                        os.killpg(proc.pid, signal.SIGKILL)
                    time.sleep(0.1)
        leader_state["reaped"] = True
        rc = proc.wait()
        return rc, timed_out
    finally:
        if not leader_state["reaped"]:
            _drain_unreaped_child(proc, lock_keys)
            leader_state["reaped"] = True


def _acquire_execution_locks(
    root: Path,
    job: Path,
    request: dict,
    state: dict,
    state_path: Path,
    lock_keys: list[str],
    locks_dir: Path | None,
    session_key: str,
    stack: ExitStack,
) -> bool:
    """Acquire GPU locks FIRST, session_lock SECOND (total order gpu-* < session-* -> deadlock-free)."""
    held_locks: list[str] = []
    if_busy = request.get("if_busy", "queue")
    if lock_keys:
        state.update(waiting_for_lock=True, held_gpu_locks=[])
        write_json(state_path, state)
    for key in lock_keys:
        assert locks_dir is not None
        handle = stack.enter_context(open_lock(locks_dir / f"{key}.lock"))
        if if_busy == "fail":
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                # Retry once after brief yield so a microsecond LOCK_SH doctor probe cannot cause spurious busy.
                time.sleep(0.02)
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    holders = queue_holder_runs(root, job, request, state=state)
                    state.update(
                        status="busy",
                        waiting_for_lock=False,
                        error=f"GPU lock {key} is busy",
                    )
                    if holders:
                        state["blocked_by_runs"] = holders
                        details = gpu.blocker_details(root, holders)
                        if details:
                            state["blocked_by_details"] = details
                    else:
                        state["locked_externally"] = True
                    return False
        else:
            fcntl.flock(handle, fcntl.LOCK_EX)
        held_locks.append(key)
        state.update(held_gpu_locks=list(held_locks))
        write_json(state_path, state)
    if lock_keys:
        state.update(waiting_for_lock=False)
        write_json(state_path, state)
    if session_key:
        identifier(session_key, "session key")
        session_dir = root / "sessions"
        private_directory(session_dir)
        session_lock = stack.enter_context(open_lock(session_dir / f"{session_key}.lock"))
        fcntl.flock(session_lock, fcntl.LOCK_EX)
    if (job / "cancel.request").exists():
        state.update(waiting_for_lock=False, status="cancelled")
        write_json(state_path, state)
        return False
    state.update(waiting_for_lock=False)
    write_json(state_path, state)
    return True


def _build_worker_env(
    root: Path,
    job: Path,
    request: dict,
    workdir: Path,
    session_key: str,
    env: dict[str, str],
    gpu_managed: bool,
    cwd_out: Path,
    env_out: Path,
) -> tuple[dict[str, str], str]:
    """Strict literal env assembly with reserved-key enforcement at worker boundary too."""
    if session_key:
        wrapper = (
            "__rr_finish() { local rc=$?; trap - EXIT; set +e +u +a +x +f; "
            "pwd -P > \"$__RR_CWD_FILE\" 2>/dev/null || true; "
            "(/usr/bin/env -0 || env -0) > \"$__RR_ENV_FILE\" 2>/dev/null || true; exit \"$rc\"; }; "
            "trap __rr_finish EXIT; "
        )
        env["__RR_CWD_FILE"] = str(cwd_out)
        env["__RR_ENV_FILE"] = str(env_out)
    else:
        wrapper = ""
    if request.get("shared_dir") and request.get("project_id"):
        sdir_w = validate_remote_shared_dir(
            root, Path(expand_remote_path(request["shared_dir"], "shared_dir")), request["project_id"],
        )
        sdir_w.mkdir(parents=True, exist_ok=True)
        validate_remote_shared_dir(root, sdir_w, request["project_id"])
        env["REMOTE_RUN_SHARED"] = str(sdir_w)
    if gpu_managed:
        if request.get("gpu_uuids"):
            env["CUDA_VISIBLE_DEVICES"] = ",".join(request["gpu_uuids"])
        else:
            env["CUDA_VISIBLE_DEVICES"] = ""
    return env, wrapper


def _build_launch_argv(
    request: dict,
    env: dict[str, str],
    cwd: str,
    bash_bin: str,
    wrapper: str,
    session_key: str,
) -> list[str]:
    if request.get("shell"):
        return [bash_bin, "--noprofile", "--norc", "-c", wrapper + request["shell"]]
    cmd_args = list(request["argv"])
    if not cmd_args:
        raise ValueError("Request has neither 'shell' nor non-empty 'argv'")
    probe = probe_executable(cmd_args[0], env["PATH"], cwd=Path(cwd))
    if not probe["ok"] or not probe["resolved"]:
        raise ValueError(
            f"Executable {cmd_args[0]!r} not found or not executable ({probe['reason']})"
        )
    # Preserve exact resolved executable path & original argv[1:] without mutating args.
    resolved_argv = [probe["resolved"], *cmd_args[1:]]
    if session_key:
        return [bash_bin, "--noprofile", "--norc", "-c", wrapper + '"$@"', "remote-run", *resolved_argv]
    return resolved_argv


def worker(root: Path, job: Path) -> None:
    request = read_json(job / "request.json")
    state_path = job / "state.json"
    state = read_json(state_path)
    gpu_managed = bool(request.get("gpu_managed", False))
    lock_keys = list(request.get("gpu_lock_keys") or [])
    locks_dir = Path(request["locks_dir"]) if request.get("locks_dir") else None
    if lock_keys:
        if locks_dir is None:
            raise ValueError("GPU locks_dir missing for GPU job")
        private_directory(locks_dir, tighten=locks_dir == root / "locks")
    proc = None
    leader_state = {"reaped": False}

    def forward_sig(signum, _frame):
        # Never reap inside signal handler, and verify identity before signaling so we never signal a reaped/reused PGID.
        if proc is not None and not leader_state["reaped"] and owns_process(proc.pid, state.get("child_identity"), group=True):
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGTERM)
        elif proc is None:
            raise SystemExit(143)

    signal.signal(signal.SIGTERM, forward_sig)
    signal.signal(signal.SIGHUP, forward_sig)

    try:
        with open_lock(job / "launch.lock") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            if (job / "cancel.request").exists():
                state.update(status="cancelled", waiting_for_lock=False)
                return
            state["worker_pid"] = os.getpid()
            worker_ident = process_identity(os.getpid())
            if worker_ident is not None:
                state["worker_identity"] = worker_ident
            else:
                state.pop("worker_identity", None)
            write_json(state_path, state)

        with ExitStack() as stack:
            session_key = request.get("session_key", "")
            if not _acquire_execution_locks(
                root, job, request, state, state_path, lock_keys, locks_dir, session_key, stack,
            ):
                return

            workdir = Path(request["workdir"])
            default_cwd = (
                str(workdir / request["rel_subdir"])
                if (request.get("rel_subdir") and (workdir / request["rel_subdir"]).is_dir())
                else str(workdir)
            )
            cwd, session_env, session_unset = load_session(root, session_key, default_cwd)

            # SSH baseline -> config layers -> saved session deltas -> invocation --env -> tool-owned metadata & GPU mask
            config_env = check_env_map(
                request.get("config_env", {}), "config_env", reject_reserved=True, gpu_managed=gpu_managed,
            )
            invocation_env = check_env_map(
                request.get("invocation_env", {}), "invocation_env", reject_reserved=True, gpu_managed=gpu_managed,
            )
            env: dict[str, str] = {
                k: v for k, v in dict(request.get("ssh_base_env", {})).items()
                if k not in RESERVED_ENV_KEYS and not k.startswith("REMOTE_RUN_")
            }
            env.update(config_env)
            env.update(session_env)
            for key in session_unset:
                env.pop(key, None)
            env.update(invocation_env)
            env.pop("BASH_ENV", None)
            env["PATH"] = request["effective_path"]
            env["REMOTE_RUN_ID"] = job.name
            env["REMOTE_RUN_HOST"] = request["host"]
            env["REMOTE_RUN_WORKSPACE"] = str(workdir)
            env["REMOTE_RUN_ARTIFACTS"] = str(job / "artifacts")
            cwd_out = job / ".session_cwd"
            env_out = job / ".session_env"
            env, wrapper = _build_worker_env(
                root, job, request, workdir, session_key, env, gpu_managed, cwd_out, env_out,
            )

            trusted_path = request.get("trusted_path", "")
            bash_bin = trusted_tool("bash", trusted_path)
            launch_argv = _build_launch_argv(request, env, cwd, bash_bin, wrapper, session_key)

            baseline_env = dict(env)
            # Keep launch + wait + PGID drain inside one try/finally INSIDE the ExitStack so even a
            # post-launch state-write error kills/drains the entire process group BEFORE releasing GPU locks!
            rc = None
            timed_out = False
            timeout_sec = request.get("timeout_sec")
            child_preexec = _make_child_preexec(
                gpu_managed and not lock_keys and sys.platform.startswith("linux") and _any_gpu_lock_held(locks_dir)
            )
            try:
                with open_lock(job / "launch.lock") as guard:
                    fcntl.flock(guard, fcntl.LOCK_EX)
                    if (job / "cancel.request").exists():
                        state.update(status="cancelled")
                        return
                    proc = subprocess.Popen(
                        launch_argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                        start_new_session=True, preexec_fn=child_preexec,
                    )
                    state.update(
                        status="running", started_at=now(), child_pgid=proc.pid, cwd=cwd,
                    )
                    child_ident = process_identity(proc.pid)
                    if child_ident is not None:
                        state["child_identity"] = child_ident
                    else:
                        state.pop("child_identity", None)
                    write_json(state_path, state)
                rc, timed_out = _wait_child_with_timeout(
                    job, proc, timeout_sec, lock_keys, leader_state,
                )
            finally:
                if proc is not None and not leader_state["reaped"]:
                    _drain_unreaped_child(proc, lock_keys)
                    leader_state["reaped"] = True
            if (job / "cancel.request").exists():
                state.update(exit_code=rc, status="cancelled")
            elif timed_out:
                state.update(exit_code=rc, status="timed_out", error=f"Job timed out after {float(timeout_sec):g}s")
            else:
                state.update(exit_code=rc, status="completed" if rc == 0 else "failed")
                if rc == 0 and session_key:
                    new_cwd = update_session(
                        root, session_key, request.get("session", ""), str(workdir),
                        cwd_out, env_out, baseline_env, session_env, session_unset,
                    )
                    if new_cwd:
                        state["cwd"] = new_cwd
    except SystemExit:
        if proc is not None:
            kill_pgid(proc.pid, state.get("child_identity"))
        state.update(waiting_for_lock=False, status="cancelled" if (job / "cancel.request").exists() else "interrupted")
    except Exception as error:
        if proc is not None:
            kill_pgid(proc.pid, state.get("child_identity"))
        state.update(waiting_for_lock=False, status="failed", error=str(error))
        raise
    finally:
        for tmp in (job / ".session_cwd", job / ".session_env"):
            tmp.unlink(missing_ok=True)
        state.pop("held_gpu_locks", None)
        state["finished_at"] = now()
        write_json(state_path, state)
        with suppress(OSError):
            (job / "worker.py").unlink(missing_ok=True)
