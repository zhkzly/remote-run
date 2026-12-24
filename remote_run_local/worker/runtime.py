"""Detached worker runner: sorted GPU flock, venv activation, OOM adj, PGID drain."""
from __future__ import annotations

from contextlib import ExitStack, suppress
import fcntl
import os
from pathlib import Path
import signal
import subprocess
import time

from remote_run_local.core import (
    check_directory_chain,
    check_env_map,
    expand_remote_path,
    kill_pgid,
    now,
    open_lock,
    process_identity,
    private_directory,
    read_json,
    rel_path,
    remote_path,
    TERMINAL,
    trusted_tool,
    write_json,
)
from remote_run_local.worker.workspace import validate_remote_workdir


def _leader_exited(pid: int) -> bool:
    """Poll child leader exit via WNOWAIT so PID/PGID remain pinned while draining descendants."""
    if hasattr(os, "waitid") and hasattr(os, "P_PID") and hasattr(os, "WNOWAIT"):
        try:
            return os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None
        except (ChildProcessError, AttributeError, OSError):
            pass
    return False


def _drain_pgid(
    pgid: int,
    child_identity: dict | None,
    *,
    grace_sec: float = 1.5,
    kill_wait_sec: float = 3.0,
) -> bool:
    """Terminate any lingering processes in the pinned process group before leader reap."""
    if pgid <= 0:
        return True
    ok = kill_pgid(pgid, child_identity, grace_sec=grace_sec, kill_wait_sec=kill_wait_sec)
    if not ok:
        ok = kill_pgid(pgid, child_identity, grace_sec=0.0, kill_wait_sec=2.0)
    return ok


def _set_oom_score_adj() -> None:
    try:
        fd = os.open("/proc/self/oom_score_adj", os.O_WRONLY)
        try:
            os.write(fd, b"500")
        finally:
            os.close(fd)
    except OSError:
        pass


def _update_state_locked(job: Path, **updates: object) -> dict:
    with open_lock(job / "launch.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        st = read_json(job / "state.json")
        if not isinstance(st, dict):
            st = {}
        for k, v in updates.items():
            if v is None:
                st.pop(k, None)
            else:
                st[k] = v
        write_json(job / "state.json", st)
        return st


def _finalize_state_locked(job: Path, default_rc: int, **updates: object) -> int:
    with open_lock(job / "launch.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        st = read_json(job / "state.json")
        if isinstance(st, dict) and st.get("status") in TERMINAL:
            return int(st.get("exit_code") if st.get("exit_code") is not None else default_rc)
        if not isinstance(st, dict):
            st = {}
        for k, v in updates.items():
            if v is None:
                st.pop(k, None)
            else:
                st[k] = v
        write_json(job / "state.json", st)
        return default_rc


def _cancel_requested(job: Path) -> tuple[bool, float]:
    req_p = job / "cancel.request"
    if not req_p.is_file() or req_p.is_symlink():
        return False, 1.5
    grace = 1.5
    with suppress(ValueError, OSError):
        data = read_json(req_p)
        if isinstance(data, dict) and isinstance(data.get("grace_sec"), (int, float)):
            grace = max(0.0, min(60.0, float(data["grace_sec"])))
    return True, grace


def _resolve_runtime_venv(venv_raw: str, workdir: Path) -> Path:
    if venv_raw.startswith(("~", "/")):
        venv_path = Path(expand_remote_path(venv_raw, "venv"))
    else:
        venv_path = workdir / rel_path(venv_raw, "venv")
    if not venv_path.is_dir() or venv_path.is_symlink():
        raise RuntimeError(f"Configured remote virtualenv directory not found: {venv_path}")
    check_directory_chain(venv_path, "Remote virtualenv", trusted=True)
    bin_dir = venv_path / "bin"
    if not bin_dir.is_dir() or bin_dir.is_symlink():
        raise RuntimeError(f"Configured remote virtualenv is missing bin/: {bin_dir}")
    check_directory_chain(bin_dir, "Remote virtualenv bin", trusted=True)
    return venv_path


def _acquire_gpu_locks(
    stack: ExitStack,
    job: Path,
    locks_dir: Path,
    lock_keys: list[str],
) -> tuple[bool, list[str]]:
    """Acquire sorted exclusive GPU locks while staying responsive to cancel.request."""
    private_directory(locks_dir)
    held: list[str] = []
    marked_waiting = False
    for key in sorted(set(lock_keys)):
        lock_path = locks_dir / f"{key}.lock"
        while True:
            cancelled, _ = _cancel_requested(job)
            if cancelled:
                return False, held
            fh = open_lock(lock_path)
            try:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                fh.close()
                if not marked_waiting:
                    _update_state_locked(job, waiting_for_lock=True)
                    marked_waiting = True
                time.sleep(0.2)
                continue
            except Exception:
                fh.close()
                raise
            stack.enter_context(fh)
            held.append(key)
            _update_state_locked(job, held_gpu_locks=list(held))
            break
    if marked_waiting:
        _update_state_locked(job, waiting_for_lock=False)
    return True, held


def run_job_worker(root: Path, job: Path) -> int:
    """Detached per-run worker executed under tmux."""
    worker_pid = os.getpid()
    worker_id = process_identity(worker_pid)
    _update_state_locked(job, worker_pid=worker_pid, worker_identity=worker_id)

    signal_cancelled = False

    def _on_cancel_signal(_signum, _frame) -> None:
        nonlocal signal_cancelled
        signal_cancelled = True
        with suppress(OSError):
            if not (job / "cancel.request").exists():
                write_json(job / "cancel.request", {"requested_at": now(), "grace_sec": 1.5})

    for sig_name in ("SIGTERM", "SIGHUP", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            with suppress(ValueError, OSError):
                signal.signal(sig, _on_cancel_signal)

    req = read_json(job / "request.json")
    if not isinstance(req, dict):
        _update_state_locked(job, status="failed", error="Corrupt request.json", finished_at=now())
        return 1

    trusted_path = str(req.get("trusted_path") or "")
    effective_path = str(req.get("effective_path") or trusted_path)
    gpu_managed = bool(req.get("gpu_managed", True))
    gpus = list(req.get("gpus") or ())
    lock_keys = list(req.get("gpu_lock_keys") or ())
    locks_dir = Path(req["locks_dir"]) if req.get("locks_dir") else (root / "locks")

    with ExitStack() as stack:
        try:
            workdir = Path(remote_path(req["workdir"], "workdir"))
            validate_remote_workdir(root, workdir)
            check_directory_chain(workdir, "Remote workdir", trusted=not bool(req.get("adhoc_existing_dir")))

            if lock_keys:
                acquired, _ = _acquire_gpu_locks(stack, job, locks_dir, lock_keys)
                if not acquired:
                    _update_state_locked(
                        job,
                        status="cancelled",
                        waiting_for_lock=False,
                        held_gpu_locks=None,
                        finished_at=now(),
                    )
                    return 130

            cancelled, _ = _cancel_requested(job)
            if cancelled:
                _update_state_locked(
                    job,
                    status="cancelled",
                    waiting_for_lock=False,
                    held_gpu_locks=None,
                    finished_at=now(),
                )
                return 130

            child_env: dict[str, str] = dict(req.get("ssh_base_env") or {})
            child_env.pop("BASH_ENV", None)
            child_env["PATH"] = effective_path
            for src_key in ("config_env", "invocation_env"):
                validated_map = check_env_map(
                    req.get(src_key, {}), src_key, reject_reserved=True, gpu_managed=gpu_managed,
                )
                child_env.update(validated_map)

            if req.get("venv"):
                venv_path = _resolve_runtime_venv(str(req["venv"]), workdir)
                child_env["VIRTUAL_ENV"] = str(venv_path)
                child_env["PATH"] = f"{venv_path / 'bin'}:{child_env['PATH']}"

            if gpus:
                child_env["CUDA_VISIBLE_DEVICES"] = ",".join(str(g) for g in gpus)
            elif gpu_managed:
                child_env["CUDA_VISIBLE_DEVICES"] = ""

            child_env["REMOTE_RUN_ID"] = job.name
            child_env["REMOTE_RUN_ARTIFACTS_DIR"] = str(job / "artifacts")
            if req.get("shared_dir"):
                child_env["REMOTE_RUN_SHARED_DIR"] = str(req["shared_dir"])

            bash_bin = trusted_tool("bash", trusted_path)
            if req.get("shell"):
                cmd = [bash_bin, "--noprofile", "--norc", "-c", str(req["shell"])]
            else:
                argv = list(req.get("argv") or ())
                if not argv:
                    raise ValueError("Run request has neither argv nor shell")
                cmd = [bash_bin, "--noprofile", "--norc", "-c", 'exec "$@"', "_", *argv]

            proc = subprocess.Popen(
                cmd,
                cwd=str(workdir),
                env=child_env,
                stdin=subprocess.DEVNULL,
                start_new_session=True,
                preexec_fn=_set_oom_score_adj,
            )
            child_pgid = proc.pid
            child_identity = process_identity(proc.pid)
            was_cancelled = False
            timed_out = False
            cancel_grace = 1.5
            finalized = False
            try:
                _update_state_locked(
                    job,
                    status="running",
                    waiting_for_lock=False,
                    child_pid=proc.pid,
                    child_pgid=child_pgid,
                    child_identity=child_identity,
                    started_at=now(),
                )

                timeout_sec = req.get("timeout_sec")
                timeout_deadline = (time.monotonic() + float(timeout_sec)) if timeout_sec else None

                while True:
                    if _leader_exited(proc.pid):
                        break
                    if not hasattr(os, "waitid") or not hasattr(os, "WNOWAIT"):
                        if proc.poll() is not None:
                            break
                    cancelled, c_grace = _cancel_requested(job)
                    if cancelled or signal_cancelled:
                        was_cancelled = True
                        cancel_grace = c_grace
                        break
                    if timeout_deadline is not None and time.monotonic() >= timeout_deadline:
                        timed_out = True
                        break
                    time.sleep(0.05)

                if was_cancelled:
                    _drain_pgid(child_pgid, child_identity, grace_sec=cancel_grace, kill_wait_sec=5.0)
                elif timed_out:
                    _drain_pgid(child_pgid, child_identity, grace_sec=1.5, kill_wait_sec=5.0)
                else:
                    _drain_pgid(child_pgid, child_identity, grace_sec=0.5, kill_wait_sec=2.0)

                rc = proc.wait()
                cancelled_now, _ = _cancel_requested(job)
                if was_cancelled or signal_cancelled or cancelled_now:
                    final_status = "cancelled"
                elif timed_out:
                    final_status = "timed_out"
                elif rc == 0:
                    final_status = "completed"
                else:
                    final_status = "failed"

                updates: dict = {
                    "status": final_status,
                    "exit_code": rc,
                    "waiting_for_lock": False,
                    "held_gpu_locks": None,
                    "finished_at": now(),
                }
                if timed_out:
                    updates["error"] = f"Run exceeded timeout of {timeout_sec}s"
                finalized = True
                return _finalize_state_locked(job, rc, **updates)
            finally:
                if not finalized:
                    _drain_pgid(child_pgid, child_identity, grace_sec=0.5, kill_wait_sec=3.0)
                    with suppress(OSError, subprocess.SubprocessError):
                        proc.wait(timeout=2.0)
        except Exception as exc:
            _update_state_locked(
                job,
                status="failed",
                error=str(exc),
                waiting_for_lock=False,
                held_gpu_locks=None,
                finished_at=now(),
            )
            return 1
