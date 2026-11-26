"""样例备份任务（独立子进程）。

行为模拟一个定时备份作业：
  1. 在任务状态文件中登记 queued -> waiting；
  2. 对 *当前* 锁文件用 fcntl.flock(LOCK_EX) 做真实的排他锁（LOCK_NB 轮询）；
  3. 拿到锁后持锁运行指定时长（模拟备份过程），状态置为 running；
  4. 结束后释放锁并置为 done / error。

关键细节：每一轮取锁都重新 open() 当前锁路径，并在拿到锁之后再次核对
(a) 检修闸门 (b) 文件 inode 是否仍是打开时的那一份。这样可以：
  - 检修期间等待中的任务不会趁闸门打开而抢跑；
  - 锁文件在等待期间被替换时，任务只会锁到替换后的最新文件，
    而不是缓存旧 fd 长期占着已经被换掉的旧文件。

``--orphan-sample`` 是需求中的“残留锁样例”：主进程启动
``app.compressor`` 压缩子进程，由该子进程对同一份锁文件取得真实 EX flock
（默认忽略 SIGTERM）；主进程等到取锁就绪回执、登记 holder_pid/inode 后立即
退出，复现“主进程没了，卡住的压缩子进程仍占着同一把 flock”。
"""
from __future__ import annotations

import argparse
import fcntl
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone

from . import config
from .common import (
    atomic_write_json,
    file_identity,
    process_starttoken,
    read_json,
    read_maintenance,
)

_shutdown = False


def _now() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _handle_signal(signum, _frame) -> None:
    global _shutdown
    _shutdown = True


def acquire_exclusive_lock(write):
    """轮询获取当前锁路径的 EX flock。

    成功返回 ``(fd, os.fstat_result)``；遇到终态错误或收到终止信号时
    已经通过 ``write`` 落盘 error 状态，并返回整数退出码 1。
    """
    fd: int | None = None
    got_lock = False
    opened_ino = None
    opened_dev = None
    while not got_lock:
        if _shutdown:
            write("error", note="收到终止信号，未取锁即退出",
                  wait_reason=None)
            return 1

        maint = read_maintenance()
        if maint.get("active"):
            # 闸门关闭：不开新文件、不取锁，安静等待
            write("waiting", wait_reason="maintenance",
                  note="检修停派中，取锁被闸门拦截",
                  locked_ino=None, locked_dev=None, locked_path=None)
            time.sleep(config.LOCK_RETRY_INTERVAL)
            continue

        identity = file_identity(config.LOCK_PATH)
        if not identity["exists"]:
            write("error", note=f"锁文件不存在: {config.LOCK_PATH}",
                  wait_reason=None)
            return 1

        try:
            fd = os.open(config.LOCK_PATH, os.O_RDWR)
        except OSError as exc:
            write("error", note=f"打开锁文件失败: {exc}", wait_reason=None)
            return 1
        opened_ino = identity["inode"]
        opened_dev = identity["device"]

        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            # 别的任务正持锁：关掉本轮 fd 后重试，避免占着旧文件描述符
            os.close(fd)
            fd = None
            write("waiting", wait_reason="locked",
                  note=f"锁被持有，等待释放 (inode={opened_ino})",
                  locked_ino=None, locked_dev=None, locked_path=None)
            time.sleep(config.LOCK_RETRY_INTERVAL)
            continue

        # 拿到锁后的双重核验，消除“核验与取锁之间”的竞态
        maint = read_maintenance()
        if maint.get("active"):
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
            fd = None
            write("waiting", wait_reason="maintenance",
                  note="取锁瞬间检修开始，立即释放并退回等待",
                  locked_ino=None, locked_dev=None, locked_path=None)
            time.sleep(config.LOCK_RETRY_INTERVAL)
            continue

        current = file_identity(config.LOCK_PATH)
        if not current["exists"] or current["inode"] != opened_ino:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
            fd = None
            write("waiting", wait_reason="replaced",
                  note="取锁瞬间锁文件已被替换，按最新文件重新取锁",
                  locked_ino=None, locked_dev=None, locked_path=None)
            time.sleep(config.LOCK_RETRY_INTERVAL)
            continue

        got_lock = True

    st = os.fstat(fd)
    return fd, st


def run_orphan_sample(args, write) -> int:
    """启动自行持锁的压缩子进程，确认其取锁就绪后登记并立即退出。

    主进程自己不长期持锁：真正的 EX flock 由压缩子进程对同一份
    config.LOCK_PATH 加取，因此 /proc/locks 的 pid 就是登记的 holder_pid。
    主进程写完 orphaned 状态后用 os._exit 直接结束，复现
    “主进程没了，卡住的压缩子进程仍占着同一把 flock”。
    """
    ready_file = os.path.join(config.READY_DIR, f"{args.job_id}.json")
    try:
        os.unlink(ready_file)
    except FileNotFoundError:
        pass

    log_fh = open(config.WORKER_LOG, "a", encoding="utf-8")
    try:
        comp = subprocess.Popen(
            [
                sys.executable, "-m", "app.compressor",
                "--job-id", args.job_id,
                "--lock-path", config.LOCK_PATH,
                "--ready-file", ready_file,
                "--hold", str(args.compressor_hold),
            ],
            cwd=None,  # 继承本 worker 的 cwd（app 包根目录）
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=log_fh,
            close_fds=True,
        )
    except OSError as exc:
        write("error", note=f"启动压缩子进程失败: {exc}")
        return 1

    # 等子进程取锁成功的就绪回执（同时兜底：子进程提前退出也要报错）
    ready = None
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        ready = read_json(ready_file, None)
        if isinstance(ready, dict):
            break
        if comp.poll() is not None:
            write("error",
                  note=f"压缩子进程 pid={comp.pid} 在取锁前退出 "
                       f"(exit={comp.returncode})，无法构造残留锁样例")
            return 1
        time.sleep(0.1)

    if not isinstance(ready, dict) or not ready.get("ok"):
        err = (ready or {}).get("error") if isinstance(ready, dict) else "等待就绪回执超时"
        try:
            comp.kill()
        except OSError:
            pass
        write("error", note=f"压缩子进程未能取得锁：{err}")
        return 1

    holder_pid = int(ready.get("pid") or comp.pid)
    ino = ready.get("inode")
    dev = ready.get("device")
    token = process_starttoken(holder_pid)
    write(
        "orphaned",
        kind="orphan",
        wait_reason=None,
        main_pid=os.getpid(),
        holder_pid=holder_pid,
        holder_role="compression-child",
        holder_starttoken=token,
        cleanup={"state": "idle"},
        locked_ino=ino,
        locked_dev=dev,
        locked_path=config.LOCK_PATH,
        note=("备份主进程已退出；压缩子进程 "
              f"pid={holder_pid} 已对同一锁文件取得真实 flock 并持续持锁"
              "（默认忽略 SIGTERM），可在检修台按本任务清理残留锁"),
        orphaned_at=_now(),
    )
    try:
        log_fh.close()
    except OSError:
        pass
    # 不 wait 子进程、不碰任何锁：立刻退出，子进程 reparent 给 PID 1/亚父
    os._exit(0)


def main() -> int:
    parser = argparse.ArgumentParser(description="样例备份 worker")
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--duration", type=float, required=True)
    parser.add_argument("--orphan-sample", action="store_true",
                        help="残留锁样例：主进程退出，压缩子进程继续持锁")
    parser.add_argument("--compressor-hold", type=float,
                        default=config.ORPHAN_DEFAULT_HOLD,
                        help="残留样例压缩子进程最长存活秒数")
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    state_path = os.path.join(config.STATE_DIR, f"{args.job_id}.json")

    def write(state: str, **extra) -> None:
        payload = {
            "job_id": args.job_id,
            "pid": os.getpid(),
            "state": state,
            "duration": args.duration,
            "updated_at": _now(),
            **extra,
        }
        atomic_write_json(state_path, payload)

    write("queued", kind=("orphan" if args.orphan_sample else "backup"),
          wait_reason=None, locked_ino=None, locked_dev=None,
          locked_path=None, note="任务已登记，等待派发闸门")

    if args.orphan_sample:
        # 残留锁样例：压缩子进程自己取锁，主进程登记后退出（不经普通取锁流程）
        return run_orphan_sample(args, write)

    result = acquire_exclusive_lock(write)
    if isinstance(result, int):
        return result
    fd, st = result

    try:
        # ---- 持锁阶段：模拟备份过程，真实 flock 一直持有 ---------------
        write(
            "running",
            wait_reason=None,
            locked_ino=st.st_ino,
            locked_dev=st.st_dev,
            locked_path=config.LOCK_PATH,
            note=f"已持锁，模拟备份 {args.duration}s",
            started_at=_now(),
        )

        deadline = time.monotonic() + max(0.0, args.duration)
        while time.monotonic() < deadline:
            if _shutdown:
                write("error", note="收到终止信号，备份中断",
                      locked_ino=st.st_ino, locked_dev=st.st_dev,
                      locked_path=config.LOCK_PATH)
                return 1
            time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))

        write("done", wait_reason=None, locked_ino=st.st_ino,
              locked_dev=st.st_dev, locked_path=config.LOCK_PATH,
              note="备份完成，释放锁", finished_at=_now())
        return 0
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass


if __name__ == "__main__":
    sys.exit(main())
