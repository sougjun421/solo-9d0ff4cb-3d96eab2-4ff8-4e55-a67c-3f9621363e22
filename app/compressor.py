"""模拟“卡住的压缩子进程”——残留 flock 的实际持有者。

样例进程模型（见 worker.run_orphan_sample）：

  * 备份主进程启动本压缩子进程后，等待它对**同一份锁文件**
    （config.LOCK_PATH）加上真实的 ``fcntl.flock(LOCK_EX)`` 并写就绪回执；
  * 主进程登记 holder_pid / inode 后立即退出；
  * 本进程继续持锁，并默认安装 SIGTERM 忽略处理器，模拟“卡死、忽略终止
    信号”，于是后续备份全部在同一把 flock 上等待；
  * 检修台按任务登记的 holder_pid 清理：SIGTERM 无效则升级 SIGKILL。

由子进程自己调用 flock，``/proc/locks`` 的 pid 列就是这个存活的
holder_pid，值班员能直接把内核锁记录和任务行对应起来（若做成纯 fd 继承，
部分内核在加锁的主进程被 waitpid 回收后，会把该 FLOCK 的属主显示为 0
甚至不在 /proc/locks 列出）。

到 ``--hold`` 安全上限后自行退出并释放锁，避免无人清理时永久占锁。
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import time

from .common import atomic_write_json


def _ignore_term(signum, _frame) -> None:
    # 故意不退出：模拟压缩进程卡死 / 忽略 SIGTERM。
    return None


def _write_ready(path: str, payload: dict) -> None:
    try:
        atomic_write_json(path, payload)
    except OSError:
        # 回执失败不应影响持锁本身；主进程会因等不到回执而判失败。
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description="样例压缩子进程（真实 flock 持有者）")
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--lock-path", required=True,
                        help="与所有备份任务共用的锁文件路径")
    parser.add_argument("--ready-file", required=True,
                        help="取锁成功后写就绪回执的 JSON 路径")
    parser.add_argument("--hold", type=float, default=120.0,
                        help="最长存活/持锁秒数（安全上限）")
    parser.add_argument("--obey-term", action="store_true",
                        help="收到 SIGTERM 正常退出（默认忽略 SIGTERM）")
    args = parser.parse_args()

    if not args.obey_term:
        signal.signal(signal.SIGTERM, _ignore_term)
    # SIGINT 保持默认，方便人工调试；容器里通常只发 SIGTERM。

    hold = max(0.0, args.hold)
    deadline = time.monotonic() + hold
    fd: int | None = None

    # 取锁阶段：非阻塞轮询，和普通 worker 一样真实参与同一把 flock 互斥。
    # 最多等待 min(hold, 30s)，避免样例因外部长期占锁而无限挂起。
    acquire_deadline = time.monotonic() + min(max(hold, 1.0), 30.0)
    last_err = ""
    while time.monotonic() < acquire_deadline:
        try:
            fd = os.open(args.lock_path, os.O_RDWR)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            last_err = "锁被其他进程持有"
            if fd is not None:
                os.close(fd)
                fd = None
            time.sleep(0.2)
        except FileNotFoundError as exc:
            last_err = f"锁文件不存在: {exc}"
            time.sleep(0.2)
        except OSError as exc:
            last_err = repr(exc)
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
                fd = None
            time.sleep(0.2)
    else:
        _write_ready(args.ready_file,
                     {"ok": False, "job_id": args.job_id, "error": last_err})
        return 1

    st = os.fstat(fd)
    _write_ready(args.ready_file, {
        "ok": True,
        "job_id": args.job_id,
        "pid": os.getpid(),
        "inode": st.st_ino,
        "device": st.st_dev,
        "ready_at": time.time(),
    })

    try:
        while time.monotonic() < deadline:
            time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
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
    raise SystemExit(main())
