#!/usr/bin/env python3
"""残留锁清理的失败/重试/守卫逻辑进程内自测（无需起 HTTP 服务）。

覆盖端到端冒烟不便构造的“终止被系统拒绝（PermissionError）”分支：
  1. 主进程仍存活 -> MAIN_ALIVE 拒绝；
  2. 发信号被拒 -> cleanup.state=failed 且 reason 可读，任务保留、可重试；
  3. 恢复信号能力后重试 -> SIGTERM 结束真实目标 -> completed；
  4. 已完成后再清理 -> idempotent completed；
  5. holder 启动标识不符（疑似 PID 复用）-> PID_REUSED，拒绝终止；
  6. 登记目标已不存在 -> 直接 completed。

用法： PYTHONPATH=/tmp/pydeps python scripts/test_cleanup_unit.py
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

# 必须在 import app.config 之前指定独立数据目录
DATA = tempfile.mkdtemp(prefix="bm-cleanup-unit-")
os.environ["BM_DATA_DIR"] = DATA
os.environ.setdefault("BM_CLEANUP_TERM_GRACE", "1")

from app.app import console  # noqa: E402
from app.common import atomic_write_json  # noqa: E402

FAILURES: list[str] = []


def check(cond: bool, msg: str) -> None:
    if cond:
        print(f"  PASS: {msg}")
    else:
        FAILURES.append(msg)
        print(f"  FAIL: {msg}")


def write_job(job_id: str, **fields) -> None:
    base = {
        "job_id": job_id, "state": "orphaned", "pid": None,
        "cleanup": {"state": "idle"}, "updated_at": "t",
    }
    base.update(fields)
    atomic_write_json(console._state_path(job_id), base)


def wait_state(job_id: str, wanted: str, timeout: float = 8.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = console._load_job(job_id) or {}
        cu = last.get("cleanup") or {}
        if cu.get("state") == wanted:
            return cu
        time.sleep(0.05)
    raise AssertionError(f"等待 cleanup={wanted} 超时，最后任务={last}")


def dead_pid() -> int:
    p = subprocess.Popen(["true"])
    p.wait()
    return p.pid


def main() -> int:
    dead_main = dead_pid()

    print("== 1) 主进程存活 -> 拒绝清理 ==")
    write_job("unit-alive", pid=os.getpid(), holder_pid=999999)
    body, status = console.cleanup_job("unit-alive")
    check(status == 200 and body.get("ok") is False
          and body.get("code") == "MAIN_ALIVE", "返回 MAIN_ALIVE 业务拒绝")
    check("主进程" in body.get("reason", ""), "拒绝原因包含‘主进程’")

    print("== 2) SIGTERM 被拒绝 -> failed + 原因，且可重试 ==")
    sleeper = subprocess.Popen(["sleep", "30"])
    write_job("unit-perm", pid=dead_main, holder_pid=sleeper.pid,
              holder_starttoken=None, locked_ino=123456)

    def deny_kill(_pid, _sig):
        raise PermissionError("Operation not permitted (injected)")

    console._signal_pid = deny_kill  # type: ignore[assignment]
    try:
        body, status = console.cleanup_job("unit-perm")
        check(body.get("cleanup_state") == "cleaning", "先进入 cleaning")
        cu = wait_state("unit-perm", "failed")
        check("权限" in (cu.get("reason") or ""),
              f"失败原因可读且提示权限：{cu.get('reason')}")
        check(sleeper.poll() is None, "注入拒绝后真实目标仍存活（未被误杀）")
    finally:
        del console._signal_pid  # 恢复真实 os.kill

    print("== 3) 重试清理 -> 真实 SIGTERM 成功 -> completed ==")
    body, status = console.cleanup_job("unit-perm")
    check(body.get("ok") and body.get("cleanup_state") == "cleaning",
          "failed 状态允许重新发起清理")
    cu = wait_state("unit-perm", "completed", timeout=8)
    check("SIGTERM" in (cu.get("signals") or []), "默认 sleep 被 SIGTERM 结束")
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and sleeper.poll() is None:
        time.sleep(0.1)
    check(sleeper.poll() is not None, "目标进程确已退出")

    print("== 4) 完成后重复清理 -> 幂等 completed ==")
    body, status = console.cleanup_job("unit-perm")
    check(body.get("ok") and body.get("cleanup_state") == "completed"
          and body.get("idempotent") is True, "重复调用返回 idempotent completed")

    print("== 5) PID 身份令牌不符 -> PID_REUSED，拒绝终止 ==")
    sleeper2 = subprocess.Popen(["sleep", "30"])
    write_job("unit-reuse", pid=dead_main, holder_pid=sleeper2.pid,
              holder_starttoken="bogus:0")
    body, status = console.cleanup_job("unit-reuse")
    check(body.get("ok") is False and body.get("code") == "PID_REUSED",
          "身份不符时返回 PID_REUSED")
    check(sleeper2.poll() is None, "拒绝时不得向目标发信号")
    sleeper2.terminate()
    sleeper2.wait(timeout=5)

    print("== 6) 登记目标已不存在 -> 直接 completed ==")
    gone = dead_pid()
    write_job("unit-gone", pid=dead_main, holder_pid=gone)
    body, status = console.cleanup_job("unit-gone")
    check(body.get("ok") and body.get("cleanup_state") == "completed",
          "目标已死时按 completed 幂等收尾")

    print("== 7) 未派发任务 -> NOT_DISPATCHED ==")
    write_job("unit-queued", pid=None)
    body, status = console.cleanup_job("unit-queued")
    check(body.get("ok") is False and body.get("code") == "NOT_DISPATCHED",
          "无 PID 的排队任务返回 NOT_DISPATCHED")

    if FAILURES:
        print(f"\n❌ {len(FAILURES)} 项失败：{FAILURES}")
        return 1
    print("\n🎉 清理逻辑进程内自测全部通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
