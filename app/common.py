"""原子写 JSON、维护状态读写、/proc/locks 解析等公共能力。"""
from __future__ import annotations

import json
import os
import tempfile
from typing import Any

from . import config


def atomic_write_json(path: str, payload: Any) -> None:
    """同目录临时文件 + os.replace，保证状态文件不会被读到半截内容。"""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=1)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def read_json(path: str, default: Any) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def read_maintenance() -> dict:
    """读取检修状态。解析失败按 fail-closed 处理：视为检修中，禁止取锁。"""
    data = read_json(config.MAINT_PATH, None)
    if not isinstance(data, dict) or "active" not in data:
        return {"active": False}
    return data


def write_maintenance(payload: dict) -> None:
    atomic_write_json(config.MAINT_PATH, payload)


def file_identity(path: str) -> dict:
    """返回路径当前指向文件的身份信息；不存在时 exists=False。"""
    try:
        st = os.stat(path)
    except FileNotFoundError:
        return {"exists": False, "inode": None, "device": None, "mtime": None}
    return {
        "exists": True,
        "inode": st.st_ino,
        "device": st.st_dev,
        "mtime": st.st_mtime,
    }


def parse_proc_locks() -> list[dict]:
    """解析 /proc/locks，只保留 POSIX fcntl.flock 产生的 FLOCK 记录。

    每行形如:
        3: FLOCK ADVISORY WRITE 1234 08:01:12345 0 EOF
    其中 08:01:12345 为 主设备:次设备:inode，EOF 表示整文件锁。
    注意内核按 *十六进制* 打印主/次设备号（可能出现 ``00:3d`` 这样的字段），
    inode 为十进制。容器内 PID 命名空间独立，pid 列即容器内可见的 PID。
    """
    rows: list[dict] = []
    try:
        with open("/proc/locks", "r", encoding="utf-8") as fh:
            lines = fh.readlines()
    except FileNotFoundError:
        return rows
    for line in lines:
        parts = line.split()
        if len(parts) < 7 or parts[1] != "FLOCK":
            continue
        ident = parts[5].split(":")
        if len(ident) != 3:
            continue
        try:
            # 主次设备号是十六进制；inode 是十进制
            major, minor = int(ident[0], 16), int(ident[1], 16)
            inode = int(ident[2], 10)
            pid = int(parts[4])
        except ValueError:
            continue
        rows.append(
            {
                "kind": parts[1],
                "mode": parts[3],
                "pid": pid,
                "major": major,
                "minor": minor,
                "inode": inode,
            }
        )
    return rows


def proc_stat(pid: int) -> dict | None:
    """读取 /proc/<pid>/stat 的进程状态、父 PID 与启动时刻标识。

    返回 None 表示进程已不存在（ESRCH）。``starttime``（第 22 列，单位为
    clock ticks）在进程生命周期内不变，可与 PID 配合识别 PID 复用。
    """
    try:
        with open(f"/proc/{int(pid)}/stat", "r", encoding="utf-8") as fh:
            text = fh.read()
    except (FileNotFoundError, ProcessLookupError, ValueError, OSError):
        return None
    rpar = text.rfind(")")
    if rpar < 0:
        return None
    try:
        pid_part, comm = text[:rpar].split("(", 1)
        rest = text[rpar + 2:].split()  # 从第 3 列 state 开始
        state = rest[0]                 # 第 3 列
        ppid = int(rest[1])             # 第 4 列
        starttime = int(rest[19])       # 第 22 列 -> rest[22-3]
    except (IndexError, ValueError):
        return None
    return {
        "pid": int(pid_part.strip()),
        "comm": comm,
        "state": state,
        "ppid": ppid,
        "starttime": starttime,
    }


def process_state(pid: int | None) -> str | None:
    if not pid:
        return None
    st = proc_stat(pid)
    return st["state"] if st else None


def process_running(pid: int | None) -> bool:
    """进程是否仍在“运行”（含可中断/不可中断睡眠）。

    僵尸 ``Z`` 与死亡 ``X`` 状态说明进程主体已经退出、flock 已随 fd 关闭释放，
    只差父进程 waitpid 收尸，因此不算“主进程还在运行”。
    """
    state = process_state(pid)
    if state is None:
        return False
    return state not in ("Z", "X", "x")


def process_starttoken(pid: int | None) -> str | None:
    """生成 PID + 启动时刻的身份令牌，用于在发信号前识别 PID 复用。"""
    if not pid:
        return None
    st = proc_stat(pid)
    if st is None:
        return None
    return f"{pid}:{st['starttime']}"


def reap_child(pid: int) -> bool:
    """非阻塞回收指定子进程（若本进程是其父/亚父）。

    容器中本服务是 PID 1，孤儿压缩子进程会 reparent 到本进程，SIGKILL 后
    需要这里显式 waitpid，避免留下僵尸 PID。不是我们的子进程时内核返回
    ChildProcessError，忽略即可——/proc 状态判定仍然有效。
    返回 True 表示本次成功回收到了该进程。
    """
    try:
        got, _status = os.waitpid(int(pid), os.WNOHANG)
        return got == int(pid)
    except (ChildProcessError, ProcessLookupError, PermissionError, ValueError):
        return False
