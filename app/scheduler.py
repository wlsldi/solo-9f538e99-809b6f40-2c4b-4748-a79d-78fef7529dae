"""流水线调度器。

并发模型：
- 全局 ``asyncio.Semaphore(2)`` 即"两个名额"，名额在整个步骤生命周期内持有，
  包含进程组清理阶段 —— 组未清空前不释放名额、不写步骤终态。
- 慢清理只占住自己的名额，不阻塞另一名额上的独立步骤/构建。
- 每个构建一个 asyncio 任务，轮询 DAG 状态推进；每个运行中的步骤一个子任务，
  通过 per-build cancel event 实现整次取消的即时响应。
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO, Optional

from . import config, proc
from .db import Database
from .models import BUILD_TERMINAL, BuildCreate, validate_dag
from .redact import StreamRedactor, mask_text

_STEP_FAIL_STATES = {"failed", "skipped", "cancelled", "interrupted"}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_all(fh: BinaryIO, data: bytes) -> None:
    """写满整个缓冲区；FileIO 在极端情况下可能短写，这里循环补齐。"""
    view = memoryview(data)
    while view:
        written = fh.write(view)
        if not written:  # pragma: no cover - 常规文件不会返回 0
            raise OSError("写入日志失败")
        view = view[written:]


class _StepLog:
    """单步日志落盘。

    - 无密钥：保持原行为，命令输出直接重定向到文件，本类只串行化 runner 行。
    - 有密钥：命令输出走单一合并管道，由 ``_pump`` 分块读取 -> 遮盖 -> 落盘，
      内存中最多滞留"密钥长度 - 1"量级的尾部候选字节，与输出总量无关。
    - 实际写文件由线程内 ``threading.Lock`` 串行化：即使读取任务在写盘途中被取消，
      后到的收尾写入也不会与仍在进行的写入交错。
    """

    def __init__(self, log_f: BinaryIO, secret: Optional[str]) -> None:
        self._fh = log_f
        self._secret = secret
        self._write_lock = threading.Lock()
        self._pumps: list[asyncio.Task[None]] = []
        self._write_tasks: set[asyncio.Task[Any]] = set()
        self._tails: list[bytes] = []
        self._closed = False

    @property
    def capture(self) -> bool:
        return self._secret is not None

    async def write_line(self, line: str) -> None:
        await self.write_lines([line])

    async def write_lines(self, lines: list[str]) -> None:
        if not lines:
            return
        text = "\n".join(lines) + "\n"
        if self._secret:
            text = mask_text(text, self._secret) or ""
        await self.write_bytes(text.encode("utf-8"))

    async def write_bytes(self, data: bytes) -> None:
        if not data:
            return
        task = asyncio.create_task(asyncio.to_thread(self._write_sync, data))
        self._write_tasks.add(task)
        task.add_done_callback(self._write_tasks.discard)
        await task

    def _write_sync(self, data: bytes) -> None:
        with self._write_lock:
            _write_all(self._fh, data)

    # ---- 有密钥构建的管道泵 ------------------------------------------------

    def start_pumps(self, stdout: Any, stderr: Any) -> None:
        """启动输出读取任务。

        stdout/stderr 在子进程中已合并为同一管道（与无密钥时共用 fd 的行为一致），
        因此通常只有一个流；这里仍兼容传入两个流的情况。
        """
        redactor = StreamRedactor(self._secret)
        for stream in (stdout, stderr):
            if stream is None:  # 合并管道时 stderr 为 None
                continue
            self._pumps.append(asyncio.create_task(self._pump(stream, redactor)))

    async def _pump(self, stream: Any, redactor: StreamRedactor) -> None:
        truncated = False
        try:
            while True:
                chunk = await stream.read(config.OUTPUT_CHUNK_SIZE)
                if not chunk:
                    break
                out = redactor.feed(chunk)
                if out:
                    await self.write_bytes(out)
        except asyncio.CancelledError:
            truncated = True
            raise
        except Exception:
            # 读取异常同样意味着输出不完整，尾部按截断处理
            truncated = True
            raise
        finally:
            tail = redactor.flush()
            if truncated:
                # 输出被截断时，尾部可能只是密钥的前缀：丢弃这个不完整片段，
                # 不让密钥的一部分落盘
                tail = _drop_partial_secret_prefix(tail, self._secret)
            if tail:
                self._tails.append(tail)

    async def drain(self, *, truncated: bool = False) -> bool:
        """等待输出读到 EOF；超过上限则取消。返回是否在限内排空。

        遮盖后的尾部残留必须在确认步骤终态前落盘，因此这里统一写盘。
        ``truncated=True``（超时/取消导致命令非正常结束）时，尾部还可能只是
        密钥的不完整前缀，需丢弃，避免密钥片段落盘。
        """
        if not self._pumps:
            return True
        done, pending = await asyncio.wait(
            self._pumps, timeout=config.OUTPUT_DRAIN_GRACE_SECONDS
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            if task.cancelled():
                continue
            exc = task.exception()
            if exc is not None:
                self._tails.append(
                    f"[runner] 读取命令输出异常: {exc!r}\n".encode("utf-8")
                )
        for tail in self._tails:
            if truncated:
                tail = _drop_partial_secret_prefix(tail, self._secret)
            await self.write_bytes(tail)
        self._tails.clear()
        return not pending

    async def aclose(self) -> None:
        """异常路径兜底：取消仍未结束的读取任务、落盘残留、关闭文件描述符。"""
        if self._closed:
            return
        self._closed = True
        pending = [t for t in self._pumps if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        for tail in self._tails:
            try:
                await self.write_bytes(tail)
            except (OSError, ValueError):
                pass
        self._tails.clear()
        # 等待仍在途的写盘线程，确保关闭前不丢数据、不出现关闭后写入
        if self._write_tasks:
            await asyncio.gather(*list(self._write_tasks), return_exceptions=True)
        with self._write_lock:
            self._fh.close()


def _drop_partial_secret_prefix(tail: bytes, secret: Optional[str]) -> bytes:
    """截断路径专用：删除尾部那个"可能只是密钥前缀"的不完整片段。"""
    if not secret or not tail:
        return tail
    raw = secret.encode("utf-8")
    max_len = min(len(raw) - 1, len(tail))
    for size in range(max_len, 0, -1):
        if raw.startswith(tail[-size:]):
            return tail[:-size]
    return tail


class Scheduler:
    def __init__(self, db: Database) -> None:
        self.db = db
        self._slots = asyncio.Semaphore(config.MAX_PARALLEL)
        self._build_events: dict[int, asyncio.Event] = {}
        self._build_tasks: dict[int, asyncio.Task[None]] = {}
        # 仅在内存保留"含密钥"构建的原始命令；其余命令直接从 DB 读取
        self._commands: dict[tuple[int, str], str] = {}

    # ------------------------------------------------------------------ API

    async def submit(self, payload: BuildCreate) -> int:
        validate_dag(payload.steps)  # ValueError 由路由层转 400
        # 密钥只保存在本次调度的内存任务里，不进入 SQLite / 日志 / 响应
        secret = payload.secret.get_secret_value() if payload.secret is not None else None
        build_id = await self.db.create_build(payload.name, _now())
        log_dir = config.LOG_ROOT / str(build_id)
        log_dir.mkdir(parents=True, exist_ok=True)
        for step in payload.steps:
            log_path = log_dir / f"{step.id}.log"
            log_path.touch()
            await self.db.create_step(
                build_id,
                step.id,
                step.command,
                step.depends_on,
                step.timeout_seconds,
                str(log_path),
                secret=secret,
            )
            if secret is not None:
                # 命令若在 DB 中被遮盖，执行时仍需原值：只在内存保留
                self._commands[(build_id, step.id)] = step.command
        task = asyncio.create_task(
            self._run_build(build_id, secret), name=f"build-{build_id}"
        )
        self._build_tasks[build_id] = task
        task.add_done_callback(self._log_task_exception)
        return build_id

    async def cancel(self, build_id: int) -> tuple[Optional[dict[str, Any]], str]:
        """返回 (构建行或 None, 说明)。重复取消幂等，不改变已定终态。"""
        row = await self.db.get_build(build_id)
        if row is None:
            return None, "构建不存在"
        if row["status"] in BUILD_TERMINAL:
            return dict(row), f"构建已处于终态 {row['status']}，取消请求忽略"
        await self.db.request_cancel(build_id)
        event = self._build_events.get(build_id)
        if event is not None:
            event.set()
        return dict(row), "取消请求已受理，运行中的步骤将终止整个进程组"

    # ------------------------------------------------------------- 重启恢复

    async def recover(self) -> dict[str, int]:
        """API 启动时执行：先清理旧构建残留进程，再统一标记 interrupted。

        旧构建之外的进程（PID 已被复用、starttime 对不上）绝不动。
        恢复期间不恢复调度，未跑步骤一律不再启动。
        """
        stale = await self.db.list_nonterminal_builds()
        if not stale:
            return {"builds": 0, "killed_groups": 0}

        rows = await self.db.list_steps_for_builds(tuple(b["id"] for b in stale))
        grouped: dict[int, list[Any]] = {}
        for row in rows:
            grouped.setdefault(row["build_id"], []).append(row)

        killed_groups = 0
        for build in stale:
            build_id = build["id"]
            for step in grouped.get(build_id, []):
                if step["status"] not in ("running", "cleaning_up"):
                    continue
                pgid = step["pgid"]
                pid = step["pid"]
                starttime = step["proc_starttime"]
                if not pgid:
                    continue
                note: Optional[str] = None
                identity_ok = bool(
                    pid
                    and proc.is_same_process(pid, starttime)
                    and _safe_getpgid(pid) == pgid
                )
                members = await asyncio.to_thread(proc.list_pgid_members, pgid)
                if identity_ok:
                    note = "API 重启恢复：进程身份确认，终止旧进程组"
                elif members:
                    # 组长已死但组内仍有成员：组未空，pgid 不可能被复用，成员即残留
                    note = "API 重启恢复：组长已退出但组内仍有残留成员，强制清理"
                if note is None:
                    continue
                log_lines = [f"[runner] {note} build={build_id} step={step['step_uid']}"]
                cleared = await proc.terminate_process_group(
                    None, pgid, "重启清理", log_lines
                )
                killed_groups += 1
                self._append_log(step["log_path"], log_lines)
                if not cleared:
                    self._append_log(
                        step["log_path"], ["[runner] 警告: 重启清理超过硬等上限仍有残留"]
                    )

            for step in grouped.get(build_id, []):
                if step["status"] not in ("succeeded", "failed", "skipped", "cancelled"):
                    await self.db.set_step_status(
                        step["id"],
                        "interrupted",
                        _now(),
                        detail="API 进程重启，步骤被标记中断，不再启动",
                    )
                    self._append_log(
                        step["log_path"], ["[runner] API 重启：该步骤标记为 interrupted"]
                    )
            await self.db.set_build_status(
                build_id,
                "interrupted",
                _now(),
                detail="API 进程重启，旧构建中断，未启动步骤不再执行",
                started=build["started_at"] is None,
                finished=True,
            )
        return {"builds": len(stale), "killed_groups": killed_groups}

    # ------------------------------------------------------------- 构建主循环

    async def _run_build(self, build_id: int, secret: Optional[str] = None) -> None:
        event = asyncio.Event()
        self._build_events[build_id] = event
        # (步骤 uid, 步骤任务) 成对保存，避免用任务名反解 uid
        step_tasks: list[tuple[str, asyncio.Task[str]]] = []
        try:
            await self.db.set_build_status(
                build_id, "running", _now(), started=True
            )
            rows = await self.db.get_steps(build_id)
            statuses = {row["step_uid"]: row["status"] for row in rows}
            by_id = {row["step_uid"]: row for row in rows}

            while True:
                # 先对账：已完成的步骤任务把终态写回内存视图，否则主循环
                # 会一直看到 "running" 而无法推进/退出
                for uid, task in step_tasks:
                    if task.done() and statuses[uid] not in _STEP_FAIL_STATES | {"succeeded"}:
                        try:
                            statuses[uid] = task.result()
                        except Exception as exc:  # 任务异常按失败处理
                            statuses[uid] = "failed"
                            self._append_log(
                                by_id[uid]["log_path"],
                                [f"[runner] 步骤任务异常: {exc!r}"],
                                secret=secret,
                            )

                # 取消优先：未启动步骤不再启动，运行中的交给步骤任务自行终止
                if event.is_set():
                    for uid, st in statuses.items():
                        if st == "pending":
                            statuses[uid] = "cancelled"
                            await self.db.set_step_status(
                                by_id[uid]["id"],
                                "cancelled",
                                _now(),
                                detail="构建已取消，步骤未启动",
                            )
                    break

                progressed = False
                for uid, row in by_id.items():
                    if statuses[uid] != "pending":
                        continue
                    deps = json.loads(row["depends_on"])
                    dep_st = [statuses[d] for d in deps]
                    if any(s in _STEP_FAIL_STATES for s in dep_st):
                        statuses[uid] = "skipped"
                        await self.db.set_step_status(
                            row["id"],
                            "skipped",
                            _now(),
                            detail=f"上游步骤未成功，后代跳过: {deps}",
                        )
                        progressed = True
                        continue
                    # 依赖未全部结束则等下一轮；全部 succeeded 才启动
                    if any(s != "succeeded" for s in dep_st):
                        continue
                    task = asyncio.create_task(
                        self._run_step_with_slot(build_id, row, secret),
                        name=f"build-{build_id}-step-{uid}",
                    )
                    step_tasks.append((uid, task))
                    statuses[uid] = "running"
                    progressed = True

                if all(st in _STEP_FAIL_STATES or st == "succeeded" for st in statuses.values()):
                    break
                # 没有新推进时睡眠等待；有推进也短暂让出，避免忙等
                await asyncio.sleep(config.SCHEDULER_TICK if not progressed else 0)

            # 等待所有在途步骤（含进程组清理）落终态后再确认构建终态
            results = await asyncio.gather(
                *(task for _, task in step_tasks), return_exceptions=True
            )
            for (uid, _), result in zip(step_tasks, results):
                if isinstance(result, Exception):
                    statuses[uid] = "failed"
                else:
                    statuses[uid] = result

            final_rows = await self.db.get_steps(build_id)
            final_statuses = [r["status"] for r in final_rows]
            if "failed" in final_statuses or "interrupted" in final_statuses:
                final = "failed"
                detail = "存在失败步骤"
            elif "cancelled" in final_statuses:
                final = "cancelled"
                detail = "构建被取消"
            else:
                final = "succeeded"
                detail = "全部步骤成功"
            await self.db.set_build_status(
                build_id, final, _now(), detail=detail, finished=True
            )
        finally:
            self._build_events.pop(build_id, None)
            self._build_tasks.pop(build_id, None)
            for uid in {uid for (bid, uid) in self._commands if bid == build_id}:
                self._commands.pop((build_id, uid), None)

    # ------------------------------------------------------------- 单步执行

    async def _run_step_with_slot(
        self, build_id: int, row: Any, secret: Optional[str] = None
    ) -> str:
        """名额覆盖"启动 -> 运行 -> 进程组完全清空 -> 输出遮盖落盘 -> 终态落库"全过程。"""
        async with self._slots:
            # 排队期间构建可能已被取消：取消优先，不得再启动新进程
            event = self._build_events.get(build_id)
            if event is not None and event.is_set():
                await self.db.set_step_status(
                    row["id"],
                    "cancelled",
                    _now(),
                    detail="构建已取消，步骤未启动",
                )
                return "cancelled"
            return await self._run_step(build_id, row, secret)

    async def _run_step(
        self, build_id: int, row: Any, secret: Optional[str] = None
    ) -> str:
        step_pk = row["id"]
        step_uid = row["step_uid"]
        command = self._commands.get((build_id, step_uid), row["command"])
        timeout = float(row["timeout_seconds"])
        workdir = config.WORKDIR_ROOT / str(build_id)
        workdir.mkdir(parents=True, exist_ok=True)
        log_path = Path(row["log_path"])

        env = {
            **os.environ,
            "PIPELINE_BUILD_ID": str(build_id),
            "PIPELINE_STEP_ID": step_uid,
        }
        # 密钥仅注入本步骤进程的环境；无密钥构建不设置该变量，保持原行为
        if secret is not None:
            env["PIPELINE_SECRET"] = secret

        log_f = open(log_path, "ab", buffering=0)
        logs = _StepLog(log_f, secret)
        try:
            await logs.write_lines(
                [
                    f"[runner] build={build_id} step={step_uid} 开始",
                    f"[runner] workdir={workdir}",
                    f"[runner] command={command}",
                    f"[runner] timeout={timeout}s",
                ]
            )
            try:
                # 有密钥：命令输出必须经遮盖后才能落盘，因此走管道由 logs 泵出
                process, pid, pgid, starttime = await proc.spawn(
                    command, workdir, env, log_f, log_f, capture=logs.capture
                )
            except Exception as exc:  # 命令本身都无法启动
                await self.db.set_step_status(
                    step_pk, "failed", _now(), detail=f"进程启动失败: {exc}"
                )
                await logs.write_lines([f"[runner] 进程启动失败: {exc}"])
                return "failed"
            if logs.capture:
                logs.start_pumps(process.stdout, process.stderr)

            await self.db.set_step_process(step_pk, pid, pgid, starttime, _now())
            cancel_event = self._build_events[build_id]
            outcome, detail = await self._watch(
                process, timeout, cancel_event, wait_for_exit=not logs.capture
            )

            # 进入清理阶段即对外可见：终态尚未确认、名额仍占用
            await self.db.set_step_status(
                step_pk, "cleaning_up", _now(), detail=mask_text(detail, secret)
            )
            leftovers_before = await asyncio.to_thread(
                proc.list_pgid_members, pgid
            )
            had_leftovers = bool(leftovers_before)
            cleanup_log: list[str] = []
            if outcome == "timeout":
                reason = "步骤超时"
            elif outcome == "cancelled":
                reason = "构建取消"
            else:
                reason = "主命令退出后检查残留子进程"
            cleared = await proc.terminate_process_group(
                process, pgid, reason, cleanup_log, wait_exit=not logs.capture
            )
            # 进程组清空后、确认终态前：把输出读到 EOF 并遮盖落盘
            drained = await logs.drain(truncated=outcome != "exited")
            if not drained:
                cleanup_log.append(
                    f"[runner] 警告: 命令输出在 {config.OUTPUT_DRAIN_GRACE_SECONDS}s 内"
                    "未排空，已截断并丢弃不完整尾部"
                )
            await logs.write_lines(cleanup_log)
            exit_code = process.returncode

            if not cleared:
                status, final_detail = (
                    "failed",
                    f"{detail or ''}; 进程组在硬等上限内未清空".strip("; "),
                )
            elif outcome == "timeout":
                status, final_detail = "failed", detail
            elif outcome == "cancelled":
                status, final_detail = "cancelled", detail
            elif had_leftovers:
                status = "failed"
                final_detail = (
                    f"主命令已退出(exit={exit_code})，但检测到遗留子进程，"
                    "进程组清理后按失败处理"
                )
            elif exit_code == 0:
                status, final_detail = "succeeded", None
            else:
                status, final_detail = "failed", f"命令以非零状态退出: {exit_code}"

            # 先补齐输出，再落终态：终态对外可见时日志已完整且已遮盖
            await logs.write_lines(
                [
                    f"[runner] 步骤终态={status} exit={exit_code} "
                    f"遗留子进程={had_leftovers} detail={final_detail or '-'}"
                ]
            )
            await self.db.set_step_status(
                step_pk,
                status,
                _now(),
                exit_code=exit_code if isinstance(exit_code, int) else None,
                detail=mask_text(final_detail, secret),
            )
            return status
        finally:
            await logs.aclose()

    async def _watch(
        self,
        process: Any,
        timeout: float,
        cancel_event: asyncio.Event,
        *,
        wait_for_exit: bool = True,
    ) -> tuple[str, Optional[str]]:
        """三者竞速：进程退出 / 取消 / 超时。取消与超时只负责发信号，
        实际的进程组终止统一由调用方在清理阶段完成。

        ``wait_for_exit=False``（输出走管道）时，``process.wait()`` 会一直等到
        管道 EOF，若有进程逃逸出组仍持有管道就会误判为"未退出"。此时改为轮询
        ``returncode``：主命令一退出即可进入清理，残留输出由管道排空处理。
        """
        cancel_task = asyncio.create_task(cancel_event.wait())
        timeout_task = asyncio.create_task(asyncio.sleep(timeout))
        poll_task: Optional[asyncio.Task[None]] = None
        if wait_for_exit:
            wait_task: Optional[asyncio.Task[Any]] = asyncio.create_task(
                process.wait()
            )
        else:
            wait_task = None
            poll_task = asyncio.create_task(self._poll_exit(process))
        try:
            waiters = [t for t in (wait_task, poll_task, cancel_task, timeout_task) if t]
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            exited = (wait_task is not None and wait_task.done()) or (
                poll_task is not None and poll_task.done()
            )
            if exited:
                return "exited", None
            if cancel_task.done():
                return "cancelled", "构建已取消，终止整个进程组"
            return "timeout", f"步骤超过 {timeout}s 超时，终止整个进程组"
        finally:
            for task in (cancel_task, timeout_task, wait_task, poll_task):
                if task is not None:
                    task.cancel()
            await asyncio.gather(
                *(t for t in (cancel_task, timeout_task, wait_task, poll_task) if t),
                return_exceptions=True,
            )

    @staticmethod
    async def _poll_exit(process: Any) -> None:
        while process.returncode is None:
            await asyncio.sleep(config.PROC_POLL_INTERVAL)

    # ------------------------------------------------------------- 工具方法

    @staticmethod
    def _append_log(log_path: str, lines: list[str], secret: Optional[str] = None) -> None:
        try:
            text = "\n".join(lines) + "\n"
            if secret:
                # 防御：任何进入日志的内容都先遮盖
                text = mask_text(text, secret) or ""
            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write(text)
        except OSError:
            pass

    @staticmethod
    def _log_task_exception(task: asyncio.Task[Any]) -> None:
        if task.cancelled() or task.exception() is None:
            return
        # 构建任务内部已兜住大部分异常；这里仅留痕，避免静默吞掉
        import logging

        logging.getLogger("pipeline").exception(
            "构建任务异常: %s", task.exception()
        )


def _safe_getpgid(pid: int) -> Optional[int]:
    try:
        return os.getpgid(pid)
    except ProcessLookupError:
        return None
