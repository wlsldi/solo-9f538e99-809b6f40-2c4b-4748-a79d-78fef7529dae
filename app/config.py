"""全局配置，全部可通过环境变量覆盖，便于容器与测试使用。"""
from __future__ import annotations

import os
from pathlib import Path


def _env_float(name: str, default: str) -> float:
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return float(default)


# 数据根目录：SQLite、每构建工作目录、步骤日志都放在这里，compose 中挂载为卷
DATA_DIR = Path(os.environ.get("PIPELINE_DATA_DIR", str(Path.cwd() / "data")))
DB_PATH = DATA_DIR / "pipeline.db"
WORKDIR_ROOT = DATA_DIR / "workdir"
LOG_ROOT = DATA_DIR / "logs"

# 业务约束
MAX_STEPS = int(os.environ.get("PIPELINE_MAX_STEPS", "12"))
MAX_PARALLEL = int(os.environ.get("PIPELINE_MAX_PARALLEL", "2"))
TIMEOUT_CAP_SECONDS = _env_float("PIPELINE_TIMEOUT_CAP_SECONDS", "86400")

# 进程组清理时序：先 SIGTERM 宽限，再 SIGKILL 硬等；硬等有界，避免永久挂死
TERM_GRACE_SECONDS = _env_float("PIPELINE_TERM_GRACE_SECONDS", "5")
KILL_GRACE_SECONDS = _env_float("PIPELINE_KILL_GRACE_SECONDS", "60")

# 轮询间隔（秒）
PROC_POLL_INTERVAL = _env_float("PIPELINE_PROC_POLL_INTERVAL", "0.1")
SCHEDULER_TICK = _env_float("PIPELINE_SCHEDULER_TICK", "0.2")

# 日志接口单次最多返回字节数
LOG_MAX_BYTES = int(os.environ.get("PIPELINE_LOG_MAX_BYTES", str(1024 * 1024)))

# 单次构建密钥：仅存在于内存，长度与字符集在此收口
SECRET_MIN_LENGTH = 8
SECRET_MAX_LENGTH = 128

# 有密钥构建的输出采集：分块读取并即遮盖后落盘，缓冲区有界
OUTPUT_CHUNK_SIZE = int(os.environ.get("PIPELINE_OUTPUT_CHUNK_SIZE", str(64 * 1024)))
# 进程组清理后等待输出管道排空的硬上限（防止逃逸出组的进程一直持有管道）
OUTPUT_DRAIN_GRACE_SECONDS = _env_float("PIPELINE_OUTPUT_DRAIN_GRACE_SECONDS", "10")


def ensure_dirs() -> None:
    for path in (DATA_DIR, WORKDIR_ROOT, LOG_ROOT):
        path.mkdir(parents=True, exist_ok=True)
