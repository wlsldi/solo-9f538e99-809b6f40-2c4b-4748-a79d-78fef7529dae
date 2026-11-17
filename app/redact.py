"""密钥遮盖工具：原值只存在于内存，任何写盘/对外文本前先替换。

设计要点：
- ``StreamRedactor`` 面向命令的 stdout/stderr 字节流，按块喂入、按块吐出，
  内部最多保留 ``len(secret) - 1`` 个字节的尾巴，用于识别跨块边界的密钥，
  因此内存占用有界，不会因为输出很大而累积。
- 密钥限定为可打印 ASCII（< 0x80），UTF-8 多字节序列由 >= 0x80 的字节组成，
  不可能与密钥字节混淆；同时吐出时避免把多字节字符切成两半。
- 遮盖文本固定为 ``[REDACTED]``，不含密钥片段。
"""
from __future__ import annotations

from typing import Optional, Union

MASK_BYTES = b"[REDACTED]"
MASK_TEXT = MASK_BYTES.decode("ascii")


def mask_text(text: Optional[str], secret: Optional[str]) -> Optional[str]:
    """把文本中出现的密钥原值替换为遮盖标记；无密钥时原样返回。"""
    if not text or not secret:
        return text
    return text.replace(secret, MASK_TEXT)


class StreamRedactor:
    """有界的流式密钥遮盖器。

    用法::

        red = StreamRedactor(secret)
        red.feed(chunk)   # -> 可安全落盘的字节（可能为空）
        red.flush()       # -> 收尾剩余字节，只能有效调用一次

    ``feed`` 与 ``flush`` 都可能在任意块边界切开密钥，因此由本类统一保留
    尾部候选字节，直到下一个块到达或显式收尾。
    """

    def __init__(self, secret: Optional[Union[str, bytes]]) -> None:
        if isinstance(secret, str):
            secret = secret.encode("utf-8")
        self._secret: bytes = secret or b""
        self._buffer = bytearray()
        self._flushed = False
        # 长度 L 的密钥最多有 L-1 字节跨在块边界上
        self._keep = max(len(self._secret) - 1, 0)

    @property
    def secret_bytes(self) -> bytes:
        return self._secret

    def feed(self, data: bytes) -> bytes:
        if self._flushed:
            raise RuntimeError("StreamRedactor 已收尾，不能再 feed")
        if not data:
            return b""
        if not self._secret:
            # 无密钥：不缓冲，直接透传，保证大输出不被滞留
            return data
        self._buffer.extend(data)
        return self._drain(final=False)

    def flush(self) -> bytes:
        """吐出剩余字节。幂等：重复调用返回空。"""
        if self._flushed:
            return b""
        self._flushed = True
        if not self._secret:
            self._buffer.clear()
            return b""
        return self._drain(final=True)

    # ------------------------------------------------------------------ 内部

    def _drain(self, final: bool) -> bytes:
        out = bytearray()
        secret = self._secret
        while True:
            # 只在缓冲区里确实存在完整密钥时替换；跨块候选留在尾部
            idx = self._buffer.find(secret)
            if idx < 0:
                break
            out += self._buffer[:idx]
            out += MASK_BYTES
            del self._buffer[: idx + len(secret)]

        if final:
            out += self._buffer
            self._buffer.clear()
            return bytes(out)

        cut = len(self._buffer) - self._keep
        if cut <= 0:
            return bytes(out)
        # 不把 UTF-8 多字节字符切成两半：若切点落在续字节上则回退到字符起点。
        # 最多回退 3 字节（UTF-8 字符最多 4 字节），否则病态数据会让缓冲区无界增长。
        back = 0
        while back < 3 and cut - back > 0 and (self._buffer[cut - back] & 0xC0) == 0x80:
            back += 1
        cut -= back
        if cut > 0:
            out += self._buffer[:cut]
            del self._buffer[:cut]
        return bytes(out)
