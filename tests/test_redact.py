"""密钥遮盖器的纯单元测试：跨块边界、UTF-8、内存有界与截断安全。"""
from __future__ import annotations

import random

import pytest

from app.redact import MASK_TEXT, StreamRedactor, mask_text


def _feed(secret: bytes, data: bytes, chunk: int) -> bytes:
    red = StreamRedactor(secret)
    out = bytearray()
    for i in range(0, len(data), chunk):
        out += red.feed(data[i:i + chunk])
    out += red.flush()
    return bytes(out)


def test_mask_text_basic():
    assert mask_text("a-SECRET-b", "SECRET") == f"a-{MASK_TEXT}-b"
    assert mask_text(None, "SECRET") is None
    assert mask_text("abc", None) == "abc"
    assert mask_text("abc", "") == "abc"


@pytest.mark.parametrize("chunk", [1, 2, 3, 5, 7, 16, 63, 64, 128, 1024])
def test_redaction_independent_of_chunk_size(chunk: int):
    secret = b"CorrectHorseBatteryStaple"
    data = (b"A" * chunk + secret + b"B" * (chunk // 2 + 1)) * 4
    out = _feed(secret, data, chunk)
    assert secret not in out
    assert out.count(MASK_TEXT.encode()) == 4


def test_adjacent_secrets_are_all_redacted():
    secret = b"abcdefgh"
    out = _feed(secret, secret + secret + b"tail", 3)
    assert secret not in out
    assert out.count(MASK_TEXT.encode()) == 2
    assert out.endswith(b"tail")


def test_utf8_multibyte_not_corrupted():
    # 密钥是 ASCII；周围内容含中文与 emoji，跨任意块切割都不能被切成坏字节
    secret = b"tok12345678"
    text = "固件构建中文内容🙂".encode("utf-8")
    data = (text + secret + text) * 20
    for chunk in (1, 2, 3, 4, 5, 7, 9, 13):
        out = _feed(secret, data, chunk)
        out.decode("utf-8")  # 严格解码：不得出现被截断的多字节序列
        assert secret not in out


def test_partial_secret_at_end_is_not_emitted():
    secret = b"0123456789abcdef"
    # 结尾只给密钥前半段：收尾时必须原样吐出（不是密钥）而不是丢弃或拼成密钥
    data = b"prefix-" + secret[:7]
    out = _feed(secret, data, 4)
    assert out == data
    assert secret not in out


def test_memory_stays_bounded_on_large_stream():
    secret = b"HugeStreamSecret12345"
    red = StreamRedactor(secret)
    chunk = b"x" * 65536 + secret
    peak = 0
    for _ in range(256):  # ~16MB
        red.feed(chunk)
        peak = max(peak, len(red._buffer))
    red.flush()
    assert peak <= len(secret) + 4  # 只保留跨块候选，不随输出增长


def test_no_secret_is_passthrough_without_buffering():
    red = StreamRedactor(None)
    data = b"arbitrary bytes \x00\xff"
    assert red.feed(data) == data
    assert red.flush() == b""


def test_flush_is_idempotent_and_blocks_later_feeds():
    red = StreamRedactor(b"secretvalue")
    red.feed(b"abc")
    assert red.flush() == b"abc"
    assert red.flush() == b""
    with pytest.raises(RuntimeError):
        red.feed(b"more")


def test_random_chunking_never_leaks():
    rng = random.Random(1234)
    secret = b"RandomChunkSecretXYZ"
    payloads = [bytes(rng.randrange(32, 127) for _ in range(rng.randrange(0, 40)))]
    base = payloads[0]
    data = (base + secret) * 30
    for _ in range(50):
        out = bytearray()
        red = StreamRedactor(secret)
        i = 0
        while i < len(data):
            n = rng.randrange(1, 12)
            out += red.feed(data[i:i + n])
            i += n
        out += red.flush()
        assert secret not in bytes(out)
