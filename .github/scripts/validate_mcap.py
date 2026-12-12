#!/usr/bin/env python3
"""Validate the MCAP record emitted by a ROS input smoke test."""

from __future__ import annotations

import argparse
import binascii
import json
import struct
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

MAGIC = b"\x89MCAP\r\n\x1a\n"
SCHEMA = 0x03
CHANNEL = 0x04
MESSAGE = 0x05
CHUNK = 0x06
FOOTER = 0x08
METADATA = 0x0C
DATA_END = 0x0F


class InvalidMcap(ValueError):
    pass


def u16(data: bytes, pos: int) -> tuple[int, int]:
    if pos + 2 > len(data):
        raise InvalidMcap("truncated uint16")
    return struct.unpack_from("<H", data, pos)[0], pos + 2


def u32(data: bytes, pos: int) -> tuple[int, int]:
    if pos + 4 > len(data):
        raise InvalidMcap("truncated uint32")
    return struct.unpack_from("<I", data, pos)[0], pos + 4


def u64(data: bytes, pos: int) -> tuple[int, int]:
    if pos + 8 > len(data):
        raise InvalidMcap("truncated uint64")
    return struct.unpack_from("<Q", data, pos)[0], pos + 8


def string(data: bytes, pos: int) -> tuple[str, int]:
    size, pos = u32(data, pos)
    end = pos + size
    if end > len(data):
        raise InvalidMcap("truncated string")
    try:
        return data[pos:end].decode("utf-8"), end
    except UnicodeDecodeError as exc:
        raise InvalidMcap("invalid UTF-8 string") from exc


def blob(data: bytes, pos: int) -> tuple[bytes, int]:
    size, pos = u32(data, pos)
    end = pos + size
    if end > len(data):
        raise InvalidMcap("truncated byte array")
    return data[pos:end], end

def string_map(data: bytes) -> dict[str, str]:
    values: dict[str, str] = {}
    pos = 0
    while pos < len(data):
        key, pos = string(data, pos)
        value, pos = string(data, pos)
        values[key] = value
    if pos != len(data):
        raise InvalidMcap("metadata map was not fully consumed")
    return values


def decompress(payload: bytes, compression: str, expected_size: int) -> bytes:
    if not compression:
        decoded = payload
    elif compression == "zstd":
        try:
            decoded = subprocess.run(
                ["zstd", "-q", "-d", "-c"], input=payload, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=True,
            ).stdout
        except (OSError, subprocess.CalledProcessError) as exc:
            raise InvalidMcap("zstd decompression failed (install zstd)") from exc
    elif compression == "lz4":
        try:
            decoded = subprocess.run(
                ["lz4", "-q", "-d", "-c"], input=payload, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=True,
            ).stdout
        except (OSError, subprocess.CalledProcessError) as exc:
            raise InvalidMcap("lz4 decompression failed (install lz4)") from exc
    else:
        raise InvalidMcap(f"unsupported compression {compression!r}")
    if len(decoded) != expected_size:
        raise InvalidMcap(f"chunk size is {len(decoded)}, expected {expected_size}")
    return decoded


@dataclass
class Mcap:
    schemas: dict[int, tuple[str, str, bytes]]
    channels: dict[int, tuple[int, str, str]]
    messages: list[tuple[int, int, bytes]]
    metadata: list[tuple[str, dict[str, str]]]
    compressions: set[str]


def parse_records(data: bytes, result: Mcap, top_level: bool = True) -> None:
    pos = 0
    while pos < len(data):
        if pos + 9 > len(data):
            raise InvalidMcap("truncated record framing")
        opcode = data[pos]
        length = struct.unpack_from("<Q", data, pos + 1)[0]
        pos += 9
        end = pos + length
        if end > len(data):
            raise InvalidMcap("record extends beyond MCAP data")
        body = data[pos:end]
        pos = end

        if opcode == SCHEMA:
            ident, p = u16(body, 0)
            name, p = string(body, p)
            encoding, p = string(body, p)
            schema_data, p = blob(body, p)
            if p != len(body):
                raise InvalidMcap("unexpected Schema bytes")
            result.schemas[ident] = (name, encoding, schema_data)
        elif opcode == CHANNEL:
            ident, p = u16(body, 0)
            schema_id, p = u16(body, p)
            topic, p = string(body, p)
            encoding, p = string(body, p)
            _, p = blob(body, p)  # metadata map is length-delimited
            if p != len(body):
                raise InvalidMcap("unexpected Channel bytes")
            result.channels[ident] = (schema_id, topic, encoding)
        elif opcode == MESSAGE:
            channel_id, p = u16(body, 0)
            sequence, p = u32(body, p)
            log_time, p = u64(body, p)
            _, p = u64(body, p)  # publish time
            payload = body[p:]
            if not payload:
                raise InvalidMcap("empty Message payload")
            result.messages.append((channel_id, log_time, payload))
        elif opcode == CHUNK:
            p = 0
            _, p = u64(body, p)
            _, p = u64(body, p)
            uncompressed_size, p = u64(body, p)
            uncompressed_crc, p = u32(body, p)
            compression, p = string(body, p)
            decoded = decompress(body[p:], compression, uncompressed_size)
            if binascii.crc32(decoded) & 0xFFFFFFFF != uncompressed_crc:
                raise InvalidMcap("chunk CRC mismatch")
            result.compressions.add(compression or "none")
            parse_records(decoded, result, top_level=False)
        elif opcode == METADATA:
            name, p = string(body, 0)
            metadata_blob, p = blob(body, p)
            if p != len(body):
                raise InvalidMcap("unexpected Metadata bytes")
            result.metadata.append((name, string_map(metadata_blob)))
        elif opcode == DATA_END:
            if len(body) != 4:
                raise InvalidMcap("invalid DataEnd length")
        elif opcode == FOOTER:
            if top_level and len(body) != 20:
                raise InvalidMcap("invalid Footer length")
        elif top_level:
            if opcode not in (0x01, 0x02, 0x07, 0x0D, 0x0E):
                raise InvalidMcap(f"unknown top-level opcode 0x{opcode:02x}")
    if pos != len(data):
        raise InvalidMcap("record parser did not consume input")


def validate(path: Path, args: argparse.Namespace) -> None:
    raw = path.read_bytes()
    if len(raw) < 2 * len(MAGIC) or raw[: len(MAGIC)] != MAGIC or raw[-len(MAGIC) :] != MAGIC:
        raise InvalidMcap("missing MCAP magic at beginning or end")
    parsed = Mcap({}, {}, [], [], set())
    parse_records(raw[len(MAGIC) : -len(MAGIC)], parsed)
    if not parsed.messages:
        raise InvalidMcap("MCAP contains no Message records")
    if len(parsed.messages) < args.min_messages:
        raise InvalidMcap(
            f"MCAP contains {len(parsed.messages)} messages, expected at least {args.min_messages}"
        )
    if args.compression not in parsed.compressions:
        raise InvalidMcap(
            f"MCAP chunks did not use expected compression {args.compression!r}: {parsed.compressions}"
        )
    if args.require_label_key or args.require_label:
        label_metadata = next(
            (fields for name, fields in parsed.metadata if name == "reduct.record_labels"),
            None,
        )
        if label_metadata is None:
            raise InvalidMcap("MCAP has no reduct.record_labels metadata")
        try:
            label_index = json.loads(label_metadata["index"])
        except (KeyError, json.JSONDecodeError) as exc:
            raise InvalidMcap("invalid reduct.record_labels metadata") from exc
        if not isinstance(label_index, dict) or not label_index:
            raise InvalidMcap("reduct.record_labels metadata has no samples")
        labels = list(label_index.values())
        if not all(isinstance(value, dict) for value in labels):
            raise InvalidMcap("reduct.record_labels metadata has invalid samples")
        for key in args.require_label_key:
            if not all(key in value for value in labels):
                raise InvalidMcap(f"label key {key!r} is missing from some samples")
        for requirement in args.require_label:
            key, separator, expected = requirement.partition("=")
            if not separator or not key or not all(
                value.get(key) == expected for value in labels
            ):
                raise InvalidMcap(f"label {requirement!r} is missing or has the wrong value")
    matching = 0
    previous_time = -1
    for channel_id, log_time, payload in parsed.messages:
        if log_time < previous_time:
            raise InvalidMcap("message timestamps are not ordered")
        previous_time = log_time
        if channel_id not in parsed.channels:
            raise InvalidMcap(f"Message references unknown channel {channel_id}")
        schema_id, topic, encoding = parsed.channels[channel_id]
        if topic != args.topic or encoding != args.message_encoding:
            continue
        if schema_id not in parsed.schemas:
            raise InvalidMcap(f"channel references unknown schema {schema_id}")
        name, schema_encoding, schema_data = parsed.schemas[schema_id]
        if name != args.schema_name or schema_encoding != args.schema_encoding or not schema_data:
            continue
        if args.payload_substring and args.payload_substring.encode() not in payload:
            continue
        matching += 1
    if matching < args.min_messages:
        raise InvalidMcap(f"only {matching} messages matched expected ROS schema/channel/payload")
    print(f"validated {matching} MCAP message(s), compression={sorted(parsed.compressions)}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--compression", choices=("zstd", "lz4", "none"), required=True)
    parser.add_argument("--schema-name", required=True)
    parser.add_argument("--schema-encoding", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--message-encoding", required=True)
    parser.add_argument("--min-messages", type=int, default=1)
    parser.add_argument("--payload-substring")
    parser.add_argument("--require-label-key", action="append", default=[])
    parser.add_argument("--require-label", action="append", default=[])
    args = parser.parse_args()
    try:
        validate(args.path, args)
    except (InvalidMcap, OSError) as exc:
        print(f"MCAP validation failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
