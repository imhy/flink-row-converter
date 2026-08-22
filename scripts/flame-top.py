#!/usr/bin/env python3

# Copyright 2026 Sergey Sokolov
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Print self-hot frames or caller attribution from async-profiler HTML.

This converter-local tool is adapted from native-bench's Apache-2.0
`runner/flame_top.py`; it has no runtime or source dependency on native-bench.
"""

import argparse
import re
import sys
from collections import defaultdict
from pathlib import Path


def decode_pool(html: str) -> list[str]:
    match = re.search(r"const\s+cpool\s*=\s*\[(.*?)\];", html, re.DOTALL)
    if match:
        raw = re.findall(r"'((?:[^'\\]|\\.)*)'", match.group(1))
    else:
        items = re.findall(r"cpool\[(\d+)\]\s*=\s*'((?:[^'\\]|\\.)*)'", html)
        if not items:
            raise ValueError("could not find async-profiler cpool")
        raw = [value for _, value in sorted(items, key=lambda item: int(item[0]))]
    decoded = []
    previous = ""
    for encoded in raw:
        value = bytes(encoded, "utf-8").decode("unicode_escape")
        inherited = ord(value[0]) - 32 if value else 0
        if value and 0 <= inherited <= len(previous):
            value = previous[:inherited] + value[1:]
        decoded.append(value or previous)
        previous = decoded[-1]
    return decoded


def parse_frames(html: str) -> list[tuple[int, int, int]]:
    frames = []
    last_level = 0
    last_width = 0
    for match in re.finditer(r"\b([fun])\(([^)\n]+)\)", html):
        kind = match.group(1)
        parts = [part.strip() for part in match.group(2).split(",")]
        try:
            key = int(parts[0]) >> 3
            if kind == "f":
                level, width = int(parts[1]), int(parts[3])
            elif kind == "u":
                level = last_level + 1
                width = int(parts[1]) if len(parts) > 1 else last_width
            else:
                level = last_level
                width = int(parts[1]) if len(parts) > 1 else last_width
        except (IndexError, ValueError):
            continue
        frames.append((key, level, width))
        last_level, last_width = level, width
    return frames


def exclusive_samples(frames: list[tuple[int, int, int]]) -> dict[int, int]:
    totals = defaultdict(int)
    stack = []
    for index, level, width in frames:
        while stack and stack[-1][1] >= level:
            done = stack.pop()
            totals[done[0]] += max(0, done[2])
        if stack and stack[-1][1] == level - 1:
            stack[-1][2] -= width
        stack.append([index, level, width])
    while stack:
        done = stack.pop()
        totals[done[0]] += max(0, done[2])
    return totals


def frame_name(pool: list[str], index: int) -> str:
    return pool[index] if 0 <= index < len(pool) else f"<cpool[{index}]>"


def show_top(path: Path, top: int) -> None:
    html = path.read_text()
    pool = decode_pool(html)
    frames = parse_frames(html)
    exclusive = exclusive_samples(frames)
    inclusive = defaultdict(int)
    for index, _, width in frames:
        inclusive[index] += width
    total = sum(exclusive.values()) or 1
    print(f"\n=== {path} ({path.stat().st_size // 1024} KiB) ===")
    print(f"{'self %':>7} {'self':>10} {'inclusive':>10}  frame")
    for index, samples in sorted(exclusive.items(), key=lambda item: -item[1])[:top]:
        print(
            f"{samples * 100.0 / total:6.2f}% {samples:10d} "
            f"{inclusive[index]:10d}  {frame_name(pool, index)}"
        )


def show_callers(path: Path, pattern: str, top: int) -> None:
    html = path.read_text()
    pool = decode_pool(html)
    frames = parse_frames(html)
    matcher = re.compile(pattern)
    callers = defaultdict(int)
    stack = []
    matches = set()
    for index, level, width in frames:
        while stack and stack[-1][1] >= level:
            stack.pop()
        name = frame_name(pool, index)
        if matcher.search(name):
            matches.add(name)
            if stack:
                callers[stack[-1][0]] += width
        stack.append((index, level))
    total = sum(callers.values()) or 1
    print(f"\n=== {path} callers of /{pattern}/ ===")
    print(f"matched frames: {len(matches)}")
    print(f"{'%':>7} {'samples':>10}  caller")
    for index, samples in sorted(callers.items(), key=lambda item: -item[1])[:top]:
        print(f"{samples * 100.0 / total:6.2f}% {samples:10d}  {frame_name(pool, index)}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--top", type=int, default=25)
    parser.add_argument("--callers", metavar="REGEX")
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()
    for path in args.files:
        if not path.is_file():
            print(f"missing profile: {path}", file=sys.stderr)
            continue
        if args.callers:
            show_callers(path, args.callers, args.top)
        else:
            show_top(path, args.top)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
