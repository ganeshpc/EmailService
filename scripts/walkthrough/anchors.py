"""Find a scene's source window from a unique text anchor."""

from dataclasses import dataclass
from pathlib import Path


class AnchorError(Exception):
    """An anchor is missing, ambiguous, or outside its window."""


@dataclass
class Window:
    """Lines taken from one source file, with highlight indexes into `lines`."""

    lines: list[str]
    start_lineno: int
    highlight: list[int]


def _fail(topic: str, scene: str, kind: str, filename: str, anchor: str, count: int, lines: list[int]) -> None:
    shown = anchor if len(anchor) <= 200 else anchor[:200] + "..."
    where = ", ".join(str(n) for n in lines) if lines else "none"
    raise AnchorError(
        f"anchor error: topic {topic!r} scene {scene!r}: {kind} matched {count} times\n"
        f"  file: {filename}\n"
        f"  anchor: {shown!r}\n"
        f"  lines: {where}"
    )


def _span(text: str, needle: str, topic: str, scene: str, kind: str, filename: str) -> tuple[int, int]:
    """Return the 0-based inclusive line span of the only match of `needle`."""
    if needle.strip() == "":
        _fail(topic, scene, kind, filename, needle, 0, [])
    count = text.count(needle)
    if count != 1:
        found = []
        start = 0
        while True:
            at = text.find(needle, start)
            if at < 0:
                break
            found.append(text.count("\n", 0, at) + 1)
            start = at + max(1, len(needle))
        _fail(topic, scene, kind, filename, needle, count, found)
    at = text.index(needle)
    last = at + len(needle) - 1
    return text.count("\n", 0, at), text.count("\n", 0, last)


def resolve(text: str, scene, filename: str) -> Window:
    """Slice `text` to the scene window. `scene` needs the anchor fields and `topic_id`."""
    topic = scene.topic_id
    name = scene.id
    start, _start_end = _span(text, scene.anchor, topic, name, "anchor", filename)
    if scene.end is None:
        end = _start_end
    else:
        end_start, end = _span(text, scene.end, topic, name, "end anchor", filename)
        if end_start < start:
            raise AnchorError(
                f"anchor error: topic {topic!r} scene {name!r}: end anchor is before the start anchor\n"
                f"  file: {filename}\n"
                f"  anchor: {scene.end!r}\n"
                f"  lines: {end_start + 1}"
            )
    lines = text.splitlines()
    lo = max(0, start - scene.pad_before)
    hi = min(len(lines) - 1, end + scene.pad_after)
    chunk = [line.expandtabs(4).rstrip() for line in lines[lo : hi + 1]]
    indexes = []
    for needle in scene.highlight:
        hits = [i for i, line in enumerate(chunk) if needle in line]
        if len(hits) != 1:
            where = [lo + i + 1 for i in hits]
            _fail(topic, name, "highlight", filename, needle, len(hits), where)
        indexes.append(hits[0])
    return Window(chunk, lo + 1, indexes)


def read_source(repo: Path, relative: str, topic: str, scene: str) -> str:
    path = Path(relative)
    if path.is_absolute() or ".." in path.parts:
        raise AnchorError(
            f"anchor error: topic {topic!r} scene {scene!r}: file must stay inside the repository\n"
            f"  file: {relative}\n"
            f"  anchor: ''"
        )
    full = repo / path
    if not full.is_file():
        raise AnchorError(
            f"anchor error: topic {topic!r} scene {scene!r}: file not found\n"
            f"  file: {relative}\n"
            f"  anchor: ''"
        )
    return full.read_text(encoding="utf-8")
