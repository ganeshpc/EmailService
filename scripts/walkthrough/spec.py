"""Load the declarative walkthrough topics."""

from dataclasses import dataclass
from pathlib import Path

import yaml


class SpecError(Exception):
    """The topic files are missing a field or use an unknown one."""


@dataclass
class Scene:
    topic_id: str
    id: str
    file: str
    anchor: str
    end: str | None
    pad_before: int
    pad_after: int
    highlight: list[str]
    caption: str
    hold: float


@dataclass
class Topic:
    id: str
    title: str
    gif: str
    scenes: list[Scene]


_TOPIC_KEYS = {"id", "title", "gif", "scenes"}
_SCENE_KEYS = {"id", "file", "anchor", "end", "pad_before", "pad_after", "highlight", "caption", "hold"}


def _need(data: dict, key: str, where: str):
    if key not in data:
        raise SpecError(f"{where}: missing {key}")
    return data[key]


def _unknown(data: dict, allowed: set[str], where: str) -> None:
    extra = sorted(set(data) - allowed)
    if extra:
        raise SpecError(f"{where}: unknown fields {', '.join(extra)}")


def _scene(raw: dict, topic_id: str, index: int) -> Scene:
    where = f"topic {topic_id!r} scene #{index}"
    if not isinstance(raw, dict):
        raise SpecError(f"{where}: expected a mapping")
    _unknown(raw, _SCENE_KEYS, where)
    sid = str(_need(raw, "id", where)).strip()
    where = f"topic {topic_id!r} scene {sid!r}"
    highlight = _need(raw, "highlight", where)
    if not isinstance(highlight, list) or not highlight or not all(isinstance(item, str) and item.strip() for item in highlight):
        raise SpecError(f"{where}: highlight must be a non-empty list of strings")
    caption = " ".join(str(_need(raw, "caption", where)).split())
    if not caption:
        raise SpecError(f"{where}: caption is empty")
    hold = _need(raw, "hold", where)
    if isinstance(hold, bool) or not isinstance(hold, (int, float)):
        raise SpecError(f"{where}: hold must be seconds")
    hold = float(hold)
    if hold < 4 or hold > 12:
        raise SpecError(f"{where}: hold must be from 4 to 12 seconds, got {hold}")
    pad_before = int(raw.get("pad_before", 0))
    pad_after = int(raw.get("pad_after", 0))
    if pad_before < 0 or pad_after < 0:
        raise SpecError(f"{where}: pad_before and pad_after must be >= 0")
    end = raw.get("end")
    return Scene(
        topic_id=topic_id,
        id=sid,
        file=str(_need(raw, "file", where)).strip(),
        anchor=str(_need(raw, "anchor", where)),
        end=None if end is None else str(end),
        pad_before=pad_before,
        pad_after=pad_after,
        highlight=[item for item in highlight],
        caption=caption,
        hold=hold,
    )


def _topic(raw: dict, source: Path) -> Topic:
    where = f"{source.name}"
    if not isinstance(raw, dict):
        raise SpecError(f"{where}: expected a mapping")
    _unknown(raw, _TOPIC_KEYS, where)
    tid = str(_need(raw, "id", where)).strip()
    gif = str(_need(raw, "gif", where)).strip()
    if "/" in gif or not gif.endswith(".gif"):
        raise SpecError(f"topic {tid!r}: gif must be a file name ending in .gif")
    scenes_raw = _need(raw, "scenes", where)
    if not isinstance(scenes_raw, list) or not scenes_raw:
        raise SpecError(f"topic {tid!r}: scenes must be a non-empty list")
    scenes = [_scene(item, tid, i + 1) for i, item in enumerate(scenes_raw)]
    ids = [scene.id for scene in scenes]
    if len(ids) != len(set(ids)):
        raise SpecError(f"topic {tid!r}: duplicate scene id")
    return Topic(id=tid, title=str(_need(raw, "title", where)).strip(), gif=gif, scenes=scenes)


def load_topics(root: Path, only: str | None) -> list[Topic]:
    """Load every topic listed in walkthrough.yaml. `root` is scripts/walkthrough."""
    manifest = root / "walkthrough.yaml"
    listed = yaml.safe_load(manifest.read_text(encoding="utf-8"))
    if not isinstance(listed, dict) or not isinstance(listed.get("topics"), list):
        raise SpecError("walkthrough.yaml: expected topics: [paths]")
    topics = []
    for item in listed["topics"]:
        path = root / str(item)
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        topic = _topic(raw, path)
        topics.append(topic)
    ids = [topic.id for topic in topics]
    if len(ids) != len(set(ids)):
        raise SpecError("duplicate topic id")
    gifs = [topic.gif for topic in topics]
    if len(gifs) != len(set(gifs)):
        raise SpecError("duplicate gif file name")
    if only is not None:
        topics = [topic for topic in topics if topic.id == only]
        if not topics:
            raise SpecError(f"no topic with id {only!r}")
    return topics