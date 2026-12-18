"""Rebuild docs/walkthrough GIFs from the topic files and the current source.

Run from anywhere. Paths in the topic files are relative to the repository root.
"""

import sys

sys.dont_write_bytecode = True

import argparse
import shutil
import tempfile
from pathlib import Path

from anchors import AnchorError, read_source, resolve
from encode import EncodeError, encode_gif, probe, write_concat
from paint import (
    SETTLE,
    canvas_size,
    draw_frame,
    font_candidates,
    frame_plan,
    layout_window,
    load_fonts,
)
from spec import SpecError, load_topics

REPO = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
OUT = REPO / "docs" / "walkthrough"
TRANSITION = sum(item[2] for item in SETTLE)
LIMIT_ONE = 3 * 1024 * 1024
LIMIT_ALL = 15 * 1024 * 1024


def _ffmpeg(explicit: str) -> tuple[str, str]:
    ffmpeg = explicit if Path(explicit).is_file() else shutil.which("ffmpeg")
    if not ffmpeg:
        raise SystemExit(f"ffmpeg not found at {explicit} or on PATH")
    ffprobe = str(Path(ffmpeg).with_name("ffprobe"))
    if not Path(ffprobe).is_file():
        found = shutil.which("ffprobe")
        if not found:
            raise SystemExit(f"ffprobe not found next to {ffmpeg}")
        ffprobe = found
    return ffmpeg, ffprobe


def _windows(topics):
    built = []
    errors = []
    for topic in topics:
        windows = []
        for scene in topic.scenes:
            try:
                text = read_source(REPO, scene.file, topic.id, scene.id)
                windows.append(resolve(text, scene, scene.file))
            except AnchorError as err:
                errors.append(str(err))
                windows.append(None)
        built.append(windows)
    if errors:
        sys.stderr.write("\n".join(errors) + "\n")
        raise SystemExit(1)
    return built


def _planned(topic) -> float:
    return sum(scene.hold + TRANSITION for scene in topic.scenes)


def _check(topics, fonts) -> None:
    print(f"transition {TRANSITION:.2f}s before each hold")
    for topic in topics:
        windows = []
        for scene in topic.scenes:
            text = read_source(REPO, scene.file, topic.id, scene.id)
            window = resolve(text, scene, scene.file)
            windows.append(window)
            layout = layout_window(window, scene.caption, fonts)
            end = window.start_lineno + len(window.lines) - 1
            words = len(scene.caption.split())
            print(
                f"  {topic.id}/{scene.id}  {scene.file.split('/')[-1]}  "
                f"lines {window.start_lineno}-{end}  {len(window.lines)} source  "
                f"{len(layout.rows)} visual  {words} words  hold {scene.hold:.1f}s"
            )
        total = _planned(topic)
        print(f"{topic.id}: {len(topic.scenes)} scenes, planned {total:.1f}s -> {topic.gif}")
        if not 10 <= total <= 40:
            raise SystemExit(f"{topic.id} planned duration {total:.1f}s is outside 10-40s")


def _render_topic(topic, windows, fonts, ffmpeg: str, tmp: Path) -> Path:
    layouts = [layout_window(window, scene.caption, fonts) for window, scene in zip(windows, topic.scenes)]
    _code_h, _caption_h, image_h = canvas_size(layouts)
    shots = []
    for index, (scene, window, layout) in enumerate(zip(topic.scenes, windows, layouts), start=1):
        for shift, active, seconds in frame_plan(window.highlight, scene.hold):
            shots.append((index, scene, window, layout, shift, active, seconds))
    frames = []
    cache = {}
    for shot_index, (index, scene, window, layout, shift, active, seconds) in enumerate(shots):
        key = (index, shift, tuple(active))
        if key not in cache:
            image = draw_frame(
                topic.title, index, len(topic.scenes), scene.file, window, layout,
                image_h, shift, active, fonts,
            )
            path = tmp / f"{topic.id}-{shot_index:03d}.png"
            image.save(path, "PNG")
            cache[key] = path
        frames.append((cache[key], seconds))
    concat = tmp / f"{topic.id}.ffconcat"
    write_concat(frames, concat)
    gif = OUT / topic.gif
    encode_gif(ffmpeg, concat, gif, tmp / f"{topic.id}-palette.png")
    return gif


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild the code-walkthrough GIFs from the current source.")
    parser.add_argument("--check", action="store_true", help="resolve every anchor and print the plan")
    parser.add_argument("--only", help="build one topic id")
    parser.add_argument("--font", help="monospace font file; overrides WALKTHROUGH_FONT")
    parser.add_argument("--ffmpeg", default="/opt/homebrew/bin/ffmpeg")
    args = parser.parse_args()

    try:
        topics = load_topics(HERE, args.only)
    except SpecError as err:
        sys.stderr.write(f"spec error: {err}\n")
        raise SystemExit(1) from err

    fonts_path = font_candidates(args.font)
    if not fonts_path:
        raise SystemExit("no monospace font found; pass --font or set WALKTHROUGH_FONT")
    fonts = load_fonts(fonts_path[0])
    print(f"font {fonts_path[0]}")

    try:
        windows = _windows(topics)
    except SystemExit:
        raise
    if args.check:
        _check(topics, fonts)
        return

    for topic in topics:
        total = _planned(topic)
        if not 10 <= total <= 40:
            raise SystemExit(f"{topic.id} planned duration {total:.1f}s is outside 10-40s")

    ffmpeg, ffprobe = _ffmpeg(args.ffmpeg)
    OUT.mkdir(parents=True, exist_ok=True)
    made = []
    for topic, topic_windows in zip(topics, windows):
        print(f"rendering {topic.id} ({len(topic.scenes)} scenes, planned {_planned(topic):.1f}s)")
        with tempfile.TemporaryDirectory(prefix="walkthrough-") as tmp:
            gif = _render_topic(topic, topic_windows, fonts, ffmpeg, Path(tmp))
        duration, width, height = probe(ffprobe, gif)
        size = gif.stat().st_size
        print(f"  {gif.relative_to(REPO)}  {size / 1e6:.2f} MB  {duration:.2f}s  {width}x{height}")
        if size > LIMIT_ONE:
            raise SystemExit(f"{gif.name} is over 3 MB")
        if not 10 <= duration <= 40.5:
            raise SystemExit(f"{gif.name} duration {duration:.2f}s is outside 10-40s")
        made.append((gif, size))
    total = sum(size for _gif, size in made)
    print(f"total {total / 1e6:.2f} MB across {len(made)} GIFs")
    if args.only is None and total > LIMIT_ALL:
        raise SystemExit("GIFs together are over 15 MB")


if __name__ == "__main__":
    try:
        main()
    except EncodeError as err:
        sys.stderr.write(str(err) + "\n")
        raise SystemExit(1) from err