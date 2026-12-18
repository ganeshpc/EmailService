"""Turn timed PNG frames into a GIF with ffmpeg's palette filters."""

import subprocess
from pathlib import Path


class EncodeError(Exception):
    """ffmpeg or ffprobe failed, or the GIF missed a size or duration limit."""


def write_concat(frames: list[tuple[Path, float]], path: Path) -> None:
    """Write an ffconcat list. The last frame is repeated so its duration is kept."""
    lines = ["ffconcat version 1.0"]
    for frame, duration in frames:
        lines.append(f"file '{frame}'")
        lines.append(f"duration {duration:.3f}")
    lines.append(f"file '{frames[-1][0]}'")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _run(cmd: list[str]) -> str:
    done = subprocess.run(cmd, capture_output=True, text=True)
    if done.returncode != 0:
        raise EncodeError(
            "command failed: " + " ".join(cmd) + "\n" + (done.stderr or done.stdout or "").strip()
        )
    return done.stdout


def encode_gif(ffmpeg: str, concat: Path, gif: Path, palette: Path) -> None:
    """palettegen over the frames, then paletteuse with no dither so text stays crisp."""
    _run([
        ffmpeg, "-y", "-f", "concat", "-safe", "0", "-i", str(concat),
        "-vf", "palettegen=max_colors=256:stats_mode=full",
        str(palette),
    ])
    _run([
        ffmpeg, "-y", "-f", "concat", "-safe", "0", "-i", str(concat),
        "-i", str(palette),
        "-filter_complex", "[0:v][1:v]paletteuse=dither=none:diff_mode=rectangle",
        "-loop", "0",
        str(gif),
    ])


def probe(ffprobe: str, gif: Path) -> tuple[float, int, int]:
    """Return duration in seconds, width, and height."""
    text = _run([
        ffprobe, "-v", "error", "-show_entries", "format=duration:stream=width,height",
        "-of", "default=noprint_wrappers=1", str(gif),
    ])
    values = {}
    for line in text.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return float(values["duration"]), int(values["width"]), int(values["height"])