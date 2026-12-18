# Code walkthrough GIFs

The generator reads `walkthrough.yaml`, finds each scene in the current Java source, and writes a GIF per topic under `docs/walkthrough/`. A scene does not paste code. It names a file and a unique anchor, and the frame is rendered from whatever those lines say now.

## Rebuild

From the repository root:

```bash
python3 -m venv .venv
.venv/bin/pip install -r scripts/walkthrough/requirements.txt
.venv/bin/python scripts/walkthrough/generate.py
```

ffmpeg is expected at `/opt/homebrew/bin/ffmpeg`. The script uses `ffmpeg` on `PATH` if that file is missing. Frames are syntax-colored with Pygments and drawn with Pillow. ffmpeg builds the GIF with `palettegen` and `paletteuse` (`dither=none`) so the text stays sharp.

Check anchors without writing GIFs:

```bash
.venv/bin/python scripts/walkthrough/generate.py --check
```

Build one topic:

```bash
.venv/bin/python scripts/walkthrough/generate.py --only one-event
```

The font is Menlo (`/System/Library/Fonts/Menlo.ttc`). Pass `--font /path/to/font.ttc` or set `WALKTHROUGH_FONT` to use another monospace file. Fonts are not stored in the repository.

## Add or edit a scene

Topics are listed in `walkthrough.yaml`. Each file under `topics/` is one GIF:

- `id`, `title`, and `gif` (a file name, written to `docs/walkthrough/`).
- `scenes`: the frames, in order.

A scene needs:

| Field | Meaning |
| --- | --- |
| `id` | Short name, unique in the topic. Used in error messages. |
| `file` | Path from the repository root. |
| `anchor` | A string that occurs exactly once in that file. The window starts on its line. A method signature works. |
| `end` | Optional. A second unique string. The window runs through the line that contains it. |
| `pad_before`, `pad_after` | Extra lines of context around that match. Optional, default 0. |
| `highlight` | One or more strings. Each must occur on exactly one line of the window. Those lines are marked. |
| `caption` | Plain sentences. The generator refuses an empty caption. |
| `hold` | Seconds the finished frame stays up, from 4 to 12. A short highlight step plays before it. |

The whole GIF must land between 10 and 40 seconds. `--check` prints the planned time, the line range, and the word count.

If an anchor, end anchor, or highlight matches nothing, or matches more than once, the generator exits non-zero and names the topic, the scene, the file, and the anchor. Update the string so it is unique again. Do not pin a scene to line numbers. Line numbers in the picture are computed when the GIF is built.

After editing, run the rebuild command and replace the GIF that the README embeds.
