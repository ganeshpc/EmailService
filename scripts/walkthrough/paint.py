"""Draw one walkthrough frame: path, highlighted source, caption."""

from dataclasses import dataclass
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont
from pygments import lex
from pygments.lexers import JavaLexer
from pygments.token import Comment, Keyword, Name, Number, String

WIDTH = 1000
HEADER_H = 50
META_H = 36
CODE_TOP = 12
CODE_BOTTOM = 16
LINE_H = 26
GUTTER = 78
TEXT_X = 92
CODE_RIGHT = 18
CAPTION_X = 28
CAPTION_TOP = 16
CAPTION_BOTTOM = 18
CAPTION_LINE = 28
# Shift, which highlights are on ("none", "first", "all"), seconds.
# The code settles down while the highlight steps in.
SETTLE = ((12, "none", 0.10), (6, "first", 0.16), (0, "all", 0.18))

PAPER = (246, 243, 236)
HEADER = (22, 48, 44)
HEADER_FG = (247, 243, 232)
META_BG = (232, 226, 214)
META_FG = (22, 48, 44)
CODE_BG = (255, 253, 248)
LINE_NO = (136, 128, 116)
HL = (243, 214, 150)
HL_BAR = (176, 78, 36)
TEXT = (32, 36, 34)
KEYWORD = (12, 102, 76)
STRING = (146, 60, 26)
COMMENT = (110, 106, 96)
NUMBER = (146, 60, 26)
FUNC = (22, 74, 122)
ANNOT = (122, 56, 46)
CAPTION_BG = (255, 252, 246)


@dataclass
class Fonts:
    code: ImageFont.FreeTypeFont
    bold: ImageFont.FreeTypeFont
    caption: ImageFont.FreeTypeFont
    header: ImageFont.FreeTypeFont
    meta: ImageFont.FreeTypeFont


@dataclass
class VRow:
    src: int
    lineno: int | None
    pieces: list


@dataclass
class Layout:
    rows: list
    caption: list


def load_fonts(path: str) -> Fonts:
    """Menlo is a .ttc: index 0 is regular, index 1 is bold. Both are monospace."""
    code = ImageFont.truetype(path, 17, index=0)
    return Fonts(
        code=code,
        bold=ImageFont.truetype(path, 17, index=1),
        caption=ImageFont.truetype(path, 20, index=0),
        header=ImageFont.truetype(path, 22, index=1),
        meta=ImageFont.truetype(path, 15, index=0),
    )


def font_candidates(explicit: str | None) -> list[str]:
    found = []
    if explicit:
        found.append(explicit)
    env = __import__("os").environ.get("WALKTHROUGH_FONT")
    if env:
        found.append(env)
    found.extend([
        "/System/Library/Fonts/Menlo.ttc",
        "/Library/Fonts/Menlo.ttc",
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationMono-Regular.ttf",
    ])
    return [item for item in found if item and Path(item).is_file()]


def _color(ttype) -> tuple:
    if ttype in Comment:
        return COMMENT
    if ttype in String:
        return STRING
    if ttype in Number:
        return NUMBER
    if ttype in Name.Decorator:
        return ANNOT
    if ttype in Name.Function:
        return FUNC
    if ttype in Name.Class:
        return FUNC
    if ttype in Keyword:
        return KEYWORD
    return TEXT


def _lex(lines: list[str]) -> list[list]:
    rows = [[] for _ in lines]
    if not lines:
        return rows
    row = 0
    for ttype, value in lex("\n".join(lines), JavaLexer()):
        parts = value.split("\n")
        for index, part in enumerate(parts):
            if part and row < len(rows):
                rows[row].append((part, _color(ttype)))
            if index < len(parts) - 1:
                row += 1
    return rows


def _chars(pieces: list) -> list:
    out = []
    for text, color in pieces:
        out.extend((ch, color) for ch in text)
    return out


def _runs(chars: list) -> list:
    runs = []
    for ch, color in chars:
        if runs and runs[-1][1] == color:
            runs[-1] = (runs[-1][0] + ch, color)
        else:
            runs.append([ch, color])
    return [(text, color) for text, color in runs]


def _width(chars: list, font) -> float:
    return font.getlength("".join(ch for ch, _color in chars))


def _wrap(pieces: list, font, max_w: float) -> list:
    """Wrap one source line. A continuation keeps the line's indent so it does not jump left."""
    chars = _chars(pieces)
    if not chars:
        return [[]]
    indent = 0
    while indent < len(chars) and chars[indent][0] == " ":
        indent += 1
    space_w = font.getlength(" ") or 1.0
    hang = indent
    while hang > 2 and space_w * (hang + 16) > max_w * 0.72:
        hang -= 2
    prefix = [(" ", TEXT)] * hang
    rows = []
    start = 0
    first = True
    while start < len(chars):
        lead = [] if first else prefix
        end = start
        last_space = None
        while end < len(chars):
            if _width(lead + chars[start : end + 1], font) > max_w and end > start:
                break
            if chars[end][0] == " " and (first or end > start):
                last_space = end
            end += 1
        else:
            rows.append(lead + chars[start:])
            break
        if last_space is not None and last_space > start:
            rows.append(lead + chars[start:last_space])
            start = last_space + 1
        else:
            rows.append(lead + chars[start:end])
            start = max(end, start + 1)
        first = False
    return rows


def _wrap_caption(text: str, font, max_w: float) -> list[str]:
    words = text.split()
    lines: list[str] = []
    current = ""
    for word in words:
        trial = word if not current else current + " " + word
        if font.getlength(trial) <= max_w:
            current = trial
        else:
            if current:
                lines.append(current)
            current = word
    if current:
        lines.append(current)
    return lines


def layout_window(window, caption: str, fonts: Fonts) -> Layout:
    max_w = WIDTH - TEXT_X - CODE_RIGHT
    rows = []
    for src, (line, pieces) in enumerate(zip(window.lines, _lex(window.lines))):
        wrapped = _wrap(pieces, fonts.code, max_w)
        for index, chars in enumerate(wrapped):
            rows.append(VRow(src, window.start_lineno + src if index == 0 else None, _runs(chars)))
    caption_lines = _wrap_caption(caption, fonts.caption, WIDTH - CAPTION_X - 22)
    return Layout(rows, caption_lines)


def canvas_size(layouts: list) -> tuple[int, int, int]:
    """Return code-panel height, caption-panel height, and full image height."""
    rows = max(len(item.rows) for item in layouts)
    caption = max(len(item.caption) for item in layouts)
    code_h = CODE_TOP + rows * LINE_H + CODE_BOTTOM
    caption_h = CAPTION_TOP + caption * CAPTION_LINE + CAPTION_BOTTOM
    return code_h, caption_h, HEADER_H + META_H + code_h + caption_h


def frame_plan(highlight: list[int], hold: float) -> list[tuple[int, list[int], float]]:
    """(vertical shift, source indexes to paint, seconds), ending on the hold frame."""
    first = highlight[:1]
    plan = []
    for shift, which, seconds in SETTLE:
        shown = [] if which == "none" else first if which == "first" else highlight
        plan.append((shift, shown, seconds))
    plan.append((0, list(highlight), hold))
    return plan


def panel_height(row_count: int) -> int:
    return CODE_TOP + row_count * LINE_H + CODE_BOTTOM


def caption_height(line_count: int) -> int:
    return CAPTION_TOP + line_count * CAPTION_LINE + CAPTION_BOTTOM


def draw_frame(topic_title: str, index: int, count: int, source: str, window, layout: Layout,
               image_h: int, shift: int, active: list[int], fonts: Fonts) -> Image.Image:
    """Draw one frame. The caption sits under this scene's code; shorter scenes leave paper below."""
    code_h = panel_height(len(layout.rows))
    caption_h = caption_height(len(layout.caption))
    image = Image.new("RGB", (WIDTH, image_h), PAPER)
    draw = ImageDraw.Draw(image)
    draw.rectangle((0, 0, WIDTH, HEADER_H), fill=HEADER)
    draw.text((20, 13), topic_title, font=fonts.header, fill=HEADER_FG)
    counter = f"{index} / {count}"
    draw.text((WIDTH - 20 - fonts.header.getlength(counter), 13), counter, font=fonts.header, fill=HEADER_FG)
    draw.rectangle((0, HEADER_H, WIDTH, HEADER_H + META_H), fill=META_BG)
    end_line = window.start_lineno + len(window.lines) - 1
    meta = f"{source}    lines {window.start_lineno}-{end_line}"
    draw.text((20, HEADER_H + 9), meta, font=fonts.meta, fill=META_FG)

    panel = Image.new("RGB", (WIDTH, code_h), CODE_BG)
    pen = ImageDraw.Draw(panel)
    pen.rectangle((0, 0, GUTTER - 8, code_h), fill=(247, 244, 237))
    lit = set(active)
    for row_index, row in enumerate(layout.rows):
        y = CODE_TOP + row_index * LINE_H + shift
        if row.src in lit:
            pen.rectangle((0, y - 2, WIDTH, y + LINE_H - 4), fill=HL)
            pen.rectangle((0, y - 2, 6, y + LINE_H - 4), fill=HL_BAR)
        if row.lineno is not None:
            label = str(row.lineno)
            pen.text((GUTTER - 16 - fonts.code.getlength(label), y), label, font=fonts.code, fill=LINE_NO)
        x = TEXT_X
        for text, color in row.pieces:
            face = fonts.bold if color == KEYWORD else fonts.code
            pen.text((x, y), text, font=face, fill=color)
            x += fonts.code.getlength(text)
    image.paste(panel, (0, HEADER_H + META_H))

    top = HEADER_H + META_H + code_h
    draw.rectangle((0, top, WIDTH, top + caption_h), fill=CAPTION_BG)
    draw.rectangle((0, top, WIDTH, top + 3), fill=HL_BAR)
    y = top + CAPTION_TOP
    for line in layout.caption:
        draw.text((CAPTION_X, y), line, font=fonts.caption, fill=TEXT)
        y += CAPTION_LINE
    return image