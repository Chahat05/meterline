"""Render docs/demo.gif from REAL output: runs each command in docs/demo.sh in a temp folder, captures
what it prints, and draws terminal frames with Pillow. Nothing in the GIF is typed by hand.

    python docs/make_gif.py            # needs: pip install pillow, and meterline installed
"""
from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

HERE = Path(__file__).parent
COLS, ROWS = 116, 46
FONT_PATH = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"
SIZE, LH, PAD = 13, 17, 14
BG, FG, DIM = (13, 17, 23), (201, 209, 217), (139, 148, 158)
GREEN, BLUE, RED, YELLOW, WHITE = (63, 185, 80), (121, 192, 255), (255, 123, 114), (210, 168, 92), (240, 246, 252)

font = ImageFont.truetype(FONT_PATH, SIZE)
bold = ImageFont.truetype(FONT_PATH.replace("SansMono.ttf", "SansMono-Bold.ttf"), SIZE)
CW = font.getbbox("M")[2]
W, H = PAD * 2 + CW * COLS, PAD * 2 + LH * ROWS + 22

TOKEN = re.compile(r"(MISSING|counter restarts|replayed \d[\d,]* from the broker|restates the closed day by \$[\d.,]+|"
                   r"kept once|later count wins|mapped|Billable revenue \$[\d.,]+|not billable until fixed|"
                   r"replay can't fix them|handled as resets)")


def colorize(line: str):
    if line.startswith("$ "):
        return [("$ ", GREEN, bold), (line[2:], WHITE, bold)]
    base = WHITE if line and not line.startswith(" ") and not line.startswith("--") else FG
    out, pos = [], 0
    for m in TOKEN.finditer(line):
        if m.start() > pos:
            out.append((line[pos:m.start()], base, font))
        t = m.group(0)
        color = (RED if t in ("MISSING", "replay can't fix them") else
                 GREEN if (t.startswith("replayed") or t in ("kept once", "later count wins", "mapped", "handled as resets")
                           or t.startswith("Billable")) else YELLOW)
        out.append((t, color, bold))
        pos = m.end()
    out.append((line[pos:], base, font))
    return out


def frame(lines: list[str], cursor: bool = False) -> Image.Image:
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img)
    d.rectangle([0, 0, W, 22], fill=(22, 27, 34))
    for i, c in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
        d.ellipse([10 + i * 18, 6, 20 + i * 18, 16], fill=c)
    d.text((W // 2 - 60, 4), "meterline demo", fill=DIM, font=font)
    view = lines[-ROWS:]
    for r, line in enumerate(view):
        x, y = PAD, 22 + PAD + r * LH
        for text, color, f in colorize(line[:COLS]):
            d.text((x, y), text, fill=color, font=f)
            x += round(f.getlength(text))
        if cursor and r == len(view) - 1:
            d.rectangle([x, y + 1, x + CW - 1, y + LH - 2], fill=FG)
    return img


def run(cmd: str, cwd: str) -> list[str]:
    env = {**os.environ, "COLUMNS": str(COLS), "PATH": str(Path(sys.executable).parent) + os.pathsep + os.environ.get("PATH", "")}
    p = subprocess.run(shlex.split(cmd), cwd=cwd, capture_output=True, text=True, env=env)
    return (p.stdout + p.stderr).rstrip("\n").splitlines()


def main(out: Path = HERE / "demo.gif") -> None:
    cmds = [l.strip() for l in (HERE / "demo.sh").read_text().splitlines() if l.strip() and not l.startswith("#")]
    frames, durations, screen = [], [], []
    hold = {"meterline run world": 12000}
    with tempfile.TemporaryDirectory() as tmp:
        for cmd in cmds:
            screen.append("$ ")
            for i in range(0, len(cmd) + 1, 3):
                screen[-1] = "$ " + cmd[:i]
                frames.append(frame(screen, cursor=True))
                durations.append(45)
            screen[-1] = "$ " + cmd
            frames.append(frame(screen, cursor=True))
            durations.append(350)
            output = run(cmd, tmp)
            screen += output + [""]
            frames.append(frame(screen))
            durations.append(hold.get(cmd, 1900))
            if cmd == "meterline run world":
                frames[-1].save(out.with_name("demo-run.png"))
    frames.append(frame(screen + ["$ "], cursor=True))
    durations.append(2500)
    pal = [f.convert("P", palette=Image.ADAPTIVE, colors=32) for f in frames]
    pal[0].save(out, save_all=True, append_images=pal[1:], duration=durations, loop=0, optimize=True, disposal=1)
    print(f"wrote {out} ({out.stat().st_size // 1024} KB, {len(frames)} frames)")


if __name__ == "__main__":
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "demo.gif")
