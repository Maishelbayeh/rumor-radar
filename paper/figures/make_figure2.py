"""Figure 2 of the paper: the Live page during a rumor wave, with callouts (1)-(5).

Takes a full-page screenshot of the dashboard (headless Chrome), crops it to the band that holds the
controls, the radar and the ranking, and draws the numbered callouts the caption refers to.

  .venv/Scripts/python paper/figures/make_figure2.py                 # capture a new screenshot
  .venv/Scripts/python paper/figures/make_figure2.py SHOT.png        # annotate an existing one

Capture it with the laptop ON MAINS POWER and the stream keeping up, otherwise the "Post to decision"
metric shows the battery penalty (see README section 7). Before capturing: start the system
(`bash start.sh`), press Start the stream, press Launch a rumor wave, wait for the alert.
"""
import os
import subprocess
import sys

from PIL import Image, ImageDraw, ImageFont

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "dashboard-live.png")
CHROME = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
URL = "http://localhost:8501"

# Crop of the 3000 x 3000 capture: below the metric row, down to the end of the lower panels.
CROP = (0, 470, 3000, 2860)
# Callout -> (x, y) in the cropped image. 1,4,5 sit in the sidebar, 2 on the radar, 3 on the ranking.
CALLOUTS = {1: (566, 1096), 2: (868, 181), 3: (1899, 76), 4: (566, 821), 5: (566, 1537)}
# near-black, so the callouts cannot be mistaken for the dashboard's own red rank badges
RADIUS, MARK = 36, (17, 17, 17)


def capture(path):
    subprocess.run([CHROME, "--headless=new", "--disable-gpu", "--hide-scrollbars",
                    "--force-device-scale-factor=2", "--window-size=1500,1500",
                    "--virtual-time-budget=40000", f"--screenshot={path}", URL], timeout=180)


def annotate(shot):
    img = Image.open(shot).convert("RGB").crop(CROP)
    draw = ImageDraw.Draw(img)
    try:
        font = ImageFont.truetype("seguisb.ttf", 42)
    except OSError:
        font = ImageFont.load_default(42)
    for n, (x, y) in CALLOUTS.items():
        draw.ellipse([x - RADIUS - 6, y - RADIUS - 6, x + RADIUS + 6, y + RADIUS + 6], fill=(255, 255, 255))
        draw.ellipse([x - RADIUS, y - RADIUS, x + RADIUS, y + RADIUS], fill=MARK)
        draw.text((x, y + 1), str(n), fill=(255, 255, 255), font=font, anchor="mm")
    img.save(OUT, optimize=True)
    print(f"wrote {OUT}  {img.size[0]}x{img.size[1]}")


if __name__ == "__main__":
    shot = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "_shot.png")
    if len(sys.argv) == 1:
        capture(shot)
    annotate(shot)
