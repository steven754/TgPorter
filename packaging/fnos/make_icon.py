#!/usr/bin/env python3
"""生成 TG搬运工 图标 A「纸飞机送箱」：蓝渐变底 + 白纸飞机 + 橙箱子 + 下载箭头。

原创绘制（参考 design/icons.png 的 A 候选），不用 Telegram 官方 logo。
输出 ICON.PNG(64) / ICON_256.PNG(256) 与 app/ui/images/icon_64/256.png。
"""
import os

from PIL import Image, ImageDraw

ROOT = os.path.dirname(os.path.abspath(__file__))


def lerp(a, b, t):
    return tuple(int(a[i] + (b[i] - a[i]) * t) for i in range(3)) + (255,)


def draw(size):
    # Render at 4x then downscale for smooth edges at small sizes.
    ss = 4
    S = size * ss
    img = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    s = S / 256.0

    # 蓝渐变圆角底（对角 #37b6f2 -> #1d7fc4）
    top, bottom = (55, 182, 242), (29, 127, 196)
    for y in range(S):
        d.line([(0, y), (S, y)], fill=lerp(top, bottom, y / max(1, S - 1)))
    # 圆角裁切
    mask = Image.new("L", (S, S), 0)
    ImageDraw.Draw(mask).rounded_rectangle([0, 0, S - 1, S - 1], radius=52 * s, fill=255)
    img.putalpha(mask)
    d = ImageDraw.Draw(img)

    def pts(coords):
        return [(x * s, y * s) for x, y in coords]

    # 纸飞机（白 + 浅蓝折面）
    d.polygon(pts([(196, 52), (74, 108), (118, 128), (134, 176), (158, 140)]), fill=(255, 255, 255, 255))
    d.polygon(pts([(118, 128), (196, 52), (134, 176), (128, 138)]), fill=(205, 239, 251, 255))

    # 箱子（橙身 + 黄盖 + 深橙中缝）
    d.polygon(pts([(52, 196), (104, 178), (156, 196), (156, 228), (104, 244), (52, 228)]), fill=(247, 144, 9, 255))
    d.polygon(pts([(52, 196), (104, 212), (156, 196), (104, 178)]), fill=(254, 200, 75, 255))
    d.line(pts([(104, 212), (104, 244)]), fill=(181, 71, 8, 255), width=max(2, int(5 * s)))

    # 下载箭头（白色粗线，圆头）
    w = max(3, int(13 * s))
    d.line(pts([(182, 168), (182, 212)]), fill=(255, 255, 255, 255), width=w)
    d.line(pts([(162, 192), (182, 214), (202, 192)]), fill=(255, 255, 255, 255), width=w, joint="curve")
    for cx, cy in [(182, 168), (162, 192), (202, 192)]:
        r = w / 2
        d.ellipse([cx * s - r, cy * s - r, cx * s + r, cy * s + r], fill=(255, 255, 255, 255))

    return img.resize((size, size), Image.LANCZOS)


for name, size in [("ICON.PNG", 64), ("ICON_256.PNG", 256)]:
    draw(size).save(os.path.join(ROOT, name))
os.makedirs(os.path.join(ROOT, "app/ui/images"), exist_ok=True)
draw(256).save(os.path.join(ROOT, "app/ui/images/icon_256.png"))
draw(64).save(os.path.join(ROOT, "app/ui/images/icon_64.png"))
print("icons done")
