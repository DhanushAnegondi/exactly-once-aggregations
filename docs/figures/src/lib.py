import base64
import pathlib

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[2]
SP = HERE
FONTS = ROOT / ".claude/skills/stack-diagram/assets/fonts"
INTER = ROOT / "docs/style/fonts"
OUT = HERE.parent

MINT, LAV, CREAM, MUST, RED, PURPLE, TEAL = "#eff9ef", "#dee1f2", "#f2edde", "#f0ca7d", "#c13e3e", "#aa52cd", "#068e83"
PERI, GREY = "#5b6ac0", "#666666"
SANS = "Inter, Arial, sans-serif"
MONO = "'JetBrains Mono', 'DejaVu Sans Mono', monospace"


def b64(p):
    return base64.b64encode(pathlib.Path(p).read_bytes()).decode()


def logo_uri(name):
    return "data:image/svg+xml;base64," + b64(SP / "icons" / f"{name}.svg")


class Fig:
    def __init__(self, slug, title, desc, w, h):
        self.slug, self.title, self.desc, self.w, self.h = slug, title, desc, w, h
        self.p = []

    def add(self, s):
        self.p.append(s)

    def text(self, x, y, s, size=24, weight=700, fill="#000", anchor="middle", mono=False, italic=False, halo=False):
        fam = MONO if mono else SANS
        assert size >= (18 if mono else 20), f"text too small ({size}px): {s!r}"
        st = ' font-style="italic"' if italic else ""
        st += ' stroke="#fff" stroke-width="8" paint-order="stroke"' if halo else ""
        s = s.replace("&", "&amp;").replace("<", "&lt;")
        self.add(
            f'<text x="{x}" y="{y}" font-family="{fam}" font-size="{size}" font-weight="{weight}" fill="{fill}" text-anchor="{anchor}"{st}>{s}</text>'
        )

    def box(self, x, y, w, h, fill="#fff", sw=3, stroke="#000", dash=None, rx=0):
        d = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}"{d}/>'
        )

    def logo(self, name, x, y, s):
        self.add(
            f'<image href="{logo_uri(name)}" x="{x}" y="{y}" width="{s}" height="{s}" preserveAspectRatio="xMidYMid meet"/>'
        )

    def arrow(self, pts, sw=3, dash=None):
        d = "M" + " L".join(f"{x} {y}" for x, y in pts)
        da = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(
            f'<path d="{d}" fill="none" stroke="#000" stroke-width="{sw}" stroke-linejoin="miter"{da} marker-end="url(#ah)"/>'
        )

    def line(self, pts, sw=3, dash=None):
        d = "M" + " L".join(f"{x} {y}" for x, y in pts)
        da = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<path d="{d}" fill="none" stroke="#000" stroke-width="{sw}"{da}/>')

    def lab(self, x, y, s, anchor="middle", size=20, fill=GREY, mono=False, halo=False):
        self.text(x, y, s, size, 400, fill, anchor, mono, halo=halo)

    def chip(self, x, y, s, w=None, h=36, kind="red", size=18):
        w = w or round(len(s) * size * 0.6 + 24)
        if kind == "red":
            self.box(x, y, w, h, RED, 2, "#7a1d1d", "5,3", 4)
            self.text(x + w / 2, y + h / 2 + size * 0.35, s, size, 700, "#fff", "middle", True)
        else:
            self.box(x, y, w, h, PURPLE, 0, rx=8)
            self.text(x + w / 2, y + h / 2 + size * 0.35, s, size, 700, "#fff", "middle")
        return w

    def tabs(self, x, y, w, labels, h=36, size=20):
        """black tabs attached under a core box (y = bottom edge of the box); one row, equal split."""
        n = len(labels)
        tw = (w - 4 * (n - 1)) / n
        for i, s in enumerate(labels):
            tx = x + i * (tw + 4)
            self.box(round(tx, 1), y, round(tw, 1), h, "#000", 0)
            self.text(round(tx + tw / 2, 1), y + h / 2 + size * 0.35, s, size, 700, "#fff", "middle")

    def core(self, x, y, w, h, title, logo=None, sub=(), size=28):
        """lavender core engine box with logo + periwinkle bold title."""
        self.box(x, y, w, h, LAV, 5)
        tx = x + w / 2
        if logo:
            self.logo(logo, x + 12, y + 12, 34)
            self.text(x + 56, y + 40, title, size, 700, PERI, "start")
        else:
            self.text(tx, y + 40, title, size, 700, PERI)
        for i, s in enumerate(sub):
            self.text(tx, y + 78 + i * 24, s, 18, 700, "#000", "middle", True)

    def actor(self, x, y, w, h, title, sub=(), logo=None):
        self.box(x, y, w, h, CREAM, 2)
        ty = y + 38
        if logo:
            self.logo(logo, x + w / 2 - 20, y + 8, 40)
            ty = y + 74
        self.text(x + w / 2, ty, title, 24, 700)
        for i, s in enumerate(sub):
            self.lab(x + w / 2, ty + 28 + i * 24, s, size=20)

    def card(self, x, y, w, h, name, lines, mono=True):
        self.box(x, y, w, h, MUST, 2)
        self.box(x, y, w, 36, "#000", 0)
        self.text(x + w / 2, y + 25, name, 18, 700, "#fff", "middle", True)
        for i, s in enumerate(lines):
            self.text(x + w / 2, y + 66 + i * 26, s, 18 if mono else 22, 700, "#000", "middle", mono)

    def heading(self, title, sub=None):
        self.text(self.w / 2, 58, title, 36, 700)
        if sub:
            self.text(self.w / 2, 96, sub, 24, 400, GREY, italic=True)

    def caption(self, s, y=None):
        self.text(self.w / 2, y or self.h - 30, s, 22, 400, GREY)

    def save(self):
        OUT.mkdir(parents=True, exist_ok=True)
        css = (
            "@font-face{{font-family:Inter;font-weight:400;font-style:normal;src:url(data:font/woff2;base64,{}) format('woff2')}}"
            "@font-face{{font-family:Inter;font-weight:700;font-style:normal;src:url(data:font/woff2;base64,{}) format('woff2')}}"
            "@font-face{{font-family:Inter;font-weight:400;font-style:italic;src:url(data:font/woff2;base64,{}) format('woff2')}}"
            "@font-face{{font-family:'JetBrains Mono';font-weight:100 800;src:url(data:font/woff2;base64,{}) format('woff2')}}"
            "html,body{{margin:0;background:#fff}}svg{{display:block;max-width:100%;height:auto}}"
        ).format(
            b64(INTER / "Inter-Regular.woff2"),
            b64(INTER / "Inter-Bold.woff2"),
            b64(INTER / "Inter-Italic.woff2"),
            b64(FONTS / "JetBrainsMono.woff2"),
        )
        defs = (
            '<defs><marker id="ah" markerWidth="16" markerHeight="16" refX="15" refY="8" orient="auto" markerUnits="userSpaceOnUse">'
            '<path d="M0,2 L15,8 L0,14 z" fill="#000"/></marker></defs>'
        )
        html = (
            f'<!doctype html><html lang="en"><head><meta charset="utf-8"><title>{self.title}</title><style>{css}</style></head><body>'
            f'<svg id="fig" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {self.w} {self.h}" width="{self.w}" height="{self.h}" '
            f'role="img" aria-labelledby="{self.slug}-title {self.slug}-desc"><title id="{self.slug}-title">{self.title}</title>'
            f'<desc id="{self.slug}-desc">{self.desc}</desc>{defs}<rect width="{self.w}" height="{self.h}" fill="#ffffff"/>'
            + "".join(self.p)
            + "</svg></body></html>"
        )
        (OUT / f"{self.slug}.html").write_text(html)
