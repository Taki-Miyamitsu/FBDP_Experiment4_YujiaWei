"""把 README.md 渲染成 PDF 实验报告（支持标题、段落、列表、表格、代码块、图片）。
用法：python3 scripts/make_report_pdf.py [输出路径]
"""
import re
import sys
from pathlib import Path

from PIL import Image as PILImage
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (Image, KeepTogether, PageBreak, Paragraph, XPreformatted,
                                SimpleDocTemplate, Spacer, Table, TableStyle)

LAB = Path(__file__).resolve().parent.parent
OUT_PDF = Path(sys.argv[1]) if len(sys.argv) > 1 else LAB / "实验4_实验报告.pdf"

# 封面信息（按需修改）
COURSE = "金融大数据处理技术"
AUTHOR = "韦煜嘉"
STUDENT_ID = "241275037"
DATE = "2026 年 11 月 29 日"

pdfmetrics.registerFont(TTFont("CN", "/Library/Fonts/Arial Unicode.ttf"))
pdfmetrics.registerFont(TTFont("CNB", "/System/Library/Fonts/STHeiti Medium.ttc", subfontIndex=0))
pdfmetrics.registerFont(TTFont("Mono", "/System/Library/Fonts/Menlo.ttc", subfontIndex=0))

ACCENT = colors.HexColor("#1f4e8c")
S = {
    "title": ParagraphStyle("title", fontName="CNB", fontSize=26, leading=34, alignment=TA_CENTER, textColor=ACCENT),
    "sub": ParagraphStyle("sub", fontName="CN", fontSize=13, leading=22, alignment=TA_CENTER),
    "h1": ParagraphStyle("h1", fontName="CNB", fontSize=16, leading=22, spaceBefore=14, spaceAfter=8, textColor=ACCENT),
    "h2": ParagraphStyle("h2", fontName="CNB", fontSize=12.5, leading=18, spaceBefore=10, spaceAfter=5),
    "body": ParagraphStyle("body", fontName="CN", fontSize=10, leading=16, spaceAfter=5),
    "li": ParagraphStyle("li", fontName="CN", fontSize=10, leading=15.5, leftIndent=14, bulletIndent=4, spaceAfter=2),
    "cell": ParagraphStyle("cell", fontName="CN", fontSize=8.8, leading=12),
    "cellh": ParagraphStyle("cellh", fontName="CNB", fontSize=8.8, leading=12, textColor=colors.white),
    "code": ParagraphStyle("code", fontName="Mono", fontSize=7.2, leading=9.6, backColor=colors.HexColor("#f3f5f8"),
                           borderPadding=6, borderColor=colors.HexColor("#d9dee6"), borderWidth=0.5,
                           spaceBefore=4, spaceAfter=10),
    "caption": ParagraphStyle("caption", fontName="CN", fontSize=8.5, leading=12, alignment=TA_CENTER,
                              textColor=colors.HexColor("#555555"), spaceAfter=10),
}
for _st in S.values():
    _st.wordWrap = "CJK"
CONTENT_W = A4[0] - 4 * cm


def is_cjk(ch):
    return ord(ch) >= 0x2E80 and not (0x2500 <= ord(ch) <= 0x257F)


def mixed_runs(text, size=None):
    """按字符把文本切成 ASCII/制表符（Menlo）与中文（Arial Unicode）两种字体的片段"""
    out, buf, cur = [], "", None
    for ch in text.replace("\ufeff", ""):
        f = "CN" if is_cjk(ch) else "Mono"
        if f != cur and buf:
            out.append((cur, buf)); buf = ""
        cur = f; buf += ch
    if buf:
        out.append((cur, buf))
    esc = lambda t: t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    sz = f' size="{size}"' if size else ""
    return "".join(f'<font name="{f}"{sz}>{esc(t)}</font>' for f, t in out)


def inline(text):
    parts = re.split(r"(`[^`]+`)", text)
    out = []
    for part in parts:
        if part.startswith("`") and part.endswith("`") and len(part) > 1:
            out.append(f'<font color="#a3292f">{mixed_runs(part[1:-1], 8.5)}</font>')
        else:
            part = part.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            out.append(re.sub(r"\*\*(.+?)\*\*", r'<font name="CNB">\1</font>', part))
    return "".join(out)


def code_block(lines):
    # Menlo 不含中文：逐字符切换字体（等宽部分保持对齐）
    return XPreformatted("\n".join(mixed_runs(l) for l in lines), S["code"])


def table(rows):
    data = [[Paragraph(inline(c), S["cellh"]) for c in rows[0]]]
    data += [[Paragraph(inline(c), S["cell"]) for c in r] for r in rows[1:]]
    ncol = len(rows[0])
    lens = [max(len(r[i]) if i < len(r) else 0 for r in rows) + 2 for i in range(ncol)]
    widths = [CONTENT_W * l / sum(lens) for l in lens]
    widths = [max(w, 1.6 * cm) for w in widths]
    k = CONTENT_W / sum(widths)
    t = Table(data, colWidths=[w * k for w in widths], repeatRows=1)
    t.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), ACCENT),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f2f5fa")]),
        ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#c5ccd6")),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]))
    return [t, Spacer(1, 8)]


def image(path, alt):
    p = LAB / path
    w, h = PILImage.open(p).size
    width = CONTENT_W
    height = width * h / w
    max_h = 21 * cm
    if height > max_h:
        width, height = width * max_h / height, max_h
    return [KeepTogether([Image(str(p), width=width, height=height), Paragraph(alt, S["caption"])])]


def parse(md):
    story = []
    lines = md.splitlines()
    i = 0
    para = []

    def flush():
        if para:
            story.append(Paragraph(inline(" ".join(para)), S["body"]))
            para.clear()

    while i < len(lines):
        line = lines[i]
        s = line.strip()
        if s.startswith("```"):
            flush()
            j = i + 1
            block = []
            while not lines[j].strip().startswith("```"):
                block.append(lines[j])
                j += 1
            story.append(code_block(block))
            i = j + 1
            continue
        if s.startswith("# "):
            flush(); i += 1; continue  # 一级标题用封面代替
        if s.startswith("## "):
            flush()
            if s.startswith("## 六"):
                story.append(PageBreak())
            story.append(Paragraph(inline(s[3:]), S["h1"]))
        elif s.startswith("### "):
            flush(); story.append(Paragraph(inline(s[4:]), S["h2"]))
        elif s.startswith("|"):
            flush()
            rows = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                cells = [c.strip() for c in lines[i].strip().strip("|").split("|")]
                if not all(re.fullmatch(r":?-+:?", c) for c in cells):
                    rows.append(cells)
                i += 1
            story += table(rows)
            continue
        elif m := re.match(r"!\[(.*?)\]\((.*?)\)", s):
            flush(); story += image(m.group(2), m.group(1))
        elif m := re.match(r"^(\s*)([*-]|\d+\.)\s+(.*)", line):
            flush()
            indent = len(m.group(1)) // 2
            bullet = "•" if m.group(2) in "*-" else m.group(2)
            st = ParagraphStyle("lix", parent=S["li"], leftIndent=14 + indent * 14, bulletIndent=4 + indent * 14)
            story.append(Paragraph(inline(m.group(3)), st, bulletText=bullet))
        elif not s:
            flush()
        else:
            para.append(s)
        i += 1
    flush()
    return story


def cover():
    return [Spacer(1, 6 * cm), Paragraph("实验4：Spark 编程", S["title"]), Spacer(1, 0.6 * cm),
            Paragraph("RDD / Spark SQL / Spark MLlib 实验报告", S["sub"]), Spacer(1, 3 * cm),
            Paragraph(f"课程：{COURSE}", S["sub"]), Paragraph(f"姓名：{AUTHOR}　　学号：{STUDENT_ID}", S["sub"]),
            Paragraph(f"日期：{DATE}", S["sub"]), PageBreak()]


def on_page(canvas, doc):
    canvas.saveState()
    canvas.setFont("CN", 8)
    canvas.setFillColor(colors.HexColor("#888888"))
    if doc.page > 1:
        canvas.drawString(2 * cm, 1.2 * cm, "实验4：Spark 编程")
        canvas.drawRightString(A4[0] - 2 * cm, 1.2 * cm, f"第 {doc.page - 1} 页")
    canvas.restoreState()


doc = SimpleDocTemplate(str(OUT_PDF), pagesize=A4, leftMargin=2 * cm, rightMargin=2 * cm,
                        topMargin=1.8 * cm, bottomMargin=1.8 * cm, title="实验4：Spark 编程", author=AUTHOR)
doc.build(cover() + parse((LAB / "README.md").read_text(encoding="utf-8")), onFirstPage=on_page, onLaterPages=on_page)
print("saved", OUT_PDF)
