"""根据 Task3ML 输出的 ROC / PR 曲线点（output/roc3, roc3_lr, pr3）绘制曲线图。
指标本身全部由 Spark MLlib 计算，这里仅做可视化。
用法：python3 scripts/plot_curves.py
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

LAB = Path(__file__).resolve().parent.parent
OUT = LAB / "output"
FIG = LAB / "docs" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams["font.sans-serif"] = ["Songti SC", "STSong"]  # 图中文字与报告一致，用宋体
plt.rcParams["axes.unicode_minus"] = False


def load(name):
    pts = []
    for part in sorted((OUT / name).glob("part-*")):
        for line in part.read_text().splitlines():
            a, b = line.split("\t")
            pts.append((float(a), float(b)))
    return [p[0] for p in pts], [p[1] for p in pts]


def metric(key, model="GBTClassifier"):
    text = next((OUT / "metrics3").glob("part-*")).read_text().splitlines()
    cur = None
    for line in text:
        if line.startswith("model="):
            cur = line.split("=", 1)[1]
        elif cur == model and line.startswith(key + "="):
            return float(line.split("=", 1)[1])
    raise KeyError(f"metrics3 中没有 {model} 的 {key}")


fig, axes = plt.subplots(1, 2, figsize=(11, 4.6))
x, y = load("roc3")
xl, yl = load("roc3_lr")
ax = axes[0]
ax.plot(x, y, color="#2a6fdb", lw=2, label=f"GBT  (AUC = {metric('ROC_AUC'):.4f})")
ax.plot(xl, yl, color="#e07b39", lw=1.6, label=f"LR   (AUC = {metric('ROC_AUC', 'LogisticRegression'):.4f})")
ax.plot([0, 1], [0, 1], color="#999", ls="--", lw=1, label="随机猜测")
ax.set_xlabel("假正例率 FPR")
ax.set_ylabel("真正例率 TPR (Recall)")
ax.set_title("ROC 曲线（测试集）")
ax.legend(loc="lower right")
ax.grid(alpha=0.3)

r, p = load("pr3")
ax = axes[1]
tp, tn, fp, fn = (metric(k) for k in ("TP", "TN", "FP", "FN"))
base = (tp + fn) / (tp + tn + fp + fn)  # 测试集正例占比，即随机猜测的精确率
ax.plot(r[1:], p[1:], color="#2a6fdb", lw=2, label=f"GBT  (PR-AUC = {metric('PR_AUC'):.4f})")
ax.axhline(base, color="#999", ls="--", lw=1, label=f"正例占比基线 ({base:.4f})")
ax.set_xlabel("召回率 Recall")
ax.set_ylabel("精确率 Precision")
ax.set_title("PR 曲线（测试集）")
ax.set_ylim(0, max(p[1:]) * 1.05)
ax.legend(loc="upper right")
ax.grid(alpha=0.3)

fig.tight_layout()
fig.savefig(FIG / "roc_pr.png", dpi=160)
print("saved", FIG / "roc_pr.png")
