"""
Рисует схему архитектуры платформы в docs/architecture.png.
Запуск:  python scripts/make_architecture.py
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).resolve().parent.parent / "docs"
OUT.mkdir(exist_ok=True)

C = {
    "ingest": "#30638e",
    "lake": "#5b8c5a",
    "dwh": "#c84630",
    "bi": "#8e5572",
    "orch": "#e3b23c",
    "mon": "#5c6672",
}
TEXT = "white"

fig, ax = plt.subplots(figsize=(13, 6))
ax.set_xlim(0, 16)
ax.set_ylim(0, 9)
ax.axis("off")


def box(x, y, w, h, label, color, fs=10.5):
    ax.add_patch(FancyBboxPatch(
        (x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
        linewidth=0, facecolor=color))
    ax.text(x + w / 2, y + h / 2, label, ha="center", va="center",
            color=TEXT, fontsize=fs, fontweight="bold", wrap=True)
    return (x, y, w, h)


def arrow(p1, p2, style="-|>", color="#333", dashed=False, rad=0.0):
    ax.add_patch(FancyArrowPatch(
        p1, p2, arrowstyle=style, mutation_scale=16, lw=1.6,
        color=color, linestyle="--" if dashed else "-",
        connectionstyle=f"arc3,rad={rad}"))


# --- основной конвейер (слева направо) ---
y = 4.0
h = 1.4
w = 1.9
gap = 0.33
xs = [0.3 + i * (w + gap) for i in range(7)]
labels = [
    ("Генератор\nсобытий", C["ingest"], 10.5),
    ("Kafka", C["ingest"], 10.5),
    ("Consumer", C["ingest"], 10.5),
    ("MinIO\n(Parquet)", C["lake"], 10.5),
    ("ClickHouse\nraw", C["dwh"], 10.5),
    ("dbt\nstaging →\ncore → marts", C["dwh"], 9.5),
    ("Metabase\n(BI)", C["bi"], 10.5),
]
boxes = [box(x, y, w, h, lab, col, fs) for x, (lab, col, fs) in zip(xs, labels)]
for a, b in zip(boxes, boxes[1:]):
    arrow((a[0] + a[2], y + h / 2), (b[0], y + h / 2))

# --- оркестрация сверху ---
orch = box(xs[2], 7.0, xs[5] + w - xs[2], 1.1,
           "Apache Airflow — оркестрация: расписание · идемпотентность · backfill · retry",
           C["orch"], fs=10)
for bx in (boxes[4], boxes[5]):  # ClickHouse raw, dbt
    arrow((bx[0] + bx[2] / 2, orch[1]), (bx[0] + bx[2] / 2, y + h),
          color=C["orch"], dashed=True)

# --- мониторинг снизу ---
mon = box(xs[2], 1.1, xs[5] + w - xs[2], 1.0,
          "Prometheus + Grafana — freshness, объёмы, длительности",
          C["mon"], fs=10)
for bx in (boxes[4], boxes[5]):
    arrow((bx[0] + bx[2] / 2, y), (bx[0] + bx[2] / 2, mon[1] + mon[3]),
          color=C["mon"], dashed=True)

ax.text(8, 8.6, "Darkstore Delivery Analytics Platform",
        ha="center", fontsize=14, fontweight="bold", color="#222")

fig.tight_layout()
fig.savefig(OUT / "architecture.png", dpi=140, bbox_inches="tight")
print("ok: docs/architecture.png")
