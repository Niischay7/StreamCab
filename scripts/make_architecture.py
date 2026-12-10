"""Draws architecture.png"""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

fig, ax = plt.subplots(figsize=(13, 6.9))
ax.set_xlim(0, 13); ax.set_ylim(0, 6.9); ax.axis("off")
C = {"proc": "#dbe9ff", "topic": "#ffe9b8", "io": "#e3f4e1"}

def box(x, y, w, h, text, kind, fs=9):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.04,rounding_size=0.1", fc=C[kind], ec="#333", lw=1.2))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs)

def arrow(x1, y1, x2, y2, label=None):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="-|>", lw=1.4, color="#333"))
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, label, ha="center", fontsize=7.5, color="#555")

box(0.2, 2.6, 1.7, 1.0, "Taxi parquet\n(Jan 2026,\n200k trips)", "io")
box(2.3, 2.5, 1.8, 1.2, "Producer\nrate · 2% dup\n2% delayed 1-20s\nkey=pickup_zone", "proc", 8.5)
box(4.5, 2.7, 1.2, 0.8, "taxi.raw\n4 partitions", "topic")
box(6.1, 2.4, 1.9, 1.4, "Stage 1 (Spark SS)\nvalidate · enrich\nBloom test (flag,\nnever drop)", "proc", 8.5)
box(8.4, 2.7, 1.2, 0.8, "taxi.clean\n4 partitions", "topic")
box(10.0, 4.1, 1.9, 1.3, "Stage 2 (Spark SS)\nreservoir · event/entity\nsampling · HLL · DGIM\nlatency / lag", "proc", 8.5)
box(10.0, 0.6, 1.9, 1.3, "Stage 3 (Spark SS)\nMinHash-LSH per\n60-min window\nvs exact Jaccard", "proc", 8.5)
box(12.0, 4.4, 0.9, 0.7, "taxi.\nmetrics", "topic", 8)
box(12.0, 0.9, 0.9, 0.7, "taxi.\nlsh", "topic", 8)
box(11.9, 2.6, 1.1, 1.0, "Final\nconsumer", "proc", 8.5)
arrow(1.9, 3.1, 2.3, 3.1); arrow(4.1, 3.1, 4.5, 3.1); arrow(5.7, 3.1, 6.1, 3.1)
arrow(8.0, 3.1, 8.4, 3.1); arrow(9.6, 3.3, 10.0, 4.4); arrow(9.6, 2.9, 10.0, 1.6)
arrow(11.9, 4.75, 12.0, 4.75); arrow(11.9, 1.25, 12.0, 1.25)
arrow(12.45, 4.4, 12.45, 3.6); arrow(12.45, 1.6, 12.45, 2.6)
ax.text(10.95, 2.55, "results.jsonl + console", ha="center", fontsize=8, color="#2a6d2a")
arrow(11.9, 3.1, 10.9, 3.1)
ax.text(6.5, 6.55, "Kafka is the only channel between stages (single local broker, KRaft)", fontsize=11, weight="bold", ha="center")
ax.text(6.5, 6.15, "Spark Structured Streaming micro-batches read a topic, update driver-side state / sketches, and publish back to Kafka", fontsize=8.5, ha="center", color="#444")
ax.text(6.5, 0.15, "blue = processing   ·   yellow = Kafka topic   ·   green = file / output", fontsize=8, ha="center", color="#555")
fig.savefig(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "architecture.png"), dpi=140, bbox_inches="tight")
