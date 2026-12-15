import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["timestamp", "download_speed", "temperature", "humidity", "precipitation", "pressure"],
)
df["timestamp"] = pd.to_datetime(df["timestamp"])
df["hour_ts"] = df["timestamp"].dt.floor("H")

agg = df.groupby("hour_ts").agg(
    speed=("download_speed", "mean"),
    temperature=("temperature", "median"),
    humidity=("humidity", "median"),
    precipitation=("precipitation", "median"),
    pressure=("pressure", "median"),
).reset_index()

weather = [
    ("temperature", "Температура (°C)"),
    ("humidity", "Влажность (%)"),
    ("precipitation", "Осадки (мм)"),
    ("pressure", "Давление (гПа)"),
]

fig, axes = plt.subplots(2, 2, figsize=(12, 10))
for ax, (col, label) in zip(axes.flatten(), weather):
    x, y = agg[col], agg["speed"]
    ax.scatter(x, y, alpha=0.6, color="#2f79b7", edgecolors="none", s=40)

    if x.nunique() > 1:
        coef = np.polyfit(x, y, 1)
        xs = np.linspace(x.min(), x.max(), 100)
        ax.plot(xs, np.poly1d(coef)(xs), color="#d62728", linewidth=2)
        ax.text(
            0.02, 0.95, f"r = {x.corr(y):.2f}", transform=ax.transAxes,
            fontsize=10, color="#d62728", fontweight="bold", va="top",
        )

    ax.set_title(f"Средняя скорость загрузки vs {label}", fontsize=12)
    ax.set_xlabel(label)
    ax.set_ylabel("Средняя скорость загрузки (Mbps)")
    ax.grid(True, linestyle="--", alpha=0.5)

fig.suptitle("Зависимость средней скорости загрузки от погодных показателей", fontsize=14)
fig.tight_layout(rect=[0, 0, 1, 0.97])

save_fig(fig, "d1_09_speed_vs_weather")