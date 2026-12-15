import matplotlib.pyplot as plt
import pandas as pd

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["tower_id", "timestamp", "latency", "congestion"],
)
df = df[df["tower_id"] == 2].copy()
df["hour"] = pd.to_datetime(df["timestamp"]).dt.hour

agg = df.groupby("hour").agg(
    avg_latency=("latency", "mean"),
    congestion_rate=("congestion", "mean"),
).reset_index()

fig, ax1 = plt.subplots(figsize=(12, 5))

ax1.bar(agg["hour"], agg["congestion_rate"] * 100, color="#d62728", alpha=0.5, label="Доля перегрузки, %")
ax1.set_xlabel("Час суток")
ax1.set_ylabel("Доля перегрузки, %", color="#d62728")
ax1.tick_params(axis="y", labelcolor="#d62728")
ax1.set_xticks(range(0, 24, 2))

ax2 = ax1.twinx()
ax2.plot(agg["hour"], agg["avg_latency"], color="#2f79b7", marker="o", linewidth=2, label="Средняя задержка, ms")
ax2.set_ylabel("Средняя задержка (ms)", color="#2f79b7")
ax2.tick_params(axis="y", labelcolor="#2f79b7")

ax1.set_title("Станция 2: задержка и перегрузка по часам")

save_fig(fig, "d1_03_station2_latency_congestion_by_hour")