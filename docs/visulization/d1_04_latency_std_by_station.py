import matplotlib.pyplot as plt

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["tower_id", "latency"],
)

stats = df.groupby("tower_id")["latency"].std().sort_values().reset_index()
stats.columns = ["tower_id", "std"]

fig, ax = plt.subplots(figsize=(8, 5))
bars = ax.bar(stats["tower_id"].astype(str), stats["std"], color="#2f79b7", alpha=0.7)

for bar, val in zip(bars, stats["std"]):
    ax.text(bar.get_x() + bar.get_width() / 2, val + 0.5, f"{val:.1f}", ha="center", fontsize=9)

ax.set_title("Вариабельность задержки (std) по станциям")
ax.set_xlabel("ID станции (tower_id)")
ax.set_ylabel("Стандартное отклонение latency (ms)")
ax.grid(axis="y", linestyle="--", alpha=0.5)

save_fig(fig, "d1_04_latency_std_by_station")