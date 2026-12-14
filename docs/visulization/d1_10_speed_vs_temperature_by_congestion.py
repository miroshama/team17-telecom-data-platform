import matplotlib.pyplot as plt
import seaborn as sns

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["temperature", "download_speed", "congestion", "users_connected"],
)

fig, ax = plt.subplots(figsize=(10, 6))
sns.scatterplot(
    data=df,
    x="temperature",
    y="download_speed",
    hue="congestion",
    size="users_connected",
    sizes=(5, 50),
    alpha=0.3,
    palette={0: "green", 1: "red"},
    legend=False,
    ax=ax,
)

sns.regplot(
    data=df[df["congestion"] == 0], x="temperature", y="download_speed",
    scatter=False, color="green", label="Без перегрузки", ax=ax,
    line_kws={"linewidth": 3},
)
sns.regplot(
    data=df[df["congestion"] == 1], x="temperature", y="download_speed",
    scatter=False, color="red", label="Перегрузка", ax=ax,
    line_kws={"linewidth": 3},
)

ax.set_title("Тренд скорости загрузки от температуры (с учётом перегрузки)")
ax.set_xlabel("Температура (°C)")
ax.set_ylabel("Скорость загрузки (Mbps)")
ax.grid(True, linestyle="--", alpha=0.6)
ax.legend(title="Статус сети", loc="lower right")

save_fig(fig, "d1_10_speed_vs_temperature_by_congestion")