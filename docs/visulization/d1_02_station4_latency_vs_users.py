import matplotlib.pyplot as plt
import seaborn as sns

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["tower_id", "latency", "users_connected", "congestion"],
)
df = df[df["tower_id"] == 4]

fig, ax = plt.subplots(figsize=(10, 6))
sns.scatterplot(
    data=df,
    x="users_connected",
    y="latency",
    hue="congestion",
    palette={0: "green", 1: "red"},
    alpha=0.6,
    s=50,
    ax=ax,
)
ax.set_title("Станция 4: задержка vs число подключённых (цвет — перегрузка)")
ax.set_xlabel("Количество подключённых абонентов")
ax.set_ylabel("Задержка (ms)")
ax.grid(True, linestyle="--", alpha=0.5)
ax.legend(title="congestion", loc="upper right")

save_fig(fig, "d1_02_station4_latency_vs_users")