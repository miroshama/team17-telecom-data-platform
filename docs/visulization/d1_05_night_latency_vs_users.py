import matplotlib.pyplot as plt
import pandas as pd

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["timestamp", "latency", "users_connected", "congestion"],
)
df["hour"] = pd.to_datetime(df["timestamp"]).dt.hour
night = df[df["hour"].isin([0, 1, 2, 3, 4])]

fig, ax = plt.subplots(figsize=(10, 6))
scatter = ax.scatter(
    night["users_connected"],
    night["latency"],
    c=night["congestion"],
    cmap="RdYlGn_r",
    alpha=0.6,
    s=50,
)
ax.set_title("Ночные часы (0–4): задержка vs число подключённых (цвет — перегрузка)")
ax.set_xlabel("Количество подключённых абонентов")
ax.set_ylabel("Задержка (ms)")
ax.grid(True, linestyle="--", alpha=0.5)

cbar = plt.colorbar(scatter, ax=ax)
cbar.set_label("congestion")

avg_latency = night["latency"].mean()
ax.axhline(avg_latency, color="gray", linestyle="--", alpha=0.7)
ax.text(
    night["users_connected"].max() * 0.95,
    avg_latency + 2,
    f"Средний latency: {avg_latency:.1f} ms",
    ha="right",
    fontsize=9,
    color="gray",
)

save_fig(fig, "d1_05_night_latency_vs_users")