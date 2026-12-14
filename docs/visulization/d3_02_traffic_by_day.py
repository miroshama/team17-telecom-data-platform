import matplotlib.pyplot as plt
import pandas as pd

from common import read_view, save_fig

df = read_view(
    "gold.d3_network_traffic_distribution",
    ["activity_date", "total_traffic_mb"],
)
df["activity_date"] = pd.to_datetime(df["activity_date"])

daily = df.groupby("activity_date")["total_traffic_mb"].sum().reset_index()
daily["total_gb"] = daily["total_traffic_mb"] / 1024

fig, ax = plt.subplots(figsize=(12, 5))
ax.plot(daily["activity_date"], daily["total_gb"], color="#2f79b7", linewidth=2, marker="o", markersize=3)
ax.fill_between(daily["activity_date"], daily["total_gb"], color="#2f79b7", alpha=0.15)
ax.set_title("Динамика суммарного трафика по дням")
ax.set_xlabel("Дата")
ax.set_ylabel("Суммарный трафик (ГБ)")
ax.grid(True, linestyle="--", alpha=0.5)
plt.xticks(rotation=45, ha="right")

save_fig(fig, "d3_02_traffic_by_day")