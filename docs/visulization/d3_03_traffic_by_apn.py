import matplotlib.pyplot as plt

from common import read_view, save_fig

df = read_view(
    "gold.d3_network_traffic_distribution",
    ["apn", "total_uploaded_mb", "total_downloaded_mb"],
)

agg = df.groupby("apn")[["total_uploaded_mb", "total_downloaded_mb"]].sum() / 1024
agg["total"] = agg.sum(axis=1)
agg = agg.sort_values("total", ascending=False).drop(columns="total")

fig, ax = plt.subplots(figsize=(8, 6))
agg.plot(kind="bar", stacked=True, color=["#1f77b4", "#aec7e8"], ax=ax)
ax.set_title("Распределение трафика по точкам доступа (APN)")
ax.set_xlabel("Точка доступа (APN)")
ax.set_ylabel("Объём трафика (ГБ)")
ax.legend(["Uploaded (ГБ)", "Downloaded (ГБ)"], loc="upper right")
plt.xticks(rotation=0)
ax.grid(axis="y", linestyle="--", alpha=0.5)

save_fig(fig, "d3_03_traffic_by_apn")