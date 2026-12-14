import matplotlib.pyplot as plt

from common import read_view, save_fig

df = read_view(
    "gold.d3_network_traffic_distribution",
    ["tower_id", "total_uploaded_mb", "total_downloaded_mb"],
)

agg = df.groupby("tower_id")[["total_uploaded_mb", "total_downloaded_mb"]].sum()
agg["total"] = agg.sum(axis=1)
top = agg.sort_values("total", ascending=False).drop(columns="total")
top = top.sort_values(by="total_uploaded_mb", ascending=True)

fig, ax = plt.subplots(figsize=(10, 6))
top.plot(kind="bar", stacked=True, color=["#1f77b4", "#aec7e8"], ax=ax)
ax.set_title("Распределение станций по объёму трафика (Upload vs Download)")
ax.set_xlabel("ID станции (tower_id)")
ax.set_ylabel("Объём трафика (МБ)")
ax.legend(["Uploaded (МБ)", "Downloaded (МБ)"], loc="upper right")
plt.xticks(rotation=45, ha="right")

save_fig(fig, "d3_01_traffic_by_station")