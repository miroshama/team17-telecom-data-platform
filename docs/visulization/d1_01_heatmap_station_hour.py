import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["tower_id", "timestamp", "latency"],
)
df["timestamp"] = pd.to_datetime(df["timestamp"]) if False else df["timestamp"]
df["hour"] = pd.to_datetime(df["timestamp"]).dt.hour

pivot = (
    df.groupby(["tower_id", "hour"])["latency"]
    .mean()
    .unstack()
)

fig, ax = plt.subplots(figsize=(10, 5))
sns.heatmap(pivot, cmap="YlOrRd", ax=ax)
ax.set_title("Средняя задержка (latency) по станциям и часам")
ax.set_xlabel("Час суток")
ax.set_ylabel("ID станции (tower_id)")

save_fig(fig, "d1_01_heatmap_station_hour")