import matplotlib.pyplot as plt
import pandas as pd

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["timestamp", "download_speed", "temperature"],
)
df["timestamp"] = pd.to_datetime(df["timestamp"])
df["hour_ts"] = df["timestamp"].dt.floor("H")

agg = df.groupby("hour_ts").agg(
    speed=("download_speed", "mean"),
    temperature=("temperature", "mean"),
).reset_index()

agg["speed_smooth"] = agg["speed"].rolling(12, min_periods=1).mean()
agg["temp_smooth"] = agg["temperature"].rolling(12, min_periods=1).mean()

fig, ax1 = plt.subplots(figsize=(12, 5))
ax1.set_xlabel("Время")
ax1.set_ylabel("Средняя скорость (Mbps)", color="tab:blue")
ax1.plot(agg["hour_ts"], agg["speed_smooth"], color="tab:blue", linewidth=2.5)
ax1.tick_params(axis="y", labelcolor="tab:blue")

ax2 = ax1.twinx()
ax2.set_ylabel("Температура (°C)", color="tab:red")
ax2.plot(agg["hour_ts"], agg["temp_smooth"], color="tab:red", linestyle="--", linewidth=2)
ax2.tick_params(axis="y", labelcolor="tab:red")

ax1.set_title("Сглаженный тренд: скорость сети и температура")

save_fig(fig, "d1_07_speed_and_temperature_trend")