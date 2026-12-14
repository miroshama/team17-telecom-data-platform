import matplotlib.pyplot as plt
import pandas as pd

from common import read_view, save_fig

df = read_view(
    "gold.d1_network_quality_weather",
    ["timestamp", "congestion", "users_connected"],
)
df["timestamp"] = pd.to_datetime(df["timestamp"])
df["hour"] = df["timestamp"].dt.hour
df["is_weekend"] = df["timestamp"].dt.dayofweek >= 5


def aggregate(sub):
    g = sub.groupby("hour")
    return pd.DataFrame({
        "avg_users": g["users_connected"].mean(),
        "weighted_congestion_pct": g.apply(
            lambda x: (x["users_connected"] * x["congestion"]).sum()
            / x["users_connected"].sum() * 100
        ),
    })


def draw(ax1, agg, title):
    ax2 = ax1.twinx()
    ax1.bar(agg.index, agg["avg_users"], color="#2f79b7", alpha=0.7)
    ax1.set_ylabel("Среднее подключённых абонентов", color="#2f79b7")
    ax1.tick_params(axis="y", labelcolor="#2f79b7")
    ax1.set_xticks(range(0, 24, 2))


    ax2.plot(agg.index, agg["weighted_congestion_pct"], color="#d62728", marker="o", linewidth=2)
    ax2.set_ylabel("Доля абоненто-часов в перегрузке, %", color="#d62728")
    ax2.tick_params(axis="y", labelcolor="#d62728")

    ymax = agg["weighted_congestion_pct"].max()
    ax2.set_ylim(top=ymax * 1.2)

    ax2.axhline(10, color="gray", linestyle="--", linewidth=1, alpha=0.7)
    ax2.text(23.5, 10.2, "SLA 10%", color="gray", fontsize=8, ha="right")

    peak_hour = agg["weighted_congestion_pct"].idxmax()
    peak_val = agg["weighted_congestion_pct"].max()
    offset_x = 0
    if peak_hour >= 22:
        offset_x = -3
    elif peak_hour <= 1:
        offset_x = 3

    ax2.annotate(
        f"Пик: {peak_hour}:00 ({peak_val:.1f}%)",
        xy=(peak_hour, peak_val),
        xytext=(peak_hour + offset_x, min(peak_val * 1.15, ymax * 1.18)),
        ha="center",
        va="bottom",
        color="#d62728",
        fontweight="bold",
        fontsize=9,
        arrowprops=dict(arrowstyle="-", color="#d62728", lw=0.8),
    )
    ax1.set_title(title, fontsize=13, pad=14)


weekday = df[~df["is_weekend"]]
weekend = df[df["is_weekend"]]

fig, axes = plt.subplots(3, 1, figsize=(12, 12))
draw(axes[0], aggregate(df), "Все дни: нагрузка сети и перегрузка по часам")
draw(axes[1], aggregate(weekday), "Будни: нагрузка сети и перегрузка по часам")
draw(axes[2], aggregate(weekend), "Выходные: нагрузка сети и перегрузка по часам")

save_fig(fig, "d1_06_load_and_congestion_by_hour")