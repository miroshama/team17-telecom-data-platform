import matplotlib.pyplot as plt
import seaborn as sns

from common import read_view, save_fig

df = read_view(
    "gold.d2_subscriber_activity_billing",
    ["total_traffic_mb", "invoice_amount", "payment_status"],
)
df = df[df["total_traffic_mb"] > 0]

fig, ax = plt.subplots(figsize=(10, 6))
sns.scatterplot(
    data=df,
    x="total_traffic_mb",
    y="invoice_amount",
    hue="payment_status",
    alpha=0.6,
    palette={"paid": "green", "partially_paid": "orange", "unpaid": "red"},
    ax=ax,
)
ax.set_xscale("log")
ax.set_yscale("log")
ax.set_title("Потребление трафика vs Сумма счета")
ax.set_xlabel("Трафик (МБ) [лог-шкала]")
ax.set_ylabel("Сумма счета (руб.) [лог-шкала]")
ax.grid(True, which="both", linestyle="--", alpha=0.5)

save_fig(fig, "d2_01_traffic_vs_invoice")