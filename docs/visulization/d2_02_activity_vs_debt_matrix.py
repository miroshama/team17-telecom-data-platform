import matplotlib.pyplot as plt
import seaborn as sns

from common import read_view, save_fig

df = read_view(
    "gold.d2_subscriber_activity_billing",
    ["total_traffic_mb", "outstanding_amount"],
)


def traffic_seg(x):
    if x < 100:
        return "1. Low (<100 MB)"
    if x < 1000:
        return "2. Mid (100-1000 MB)"
    return "3. High (>1000 MB)"


def debt_seg(x):
    return "No Debt" if x == 0 else "Has Debt"


df["traffic_seg"] = df["total_traffic_mb"].apply(traffic_seg)
df["debt_seg"] = df["outstanding_amount"].apply(debt_seg)

matrix = df.groupby(["traffic_seg", "debt_seg"]).size().unstack(fill_value=0)

debt_order = ["No Debt", "Has Debt"]
traffic_order = ["1. Low (<100 MB)", "2. Mid (100-1000 MB)", "3. High (>1000 MB)"]
matrix = matrix.reindex(index=traffic_order, columns=debt_order).fillna(0)

fig, ax = plt.subplots(figsize=(8, 5))
sns.heatmap(matrix, annot=True, fmt=".0f", cmap="Blues", linewidths=1, linecolor="white", ax=ax)
ax.set_title("Матрица: Сегмент активности vs Факт задолженности")
ax.set_xlabel("Задолженность")
ax.set_ylabel("Потребление трафика")

save_fig(fig, "d2_02_activity_vs_debt_matrix")