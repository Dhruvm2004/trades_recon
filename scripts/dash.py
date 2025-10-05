import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import numpy as np
from sqlalchemy import create_engine


engine = create_engine("postgresql+psycopg2://postgres:pass%40123@localhost:5432/tradesdb")


df = pd.read_sql("SELECT * FROM trade_reconciliation", engine)
print("Data loaded successfully!")
print(df.head())


matched = (df['status'] == 'Matched').sum()
mismatched = (df['status'] == 'Mismatched').sum()


fig, axs = plt.subplots(2, 2, figsize=(14, 10))
plt.suptitle("Trade Reconciliation Dashboard", fontsize=18, fontweight='bold')


sns.barplot(ax=axs[0, 0], x=['Matched', 'Mismatched'], y=[matched, mismatched], palette=['#2ecc71', '#e74c3c'])
axs[0, 0].set_title("Matched vs Mismatched")
axs[0, 0].set_ylabel("Count")
axs[0, 0].set_xlabel("Status")


sns.histplot(df['price'], bins=10, kde=True, color='skyblue', ax=axs[0, 1])
axs[0, 1].set_title("Distribution of Booked Prices")
axs[0, 1].set_xlabel("Price")
axs[0, 1].set_ylabel("Frequency")


sns.scatterplot(ax=axs[1, 0], data=df, x='quantity', y='price_executed', hue='status', palette='coolwarm')
axs[1, 0].set_title("Quantity vs Executed Price")
axs[1, 0].set_xlabel("Quantity")
axs[1, 0].set_ylabel("Executed Price")


if 'transaction_id' in df.columns:
    df_sorted = df.sort_values('transaction_id')
    axs[1, 1].plot(df_sorted['transaction_id'], df_sorted['price'], marker='o', label='Booked Price')
    axs[1, 1].plot(df_sorted['transaction_id'], df_sorted['price_executed'], marker='x', label='Executed Price')
    axs[1, 1].set_title("Booked vs Executed Price per Trade")
    axs[1, 1].set_xlabel("Transaction ID")
    axs[1, 1].set_ylabel("Price")
    axs[1, 1].legend()


plt.tight_layout(rect=[0, 0.03, 1, 0.95])
plt.show()