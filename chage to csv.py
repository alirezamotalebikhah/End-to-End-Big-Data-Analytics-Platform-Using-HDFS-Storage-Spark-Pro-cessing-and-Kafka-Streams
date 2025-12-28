import pandas as pd

df = pd.read_parquet("green_tripdata_2025-01.parquet")
df.to_csv("green_tripdata_2025-01.csv", index=False)
