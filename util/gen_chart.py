import sys
import pandas as pd
import mplfinance as mpf

for code in sys.argv[1:]:
  df = pd.read_csv(f"dst/tse/{code}.csv")
  df = df.ffill().dropna()
  df["Date"] = pd.to_datetime(df["Date"])

  df = df.rename(columns={
    "AdjustmentOpen": "Open",
    "AdjustmentHigh": "High",
    "AdjustmentLow": "Low",
    "AdjustmentClose": "Close",
    "AdjustmentVolume": "Volume",
  }).resample("W-FRI", on="Date").agg({
    "Open": "first",
    "High": "max",
    "Low": "min",
    "Close": "last",
    "Volume": "sum",
  })
  mpf.plot(df, type="candle", style="yahoo", volume=True, savefig=f"./dst/chart/{code}.png")
