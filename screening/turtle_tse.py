# This script screens companies listed on TSE based on Turtle's method
# Usage: Just run after `dump/tse.py ohlc`

import math
import sys
import os
import pandas as pd
from datetime import date

MARKETS = [111, 112, 113]

def has_outer(s):
  Q1, Q3 = s.quantile(0.25), s.quantile(0.75)
  IQR = Q3 - Q1
  lower, upper = Q1 - IQR*1.5, Q3 + IQR*1.5

  outers = s[(s < lower) | (s > upper)]
  return len(outers) > 0

def main():
  syms = pd.read_csv("dst/tse/list.csv")
  syms = syms[syms["MarketCode"].isin(MARKETS)].reset_index(drop=True)

  today = date.today()
  # today = pd.to_datetime("2025-08-22").date()

  ret = []
  for idx, sym in syms.iterrows():
    code = sym["Code"]
    print(f"{idx}/{len(syms)}...", file=sys.stderr)

    path = f"dst/tse/ohlc/{code}.csv"
    if not os.path.exists(path):
      continue
    df = pd.read_csv(path)
    df["Date"] = pd.to_datetime(df["Date"]).dt.date

    df = df[df["Date"] <= today]
    if len(df) == 0:
      continue

    df["PrevAdjustmentClose"] = df["AdjustmentClose"].shift(1)
    df["TR"] = df[["AdjustmentHigh", "PrevAdjustmentClose"]].max(axis=1) - df[["AdjustmentLow", "PrevAdjustmentClose"]].min(axis=1)

    high20     = df["AdjustmentHigh"].tail(21).head(20).max()
    atr20      = df["TR"].tail(20).mean()
    turnover20 = df["TurnoverValue"].tail(20).mean()

    last_close    = df.iloc[-1]["AdjustmentClose"]
    lot = 40000 / (atr20*2)
    lot_volume = lot * last_close

    stable        = not has_outer(df["TR"].tail(20))
    in_range      = high20 > last_close and last_close > high20-atr20*0.8
    is_popular    = turnover20 > 500000000
    small_lot     = lot < 8000
    ordinal_price = lot >= 100 and lot_volume < 1500000
    if stable and in_range and is_popular and small_lot and ordinal_price:
      ret.append({
        "code": code,
        "high20": high20,
        "price": last_close,
        "atr20": int(atr20),
        "lot": int(lot),
        "lot_volume": int(lot_volume),
        "name": sym["CompanyName"],
      })

  if len(ret) == 0:
    print("NOT FOUND")
  else:
    ret = pd.DataFrame(ret).sort_values(by="atr20", ascending=False).reset_index(drop=True)
    print(ret.to_string())

    ret["Code"] = ret["code"].astype(str).map(lambda x: x[:-1])
    ret["Name"] = ret["name"]
    ret["Memo"] = ret[["high20", "atr20", "lot"]].astype(str).agg("/".join, axis=1)
    ret[["Code", "Name", "Memo"]].to_csv("temp.csv", index=False, header=False)
  
main()
