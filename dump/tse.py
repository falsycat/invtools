# Dumps information of all companies listed on TSE
# Usage:
#   dump/tse.py [targets...]
#   targets:
#     list    : a list of companies listed on TSE
#     ohlc    : daily candlestick for all listed companies
#     stat_all: fetch all statements fully for all listed companies

import numpy as np
import os
import pandas as pd
import requests
import sys

from datetime import datetime

DSTDIR   = "./dst/tse"
ENDPOINT = "https://api.jquants.com/v1"
BEGIN    = "2021-01-01"
COLS     = [
    "Date",
    "AdjustmentOpen",
    "AdjustmentHigh",
    "AdjustmentLow",
    "AdjustmentClose",
    "AdjustmentVolume",
    "AdjustmentFactor",
    "TurnoverValue",
    "UpperLimit",
    "LowerLimit",
]

def get_id_token():
  ref_token = os.getenv("INVTOOL_JQUANTS_TOKEN")
  res = requests.post(f"{ENDPOINT}/token/auth_refresh?refreshtoken={ref_token}")
  res = res.json()
  return res["idToken"]

def get_listed_symbols(token):
  res = requests.get(
    f"{ENDPOINT}/listed/info",
    headers={"Authorization": f"Bearer {token}"},
  )
  res = res.json()
  return pd.DataFrame(res["info"])

def emplace_daily_prices(token, sym, df):
  begin = BEGIN if df.empty else df["Date"].max().strftime("%Y-%m-%d")
  next_page = ""
  while True:
    res = requests.get(
      f"{ENDPOINT}/prices/daily_quotes?code={sym}&from={begin}&pagination_key={next_page}",
      headers={"Authorization": f"Bearer {token}"},
    )
    res = res.json()

    part = pd.DataFrame(res["daily_quotes"], columns=COLS)
    if part.empty:
        return df
    part["Date"] = pd.to_datetime(part["Date"]).dt.date

    if df.empty:
      df = part
    else:
      df = pd.concat([df, part])
    df = df[~df["Date"].duplicated(keep="last")]

    next_page = res.get("pagination_key")
    if next_page is None:
      return df

def fetch_stat_details(token, sym):
  next_page=""
  ret = []
  while True:
    res = requests.get(
      f"{ENDPOINT}/fins/statements?code={sym}&pagination_key={next_page}",
      headers={"Authorization": f"Bearer {token}"},
    )
    res = res.json()
    ret.extend(res["statements"])

    next_page = res.get("pagination_key")
    if next_page is None:
      return pd.DataFrame(ret)

def select_latest_stat_detail(df):
  if "TypeOfDocument" not in df.columns:
    return None
  df = df[df["TypeOfDocument"] == "FYFinancialStatements_Consolidated_JP"]
  return df.iloc[0].to_dict() if len(df) > 0 else None

def main(args):
  targets = args[1:]
  os.makedirs(DSTDIR, exist_ok=True)

  token = get_id_token()

  if "list" in targets:
    print("fetching list...")
    syms = get_listed_symbols(token)
    syms.to_csv(f"{DSTDIR}/list.csv", index=False)
  else:
    syms = pd.read_csv(f"{DSTDIR}/list.csv")

  if "ohlc" in targets:
    os.makedirs(f"{DSTDIR}/ohlc", exist_ok=True)
    for idx, sym in enumerate(syms["Code"]):
      print(f"fetching ohlc {idx}/{len(syms)}...")
      path = f"{DSTDIR}/ohlc/{sym}.csv"
      if os.path.isfile(path):
        df = pd.read_csv(path)
        df["Date"] = pd.to_datetime(df["Date"], format="%Y-%m-%d").dt.date
      else:
        df = pd.DataFrame([], columns=COLS)
      df = emplace_daily_prices(token, sym, df)
      df.to_csv(path, index=False)

  if "stat_all" in targets:
    os.makedirs(f"{DSTDIR}/stat", exist_ok=True)
    stats_path = f"{DSTDIR}/stats.csv"
    stats      = {}
    if os.path.exists(stats_path):
      stats = pd.read_csv(stats_path, index_col="code")
      stats = stats.to_dict(orient="index")
    for idx, sym in enumerate(syms["Code"]):
      print(f"fetching stat {idx}/{len(syms)}...")
      path = f"{DSTDIR}/stat/{sym}.csv"
      df   = fetch_stat_details(token, sym)
      df.to_csv(path, index=False)

      latest = select_latest_stat_detail(df)
      if latest is not None:
        stats[sym] = latest
    stats = pd.DataFrame.from_dict(stats, orient="index")
    stats.to_csv(stats_path, index=False)

  if "stat_part" in targets:
    print("NOT IMPLEMENTED")
    pass

if __name__ == "__main__":
  main(sys.argv)
