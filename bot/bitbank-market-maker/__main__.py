import aiohttp
import asyncio
import logging
import numpy as np
import os
import pandas as pd
import signal
import time

from dataclasses import dataclass
from decimal import Decimal
from typing import Dict, List

import bitbank

logging.basicConfig(level=logging.INFO)
L = logging.getLogger(__name__)

MM_CYCLE_INTERVAL = float(os.environ.get("MM_CYCLE_INTERVAL", "3"))
MM_BASE_LOT       = Decimal(os.environ.get("MM_BASE_LOT", "400"))

MM_STAT_PERIOD = int(os.environ.get("MM_STAT_PERIOD", f"300"))
MM_STAT_FRAME  = int(os.environ.get("MM_STAT_FRAME", f"60"))
MM_PAIR        = os.environ.get("MM_PAIR", "doge_jpy")
MM_ORDER_RATIO  = float(os.environ.get("MM_ORDER_RATIO", "0.9"))

async def main():
  MM_API_KEY    = os.environ.get("MM_API_KEY")
  MM_API_SECRET = os.environ.get("MM_API_SECRET")

  # set shutdown event
  canceller = asyncio.Event()
  loop = asyncio.get_event_loop()
  for sig in [signal.SIGTERM, signal.SIGINT]:
    loop.add_signal_handler(sig, lambda x: x.set(), canceller)

  async with (
    aiohttp.ClientSession() as ss,
    (await bitbank.subscribe_pubst()) as pubst,
  ):
    rest = bitbank.RestApi(ss, MM_API_KEY, MM_API_SECRET)
    pair = (await bitbank.fetch_all_pairs(rest))[MM_PAIR]

    async with (
      bitbank.OrderBook(pubst, pair) as ob,
      (await bitbank.subscribe_transactions(rest, pubst, pair)) as tr,
      (await bitbank.subscribe_privst(rest)) as privst
    ):
      await logic(canceller, rest, pair, ob, tr, privst)

async def logic(
  canceller: asyncio.Event,
  rest: bitbank.RestApi,
  pair: bitbank.Pair,
  ob: bitbank.OrderBook,
  tr: bitbank.Transactions,
  privst: bitbank.PrivateStream,
):
  base_lot = pair.to_inner_amount(MM_BASE_LOT)

  ob_ask = None
  ob_bid = None
  range_ask  = None
  range_bid  = None

  taker_buy_power  = None
  taker_sell_power = None

  order_ask = None
  order_bid = None
  pos       = 0

  obs_cond = asyncio.Condition()
  async def taker_observer():
    nonlocal taker_buy_power, taker_sell_power
    trans, _ = await tr.get(wait=False)
    while True:
      async with obs_cond:
        taker_buy_power  = analyze_taker_power( 1, trans[trans["side"] == "buy"])
        taker_sell_power = analyze_taker_power(-1, trans[trans["side"] == "sell"])
        obs_cond.notify_all()
        L.info(f"taker power: buy={taker_buy_power}, sell={taker_sell_power}")
      try:
        trans, _ = await asyncio.wait_for(tr.get(), timeout=MM_CYCLE_INTERVAL)
      except asyncio.TimeoutError as e:
        pass

  async def maker_observer():
    nonlocal ob_ask, ob_bid, range_ask, range_bid
    df, _ = await ob.get(wait=False)
    while True:
      ob_ask = pd.DataFrame({"price": df["price"], "amount": df["ask"]}).dropna()
      ob_bid = pd.DataFrame({"price": df["price"], "amount": df["bid"]}).dropna()
      async with obs_cond:
        range_ask = analyze_maker_range( 1, ob_ask, ob_bid["price"].max()+1)
        range_bid = analyze_maker_range(-1, ob_bid, ob_ask["price"].min()-1)
        obs_cond.notify_all()
      df, _  = await ob.get()

  async def order_observer():
    nonlocal pos, order_ask, order_bid
    while True:
      msgs = await privst.get()
      async with obs_cond:
        for msg in msgs:
          pos += update_order(pair, order_ask, msg)
          pos += update_order(pair, order_bid, msg)
        obs_cond.notify_all()

  async def cycle_driver():
    nonlocal order_ask, order_bid

    async with obs_cond:
      while [x for x in [taker_buy_power, taker_sell_power, range_ask, range_bid] if x is None]:
        await obs_cond.wait()

    while True:
      L.debug(f"C1: make new order (pos={pos})")
      async with obs_cond:
        amount_ask, amount_bid = get_ideal_order_amount(pos, base_lot)
        order_ask = await make_order(rest, pair, "sell", range_ask, taker_buy_power,  amount_ask)
        order_bid = await make_order(rest, pair, "buy",  range_bid, taker_sell_power, amount_bid)
      await asyncio.sleep(1)

      L.debug("C2: wait for changes")
      async with obs_cond:
        needs_reorder = False
        while not needs_reorder:
          await obs_cond.wait()
          amount_ask, amount_bid = get_ideal_order_amount(pos, base_lot)
          needs_reorder = True in [
            check_needs_reorder( 1, order_ask, amount_ask, ob_ask, range_ask, taker_buy_power),
            check_needs_reorder(-1, order_bid, amount_bid, ob_bid, range_bid, taker_sell_power),
          ]

      L.debug("C3: cancel all orders")
      await cancel_orders(rest, pair, [order_ask, order_bid])
      async with obs_cond:
        while True in [
            order_ask is not None and order_ask.active,
            order_bid is not None and order_bid.active,
        ]:
          await obs_cond.wait()

  await asyncio.wait([asyncio.create_task(t) for t in [
    taker_observer(),
    maker_observer(),
    order_observer(),
    cycle_driver(),
    canceller.wait(),
  ]], return_when=asyncio.FIRST_COMPLETED)

@dataclass
class Order:
  id: str
  side: str

  price: int
  amount: int
  active: bool

  filled = 0

def analyze_taker_power(side: int, df: pd.DataFrame) -> float:
  df = df.copy()
  df["elapsed"] = time.time()*1000 - df["at"]
  df = df[df["elapsed"] <= MM_STAT_PERIOD*1000]
  df["grp"] = df["elapsed"] // (MM_STAT_FRAME*1000)

  dfr = df.groupby("grp").agg(
    amount=("amount", "sum"),
    elapsed=("elapsed", "mean"),
  ).reset_index()

  w = dfr["elapsed"] / dfr["elapsed"].max()
  w = np.exp(-1.0 * w)
  return np.average(dfr["amount"], weights=w) if w.sum() > 0 else 0

def analyze_maker_range(side: int, df: pd.DataFrame, edge: int) -> pd.DataFrame:
  df["price_"] = df["price"] * side

  df = df.sort_values(by="price_")
  df["grp"] = (df["price_"].diff().ne(1)).cumsum()
  df = df.groupby("grp").agg(
    price_first=("price_", "min"),
    price_last=("price_", "max"),
    amount=("amount", "sum"),
  ).reset_index(drop=True)

  last_edge = edge
  rows = []
  for idx, row in df.iterrows():
    if last_edge < row["price_first"]:
      rows.append((last_edge, row["price_first"]-1, 0))
    rows.append(tuple(row))
    last_edge = row["price_last"] + 1
  df = pd.DataFrame(rows, columns=df.columns)
  df["price_first"] = (df["price_first"] * side).astype(int)
  df["price_last"]  = (df["price_last"]  * side).astype(int)
  df["amount"]      = df["amount"].astype(int)
  df["power"]       = df["amount"].cumsum().astype(int)
  return df

def update_order(pair: bitbank.Pair, order: Order, msg: Dict) -> int:
  if order is None:
    return 0
  ret = 0

  method = msg["method"]
  for p in msg.get("params", []):
    if p.get("order_id") != order.id:
      continue

    if method == "spot_order_new" or method == "spot_order":
      status   = p["status"]
      executed = pair.to_inner_amount(p["executed_amount"])

      diff = executed - order.filled
      diff = diff if order.side == "buy" else -diff
      ret += diff
      order.filled = executed

      if status in ["FULLY_FILLED", "CANCELED_UNFILLED", "CANCELED_PARTIALLY_FILLED"]:
        order.active = False

    elif method == "spot_order_invalidation":
      order.active = False
  L.info(f"pos += {ret}")
  return ret

def check_needs_reorder(
  side: int,
  order: Order,
  expect_amount: int,
  ob: pd.DataFrame,
  ra: pd.DataFrame,
  taker_power: int,
):
  if expect_amount == 0:
    return order is not None and order.active
  elif order is None or not order.active:
    return True

  ob = ob[(ob["price"]*side) < (order.price*side)]
  if len(ob) == 0:
    return False

  maker_power = ob["amount"].sum()
  taker_power = taker_power * MM_ORDER_RATIO
  if maker_power > taker_power:
    inner = len(ra[(ra["power"] < taker_power) & (ra["amount"] == 0)]) > 0
    outer = len(ra[((ra["price_last"]*side) < (order.price*side)) & (ra["amount"] == 0)]) > 0
    return inner or outer
  return False

async def make_order(
  rest: bitbank.RestApi,
  pair: bitbank.Pair,
  side: str,
  ra: pd.DataFrame,
  taker_power: int,
  amount: Decimal,
) -> pd.DataFrame:
  L.info(f"make_order: {side}, {amount}")
  if amount == 0:
    return None

  # make new order
  taker_power = taker_power * MM_ORDER_RATIO
  ra = pd.concat([
    ra[(ra["power"] <  taker_power) & (ra["amount"] == 0)].iloc[::-1],
    ra[(ra["power"] >= taker_power) & (ra["amount"] == 0)].rename(columns={
      "price_first": "price_last",
      "price_last" : "price_first",
    }),
  ])
  for idx, pra in ra.iterrows():
    step = 1 if pra["price_first"] <= pra["price_last"] else -1
    for price in range(pra["price_last"], pra["price_first"]+step, -step):
      r = await rest.post("/user/spot/order", {
        "pair": pair.name,
        "amount": pair.to_outer_amount(amount),
        "price": pair.to_outer_price(price),
        "side": side,
        "type": "limit",
        "post_only": True,
      })
      order_id = r["order_id"]
      L.info(f"new order: {order_id}, {side}, {price}, {amount}")
      return Order(order_id, side, price, amount, True)

  L.debug("failed to make new order in the specified range")
  return None

async def cancel_orders(rest: bitbank.RestApi, pair: bitbank.Pair, orders: List[Order]):
  ids = [od.id for od in orders if od is not None and od.active]
  if len(ids) > 0:
    await rest.post("/user/spot/cancel_orders", {
      "pair": pair.name,
      "order_ids": ids,
    })

def get_ideal_order_amount(pos: int, base_lot: int) -> int:
  r = pos / base_lot - 1
  return (
    min(pos, int(round(quad(-r)*base_lot))),
    int(round(quad(r)*base_lot)),
  )

# https://kijitora-2018.hatenablog.com/entry/2018/12/23/102913
def quad(x):
  if x < -1:
    return 1
  if x <= 1:
    return -1/4 * (x+1)**2 + 1
  return 0

if __name__ == "__main__":
  asyncio.run(main())
