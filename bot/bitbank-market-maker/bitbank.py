import asyncio
import hashlib
import hmac
import json
import logging
import os
import pandas as pd
import socketio
import time

from aiohttp import ClientSession
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from pubnub.pnconfiguration import PNConfiguration
from pubnub.pubnub_asyncio import PubNubAsyncio, SubscribeListener
from typing import Dict, List, Tuple
from urllib.parse import urlencode, urlparse

L = logging.getLogger(__name__)

PRIVATE_ENDPOINT = "https://api.bitbank.cc/v1"
PUBLIC_ENDPOINT  = "https://public.bitbank.cc"

class RestApi:
  def __init__(self, ss: ClientSession, apikey: str, secret: str):
    self._session = ss
    self._apikey  = apikey
    self._secret  = secret.encode("utf-8")
    self._nonce   = int(time.time())

  async def pubget(self, path: str, params: Dict) -> Dict:
    abs_url = f"{PUBLIC_ENDPOINT}{path}"
    async with self._session.get(abs_url, params=params) as r:
      r.raise_for_status()
      return self._check(await r.json())

  async def get(self, path: str, params: Dict) -> Dict:
    if not path.startswith("/"):
      path = f"/{path}"

    self._nonce += 1
    nonce = str(self._nonce)
    query = urlencode(params)

    abs_url   = f"{PRIVATE_ENDPOINT}{path}?{query}"
    rel_url   = urlparse(abs_url).path
    signature = self._sign(f"{nonce}{rel_url}")
    headers   = self._make_headers(nonce, signature)

    async with self._session.get(abs_url, headers=headers) as r:
      r.raise_for_status()
      return self._check(await r.json())

  async def post(self, path: str, params: Dict) -> Dict:
    if not path.startswith("/"):
      path = f"/{path}"

    self._nonce += 1
    nonce     = str(self._nonce)
    body      = json.dumps(params)
    signature = self._sign(f"{nonce}{body}")
    headers   = self._make_headers(nonce, signature)

    abs_url = f"{PRIVATE_ENDPOINT}{path}"
    async with self._session.post(abs_url, data=body, headers=headers) as r:
      r.raise_for_status()
      return self._check(await r.json())

  def _sign(self, msg: str) -> str:
    return hmac.new(self._secret, msg.encode("utf-8"), hashlib.sha256).hexdigest()

  def _make_headers(self, nonce, signature):
    return {
      "Content-Type": "application/json",
      "ACCESS-KEY": self._apikey,
      "ACCESS-NONCE": nonce,
      "ACCESS-SIGNATURE": signature,
    }

  def _check(self, msg: Dict):
    if msg.get("success"):
      return msg.get("data", {})

    code = msg.get("data", {}).get("code")
    raise ApiError(code)

class ApiError(Exception):
  def __init__(self, code: int):
    self.code = code
    msg = ERROR_DICT.get(code, "UNKNOWN ERROR")
    super().__init__(f"{msg} ({code})")

class PrivateStream(SubscribeListener):
  def __init__(self, subkey, user, token, channel):
    super().__init__()

    self._subkey  = subkey
    self._user    = user
    self._token   = token
    self._channel = channel

    self._cond   = asyncio.Condition()
    self._msgs   = []
    self._pubnub = None

  async def __aenter__(self):
    pnconfig = PNConfiguration()
    pnconfig.subscribe_key    = self._subkey
    pnconfig.user_id          = self._user
    pnconfig.auth_key         = self._token
    pnconfig.enable_subscribe = True

    self._pubnub = PubNubAsyncio(pnconfig)
    self._pubnub.add_listener(self)

    sub = self._pubnub.channel(self._channel).subscription()
    sub.on_message = lambda msg: asyncio.create_task(self._push_incoming_msg(msg))
    sub.subscribe()

    L.info(f"Subscribed to channel: {self._channel}")
    return self

  async def __aexit__(self, a, b, c):
    self._pubnub.unsubscribe_all()
    await self._pubnub.stop()
    return False

  async def get(self, wait=True) -> List[Dict]:
    async with self._cond:
      while wait and len(self._msgs) == 0:
        await self._cond.wait()
      ret = self._msgs
      self._msgs = []
      return ret

  def status(self, pubnub, status):
    L.info(f"Status: {status}")

  async def _push_incoming_msg(self, msg: Dict) -> None:
    L.info(f"pubnub message received: {msg.message}")
    async with self._cond:
      self._msgs.append(msg.message)
      self._cond.notify()

class PublicStream:
  def __init__(self, url: str):
    self._sock  = socketio.AsyncClient()
    self._url   = url

    self._rooms = []
    self._cond  = asyncio.Condition()
    self._msgs  = []

    self._sock.on("message", lambda x: asyncio.create_task(self._push_incoming_msg(x)))

  async def __aenter__(self):
    await self._sock.connect(self._url, transports=['websocket'])
    return self

  async def __aexit__(self, a, b, c):
    await self._sock.disconnect()
    return False

  async def enter(self, room) -> None:
    if room not in self._rooms:
      await self._sock.emit("join-room", room)
      self._rooms.append(room)

  async def get(self, rooms, wait=True) -> List[Dict]:
    async with self._cond:
      while True:
        ret        = [msg for msg in self._msgs if msg["room_name"] in rooms]
        self._msgs = [msg for msg in self._msgs if msg["room_name"] not in rooms]
        if not wait or len(ret) > 0:
          return ret
        await self._cond.wait()

  async def _push_incoming_msg(self, msg: List[Dict]):
    if msg.get("room_name") is None:
      L.error("invalid message received")
      return
    async with self._cond:
      self._msgs.append(msg)
      self._cond.notify_all()

@dataclass
class Pair:
  name: str
  tick_size: Decimal
  lot_unit: Decimal

  def to_inner_price(self, x: str|Decimal) -> int:
    if type(x) is str:
      x = Decimal(x)
    return int(x / self.tick_size)

  def to_inner_amount(self, x: str|Decimal) -> int:
    if type(x) is str:
      x = Decimal(x)
    return int(x / self.lot_unit)

  def to_outer_price(self, x: int) -> str:
    return str(x * self.tick_size)

  def to_outer_amount(self, x: int) -> str:
    return str(x * self.lot_unit)

class OrderBook:
  def __init__(
    self,
    pubst: PublicStream,
    pair: Pair,
  ):
    self._pubst = pubst
    self._pair  = pair

    self._asks = {}
    self._bids = {}
    self._ver  = 1

    self._cond = asyncio.Condition()
    self._whole_received = asyncio.Event()

    self._rooms = [
      f"{room}_{self._pair.name}" for room in ["depth_diff", "depth_whole"]
    ]

  async def __aenter__(self):
    await asyncio.gather(*[self._pubst.enter(room) for room in self._rooms])
    self._task = asyncio.create_task(self._main())
    return self

  async def __aexit__(self, a, b, c):
    self._task.cancel()
    await self._task
    return False

  async def get(self, wait=True, ver=0) -> Tuple[pd.DataFrame, pd.DataFrame, int]:
    await self._whole_received.wait()
    async with self._cond:
      if wait and ver < self._ver:
        await self._cond.wait()
      df = pd.merge(
        pd.DataFrame(self._asks.items(), columns=["price", "ask"]),
        pd.DataFrame(self._bids.items(), columns=["price", "bid"]),
        on="price", how="outer",
      )
      df = df.sort_values(by="price", ascending=False).reset_index(drop=True)
      return df, self._ver

  async def _main(self):
    while True:
      try:
        msgs = await self._pubst.get(self._rooms)
        async with self._cond:
          for msg in msgs:
            room = msg["room_name"]
            if room.startswith("depth_diff"):
              self._apply_diff(msg)
            elif room.startswith("depth_whole"):
              self._whole_received.set()
              self._apply_whole(msg)
          self._ver += 1
          self._cond.notify_all()
      except asyncio.CancelledError:
        return
      except Exception as e:
        L.error(f"error happened in OrderBook thread: {e}")

  def _apply_diff(self, msg):
    data = msg.get("message", {}).get("data")
    if data is None:
      L.error("invalid depth diff data received")
      return

    for rec in data.get("a"):
      price  = self._pair.to_inner_price(rec[0])
      amount = self._pair.to_inner_amount(rec[1])
      if amount == 0:
        if price in self._asks: del self._asks[price]
      else:
        self._asks[price] = amount

    for rec in data.get("b"):
      price  = self._pair.to_inner_price(rec[0])
      amount = self._pair.to_inner_amount(rec[1])
      if amount == 0:
        if price in self._bids: del self._bids[price]
      else:
        self._bids[price] = amount

  def _apply_whole(self, msg):
    data = msg.get("message", {}).get("data")
    if data is None:
      L.error("invalid depth whole data received")
      return

    self._asks = {}
    self._bids = {}

    for rec in data.get("asks"):
      price  = self._pair.to_inner_price(rec[0])
      amount = self._pair.to_inner_amount(rec[1])
      self._asks[price] = amount

    for rec in data.get("bids"):
      price  = self._pair.to_inner_price(rec[0])
      amount = self._pair.to_inner_amount(rec[1])
      self._bids[price] = amount

class Transactions:
  def __init__(
      self,
      pubst: PublicStream,
      pair: Pair,
      keepdur = timedelta(hours=1),
      initial = [],
  ):
    self._pubst   = pubst
    self._pair    = pair
    self._keepdur = keepdur

    self._cond = asyncio.Condition()
    self._ver  = 1
    self._data = [self._to_inner_tuple(tr) for tr in initial]
    self._data.sort(key=lambda x: x[0])

    self._room = f"transactions_{self._pair.name}"

  async def __aenter__(self):
    await self._pubst.enter(self._room)
    self._task = asyncio.create_task(self._main())
    return self

  async def __aexit__(self, a, b, c):
    self._task.cancel()
    await self._task
    return False

  async def get(self, ver=0, wait=True) -> pd.DataFrame:
    async with self._cond:
      if wait and ver < self._ver:
        await self._cond.wait()
      return (
        pd.DataFrame(self._data, columns=["at", "side", "price", "amount"]),
        self._ver,
      )

  async def _main(self):
    while True:
      try:
        msgs = await self._pubst.get([self._room])
        async with self._cond:
          for msg in msgs:
            for tr in msg["message"]["data"]["transactions"]:
              self._data.append(self._to_inner_tuple(tr))

          # drop expired records
          if len(self._data) > 0:
            thresh = time.time() - self._keepdur.total_seconds()*1000
            drop = next((idx for idx, v in enumerate(self._data) if v[0] >= thresh), None)
            self._data = self._data[drop:]

          self._ver += 1
          self._cond.notify_all()
      except asyncio.CancelledError:
        return
      except Exception as e:
        L.error(f"error happened in Transactions thread: {e}")

  def _to_inner_tuple(self, tr: Dict):
    return (
      tr["executed_at"],
      tr["side"],
      self._pair.to_inner_price(tr["price"]),
      self._pair.to_inner_amount(tr["amount"]),
    )

async def fetch_all_pairs(rest: RestApi) -> Dict[str, Pair]:
  r = await rest.get("/spot/pairs", {})
  ret = {}
  for p in r["pairs"]:
    ret[p["name"]] = Pair(
      p["name"],
      Decimal("1e{}".format(-p["price_digits"])),
      Decimal("1e{}".format(-p["amount_digits"])),
    )
  return ret

async def subscribe_privst(rest: RestApi) -> PrivateStream:
  SUBKEY = "sub-c-ecebae8e-dd60-11e6-b6b1-02ee2ddab7fe"
  resp = await rest.get("/user/subscribe", {})

  ch  = resp["pubnub_channel"]
  tok = resp["pubnub_token"]

  st = PrivateStream(SUBKEY, ch, tok, ch)
  return st

async def subscribe_pubst() -> PublicStream:
  PUBST_HOST = "wss://stream.bitbank.cc"
  return PublicStream(PUBST_HOST)

async def subscribe_transactions(
  rest: RestApi,
  pubst: PublicStream,
  pair: Pair,
  keepdur=timedelta(hours=1),
) -> Transactions:
  initial = (await rest.pubget(f"/{pair.name}/transactions", {})).get("transactions", [])
  return Transactions(
    pubst,
    pair,
    keepdur = keepdur,
    initial = initial,
  )

ERROR_DICT = {
    10000: 'URLが存在しません',
    10001: 'システムエラーが発生しました。サポートにお問い合わせ下さい',
    10002: '不正なJSON形式です。送信内容をご確認下さい',
    10003: 'システムエラーが発生しました。サポートにお問い合わせ下さい',
    10005: 'タイムアウトエラーが発生しました。しばらく間をおいて再度実行して下さい',
    20001: 'API認証に失敗しました',
    20002: 'ACCESS-KEYの値が不正です',
    20003: 'ACCESS-KEYが存在しません',
    20005: 'ACCESS-SIGNATUREが存在しません',
    20011: '２段階認証に失敗しました',
    20014: 'SMS認証に失敗しました',
    20023: '２段階認証コードを入力して下さい',
    20024: 'SMS認証コードを入力して下さい',
    20025: '２段階認証コードとSMS認証コードを入力して下さい',
    20026: '一定回数以上２段階認証に失敗したためロックしました。60秒待ってから再度お試しください',
    20034: 'ACCESS-REQUEST-TIMEの時刻が不正です',
    20035: 'ACCESS-TIME-WINDOW内にリクエストが送信されませんでした',
    20036: 'ACCESS-REQUEST-TIMEおよびACCESS-NONCEが存在しません',
    20037: 'ACCESS-REQUEST-TIMEの値が不正です',
    20038: 'ACCESS-TIME-WINDOWの値が不正です',
    20039: 'ACCESS-NONCEの値が不正です',
    30001: '注文数量を指定して下さい',
    30006: '注文IDを指定して下さい',
    30007: '注文ID配列を指定して下さい',
    30009: '銘柄を指定して下さい',
    30012: '注文価格を指定して下さい',
    30013: '売買どちらかを指定して下さい',
    30015: '注文タイプを指定して下さい',
    30016: 'アセット名を指定して下さい',
    30019: 'uuidを指定して下さい',
    30039: '出金額を指定して下さい',
    30101: 'トリガー価格を指定してください',
    40001: '注文数量が不正です',
    40006: 'count値が不正です',
    40007: '終了時期が不正です',
    40008: 'end_id値が不正です',
    40009: 'from_id値が不正です',
    40013: '注文IDが不正です',
    40014: '注文ID配列が不正です',
    40015: '指定された注文が多すぎます',
    40017: '銘柄名が不正です',
    40020: '注文価格が不正です',
    40021: '売買区分が不正です',
    40022: '開始時期が不正です',
    40024: '注文タイプが不正です',
    40025: 'アセット名が不正です',
    40028: 'uuidが不正です',
    40048: '出金額が不正です',
    40112: 'トリガー価格が不正です',
    40113: 'post_only値が不正です',
    40114: 'Post Onlyはご指定の注文タイプでは指定できません',
    50003: '現在、このアカウントはご指定の操作を実行できない状態となっております。サポートにお問い合わせ下さい',
    50004: '現在、このアカウントは仮登録の状態となっております。アカウント登録完了後、再度お試し下さい',
    50005: '現在、このアカウントはロックされております。サポートにお問い合わせ下さい',
    50006: '現在、このアカウントはロックされております。サポートにお問い合わせ下さい',
    50008: 'ユーザの本人確認が完了していません',
    50009: 'ご指定の注文は存在しません',
    50010: 'ご指定の注文はキャンセルできません',
    50011: 'APIが見つかりません',
    50026: 'ご指定の注文は既にキャンセル済みです',
    50027: 'ご指定の注文は既に約定済みです',
    60001: '保有数量が不足しています',
    60002: '成行買い注文の数量上限を上回っています',
    60003: '指定した数量が制限を超えています',
    60004: '指定した数量がしきい値を下回っています',
    60005: '指定した価格が上限を上回っています',
    60006: '指定した価格が下限を下回っています',
    60011: '同時発注制限件数(30件)を上回っています',
    60016: '指定したトリガー価格が上限を上回っています',
    60017: '出金数量が上限を上回っています',
    70001: 'システムエラーが発生しました。サポートにお問い合わせ下さい',
    70002: 'システムエラーが発生しました。サポートにお問い合わせ下さい',
    70003: 'システムエラーが発生しました。サポートにお問い合わせ下さい',
    70004: '現在取引停止中のため、注文を承ることができません',
    70005: '現在買い注文停止中のため、注文を承ることができません',
    70006: '現在売り注文停止中のため、注文を承ることができません',
    70009: 'ただいま成行注文を一時的に制限しています。指値注文をご利用ください',
    70010: 'ただいまシステム負荷が高まっているため、最小注文数量を一時的に引き上げています',
    70011: 'ただいまリクエストが混雑してます。しばらく時間を空けてから再度リクエストをお願いします',
    70012: 'システムエラーが発生しました。サポートにお問い合わせ下さい',
    70013: 'ただいまシステム負荷が高まっているため、注文および注文キャンセルを一時的に制限しています',
    70014: 'ただいまシステム負荷が高まっているため、出金申請および出金申請キャンセルを一時的に制限しています',
    70015: 'ただいまシステム負荷が高まっているため、貸出申請および貸出申請キャンセルを一時的に制限しています',
    70016: '貸出申請および貸出申請キャンセル停止中のため、リクエストを承ることができません',
    70017: '指定された銘柄は注文停止中のため、リクエストを承ることができません',
    70018: '指定された銘柄は注文およびキャンセル停止中のため、リクエストを承ることができません',
    70019: '注文はキャンセル中です',
    70020: '現在成行注文停止中のため、注文を承ることができません',
    70021: '指値注文価格が乖離率を超過しています',
    70022: '現在逆指値指値注文停止中のため、注文を承ることができません',
    70023: '現在逆指値成行注文停止中のため、注文を承ることができません'
}

if __name__ == "__main__":
  async def main():
    async with ClientSession() as ss:
      rest = RestApi(
        ss,
        os.environ.get("MM_API_KEY"),
        os.environ.get("MM_API_SECRET"))

      pairs = await fetch_all_pairs(rest)
      print(pairs)

      #async with (await subscribe_privst(rest)) as st:
      #  print(await st.fetch())
      async with (await subscribe_pubst()) as st:
        #async with (await subscribe_transactions(rest, st, pairs["btc_jpy"])) as tr:
        #  print(await tr.get(wait=False))
        #  print(await tr.get(wait=True))
        async with OrderBook(st, pairs["btc_jpy"]) as ob:
          print(await ob.get(wait=False))
          print(await ob.get(wait=True))
  asyncio.run(main())
