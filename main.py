# pip install pybit pandas pyarrow
import os
import time
import json
import logging
import pandas as pd
from datetime import datetime, timezone

from pybit.unified_trading import WebSocket  # 注意：不同版本鍵名略有差異



# ========= 參數 =========
TESTNET = False
SYMBOL = "BTCUSDT"
CATEGORY = "linear"      # bybit: linear / inverse / spot
INTERVAL = "15"          # 15 分 K
DATA_FILE = f"data/{SYMBOL}_{INTERVAL}.parquet"

# ========= 小工具 =========
def ensure_dir(path: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)

def load_local_df() -> pd.DataFrame:
    if os.path.exists(DATA_FILE):
        df = pd.read_parquet(DATA_FILE)
        if not isinstance(df.index, pd.DatetimeIndex):
            df.index = pd.to_datetime(df.index, utc=True)
        return df.sort_index()
    cols = ["open","high","low","close","volume"]
    return pd.DataFrame(columns=cols).astype({c: float for c in cols})

def save_local_df(df: pd.DataFrame):
    ensure_dir(DATA_FILE)
    df.sort_index().to_parquet(DATA_FILE)

# ========= 解析 K 線訊息（請依你 pybit 版本微調鍵名）=========
def parse_kline(msg: dict):
    """
    專為你目前的 Bybit Unified V5 WS 訊息格式：
    msg["data"] 是 list，每筆有：
      start (ms), end (ms), open/high/low/close/volume (字串), confirm (bool)
    回傳：(bar_ts, open, high, low, close, volume, is_closed)
    """
    dlist = msg.get("data", [])
    if not dlist:
        return None

    d = dlist[0]

    # 開盤時間（K 棒的時間戳）
    start_ms = int(d["start"])
    # 是否已收盤
    is_closed = bool(d["confirm"])

    # 轉成 float
    o = float(d["open"])
    h = float(d["high"])
    l = float(d["low"])
    c = float(d["close"])
    v = float(d.get("volume", 0) or 0)

    # pandas 時間（UTC）
    ts = pd.to_datetime(start_ms, unit="ms", utc=True)
    return ts, o, h, l, c, v, is_closed


# ========= WebSocket 回呼：有新 15m K 收盤就存檔 =========
df_cache = load_local_df()
last_closed_start_ms = None  # ← 新增：記錄最近一次已處理的收盤K（以start_ms辨識）

def on_kline_message(msg: dict):
    global df_cache, last_closed_start_ms

    # 先解析，不要先印 RAW
    try:
        parsed = parse_kline(msg)
        if not parsed:
            logging.debug("skip msg (no data)")
            return
        ts, o, h, l, c, v, is_closed = parsed
    except Exception as e:
        logging.exception(f"parse error: {e} ; raw={msg}")
        return

    # 只在「收盤」時處理
    if not is_closed:
        return

    # 同一根避免重複處理（以開盤時間辨識）
    start_ms = int(ts.timestamp() * 1000)
    if last_closed_start_ms == start_ms:
        return
    last_closed_start_ms = start_ms

    # 若想看RAW，也放到這裡（只在收盤時印一次）
    # print("\n=== RAW WS MESSAGE (closed) ===")
    # print(msg)

    # 寫入/更新這根
    df_cache.loc[ts, ["open","high","low","close","volume"]] = [o, h, l, c, v]
    # 去重 + 排序（保險）
    df_cache = df_cache[~df_cache.index.duplicated(keep="last")].sort_index()
    save_local_df(df_cache)

    logging.info(f"Saved 15m bar: {ts}  O:{o} H:{h} L:{l} C:{c} V:{v}")


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )
    os.makedirs("data", exist_ok=True)
    logging.info(f"Loaded local bars: {len(df_cache)} ; latest={df_cache.index.max() if not df_cache.empty else None}")

    ws = WebSocket(channel_type=CATEGORY, testnet=TESTNET)



    # 不同 pybit 版本的訂閱介面略不同，以下兩種你擇一（看你版本支援哪個）：
    # 1) topic 字串：
    try:
        ws.subscribe(topic=f"kline.{INTERVAL}.{SYMBOL}", callback=on_kline_message)
        logging.info(f"Subscribed topic=kline.{INTERVAL}.{SYMBOL}")
    except Exception:
        # 2) 專用方法（有些版本是這個）
        ws.kline_stream(
        interval=INTERVAL,       # "15"
        symbol=SYMBOL,           # "BTCUSDT"
        callback=on_kline_message
    )


    # 阻塞主執行緒（依版本而定，常見需要保持活著）
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Bye")

if __name__ == "__main__":
    main()
