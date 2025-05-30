import os
import time
import json
import threading
import requests
from datetime import datetime, timezone, timedelta
from fyers_apiv3 import fyersModel
from fyers_apiv3.FyersWebsocket import data_ws

# ─── CONFIG & ENV ─────────────────────────────────────────────────────────────

# Load config.json
with open("config.json") as f:
    stock_quantities = json.load(f)["stocks"]
stocks = list(stock_quantities.keys())

# FYERS credentials from env
client_id    = os.getenv("CLIENT_ID")
access_token = os.getenv("ACCESS_TOKEN")

# Risk parameters
total_funds      = float(os.getenv("TOTAL_FUNDS", 100000))
loss_pct         = float(os.getenv("LOSS_PCT", 5))
daily_loss_limit = (loss_pct / 100) * total_funds

# Breakout levels & state
levels = {}
total_realized_pl = 0

# Storage for latest LTPs
ltp_data = {}

# ─── TIME HELPERS ─────────────────────────────────────────────────────────────

def get_ist_now():
    # timezone-aware UTC now + 5h30
    return datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)

def get_last_trading_day():
    prev = get_ist_now().date() - timedelta(days=1)
    for _ in range(7):
        if prev.weekday() < 5:  # Mon–Fri
            return prev.strftime("%Y-%m-%d")
        prev -= timedelta(days=1)
    raise RuntimeError("No valid trading day in past week")

# ─── INITIALIZE FYERS & LEVELS ────────────────────────────────────────────────

# REST client
fyers = fyersModel.FyersModel(client_id=client_id, token=access_token, is_async=False, log_path="")

# Determine previous trading day
prev_day = get_last_trading_day()
print(f"Previous trading day: {prev_day}")

# Fetch high/low for each symbol
for sym in stocks:
    data = {
        "symbol": sym,
        "resolution": "D",
        "date_format": "1",
        "range_from": prev_day,
        "range_to": prev_day,
        "cont_flag": "1"
    }
    resp = fyers.history(data)
    if resp.get("candles"):
        candle = resp["candles"][0]
        levels[sym] = {
            "high": candle[2],
            "low":  candle[3],
            "traded": False,
            "position": None,
            "entry_price": None,
            "stop_loss": None,
            "trailing_sl": None
        }
        print(f"{sym}  High={candle[2]}  Low={candle[3]}")
    else:
        print(f"Skipping {sym}: no historical data")
        levels[sym] = None

# Remove any with no data
stocks = [s for s in stocks if levels.get(s)]

# ─── WEBSOCKET CALLBACKS ─────────────────────────────────────────────────────

def onmessage(msg):
    sym = msg.get("symbol")
    ltp = msg.get("ltp")
    if sym and ltp is not None:
        try:
            ltp = float(ltp)
            ltp_data[sym] = ltp
            print(f"LTP received: {sym} → {ltp}")
        except:
            pass

def onerror(err):
    print("WebSocket Error:", err)

def onclose(msg):
    print("WebSocket Closed, reconnecting...", msg)
    threading.Thread(target=run_ws).start()

# Start WS
ws = data_ws.FyersDataSocket(
    access_token=f"{client_id}:{access_token}",
    on_message=onmessage,
    on_error=onerror,
    on_close=onclose,
    litemode=False, write_to_file=False, reconnect=True
)

def run_ws():
    ws.connect()
    ws.subscribe(symbols=stocks, data_type="SymbolUpdate")
    ws.keep_running()

threading.Thread(target=run_ws).start()
time.sleep(3)  # wait for connection

# ─── ORDER PLACEMENT HELPERS ─────────────────────────────────────────────────

def place_order(sym, side):
    """Place market order: side=1 (buy) or -1 (sell)."""
    order = {
        "symbol": sym,
        "qty": stock_quantities[sym],
        "type": 2,           # market
        "side": side,
        "productType": "INTRADAY",
        "limitPrice": 0,
        "stopPrice": 0,
        "validity": "DAY",
        "disclosedQty": 0,
        "offlineOrder": False,
        "stopLoss": 0,
        "takeProfit": 0
    }
    resp = fyers.place_order(order)
    if resp.get("id"):
        return resp["id"]
    print("Order rejected:", resp)
    return None

def confirm_order(oid):
    for _ in range(3):
        data = fyers.get_orders()
        for o in data.get("data", []):
            if o.get("id")==oid and o.get("status")==2:
                return o.get("tradedPrice", 0)
        time.sleep(1)
    return None

# ─── MAIN TRADE MANAGEMENT ────────────────────────────────────────────────────

def manage_trades():
    global total_realized_pl

    now = get_ist_now()
    # Only trade 9:15–15:10 IST
    if now.hour<9 or (now.hour==9 and now.minute<15) or now.hour>15 or (now.hour==15 and now.minute>=10):
        return

    # Square off exactly at 15:10
    if now.hour==15 and now.minute>=10:
        print("Market close — squaring off...")
        for s in stocks:
            lvl = levels[s]
            if lvl["position"]:
                side = -1 if lvl["position"]=="long" else 1
                place_order(s, side)
        ws.unsubscribe(symbols=stocks)
        print("Done — exiting.")
        exit(0)

    # For each symbol
    for s in stocks:
        lvl = levels[s]
        if not lvl or lvl["traded"]: continue

        ltp = ltp_data.get(s)
        if ltp is None:
            continue

        high = lvl["high"]
        low  = lvl["low"]
        print(f"Checking {s} | LTP={ltp} | High={high} | Low={low}")

        # Entry logic: EXACT breakout (no buffer)
        if ltp > high:
            oid = place_order(s, 1)
            px = confirm_order(oid) or ltp
            lvl.update({
                "traded": True,
                "position": "long",
                "entry_price": px,
                "stop_loss": low,
                "trailing_sl": low
            })
            print(f"LONG {s} @ {px}")

        elif ltp < low:
            oid = place_order(s, -1)
            px = confirm_order(oid) or ltp
            lvl.update({
                "traded": True,
                "position": "short",
                "entry_price": px,
                "stop_loss": high,
                "trailing_sl": high
            })
            print(f"SHORT {s} @ {px}")

        # Trailing SL update
        elif lvl["position"]=="long":
            moved = ltp - lvl["entry_price"]
            new_sl = lvl["stop_loss"] + moved
            if new_sl > lvl["trailing_sl"]:
                lvl["trailing_sl"] = new_sl
                print(f"TrailSL LONG {s} → {new_sl:.2f}")

        elif lvl["position"]=="short":
            moved = lvl["entry_price"] - ltp
            new_sl = lvl["stop_loss"] - moved
            if new_sl < lvl["trailing_sl"]:
                lvl["trailing_sl"] = new_sl
                print(f"TrailSL SHORT {s} → {new_sl:.2f}")

# ─── RUN MAIN LOOP ───────────────────────────────────────────────────────────

print("Starting main loop...")
while True:
    manage_trades()
    time.sleep(1)


