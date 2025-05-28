import os
import time
import threading
import requests
import json
from datetime import datetime, timezone, timedelta
from fyers_apiv3 import fyersModel
from fyers_apiv3.FyersWebsocket import data_ws


def get_ist_now():
    return datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)


# Load configuration from config.json
try:
    with open("config.json", "r") as config_file:
        config = json.load(config_file)
    stock_quantities = config["stocks"]
    stocks = list(stock_quantities.keys())
except Exception as e:
    print(f"Config load error: {e}")
    exit(1)

# Initialize FYERS API
client_id = os.getenv("CLIENT_ID")
access_token = os.getenv("ACCESS_TOKEN")

print("Initializing FYERS client...")
fyers = fyersModel.FyersModel(client_id=client_id, token=access_token, is_async=False, log_path="")
print("FYERS client initialized.")

trail_amount = 1
total_funds = 110
daily_loss_limit = 0.05 * total_funds
levels = {}
total_realized_pl = 0

# Wait for market to open (9:15 IST)
while True:
    ist = get_ist_now()
    if ist.weekday() < 5 and (ist.hour > 9 or (ist.hour == 9 and ist.minute >= 15)):
        break
    print(f"Waiting for market to open... Current IST: {ist.strftime('%H:%M')}")
    time.sleep(60)

def get_last_trading_day():
    prev = get_ist_now().date() - timedelta(days=1)
    for _ in range(7):  # Check the last 7 days max
        if prev.weekday() < 5:  # Mon-Fri are 0 to 4
            return prev
        prev -= timedelta(days=1)
    raise ValueError("Couldn't find a valid trading day within 7 days.")

    
    try:
            data = {
                "symbol": stocks[0],
                "resolution": "D",
                "date_format": "1",
                "range_from": date_str,
                "range_to": date_str,
                "cont_flag": "1"
            }
            result = fyers.history(data)
            if result.get("candles"):
                return date_str
    except:
            pass
    prev -= timedelta(days=1)

previous_day = get_last_trading_day()
print(f"Previous trading day: {previous_day}")

# Fetch high/low for all stocks
for symbol in stocks:
    data = {
        "symbol": symbol,
        "resolution": "D",
        "date_format": "1",
        "range_from": previous_day,
        "range_to": previous_day,
        "cont_flag": "1"
    }
    try:
        hist = fyers.history(data)
        if hist.get("candles"):
            candle = hist["candles"][0]
            levels[symbol] = {
                "high": candle[2],
                "low": candle[3],
                "traded": False,
                "done_trading": False,
                "position": None,
                "entry_price": None,
                "stop_loss": None,
                "trailing_stop": None,
                "latest_ltp": None,
                "quantity": stock_quantities[symbol],
                "order_id": None
            }
            print(f"{symbol} | High: {candle[2]} | Low: {candle[3]}")
    except Exception as e:
        print(f"{symbol} data error: {e}")
        levels[symbol] = None

stocks = [s for s in stocks if levels.get(s) is not None]

def on_connect():
    print("WebSocket Connected")
    fyers_data_socket.subscribe(symbols=stocks, data_type="SymbolUpdate")
    fyers_data_socket.keep_running()

def onmessage(msg):
    # Safely ignore non-price messages
    symbol = msg.get("symbol")
    ltp = msg.get("ltp")

    if symbol is None or ltp is None:
        print("Skipping non-LTP message:", msg)
        return

    ltp = float(ltp)
    ltp_data[symbol] = ltp
    print(f"LTP received: {symbol} | LTP: {ltp}")



def on_error(msg):
    print(f"WebSocket error: {msg}")

def on_close(msg):
    print(f"WebSocket closed: {msg}")

fyers_data_socket = data_ws.FyersDataSocket(
    access_token=f"{client_id}:{access_token}",
    log_path="",
    litemode=False,
    write_to_file=False,
    reconnect=True,
    on_connect=on_connect,
    on_message=onmessage,
    on_error=on_error,
    on_close=on_close
)

def run_ws():
    fyers_data_socket.connect()

threading.Thread(target=run_ws).start()
time.sleep(5)

def confirm_order(order_id):
    try:
        orders = fyers.get_orders()
        for order in orders.get("data", []):
            if order.get("id") == order_id and order.get("status") == 2:
                return order.get("tradedPrice")
    except:
        pass
    return None

def place_trade(symbol, side):
    qty = levels[symbol]["quantity"]
    order = {
        "symbol": symbol,
        "qty": qty,
        "type": 2,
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
    res = fyers.place_order(order)
    if "id" in res:
        print(f"{'Buy' if side == 1 else 'Sell'} order placed for {symbol}")
        return res["id"]
    else:
        print(f"Order error: {res}")
        return None

def calculate_total_pl():
    unrealized = 0
    for s in stocks:
        if levels[s]["position"] and levels[s]["latest_ltp"]:
            qty = levels[s]["quantity"]
            entry = levels[s]["entry_price"]
            ltp = levels[s]["latest_ltp"]
            diff = ltp - entry if levels[s]["position"] == "long" else entry - ltp
            unrealized += diff * qty
    return total_realized_pl + unrealized

def manage_trades():
    global total_realized_pl

    for s in stocks:
        l = levels[s]
        ltp = l["latest_ltp"]
        print(f"Checking {s} | LTP: {ltp} | High: {l['high']} | Low: {l['low']} | Traded: {l['traded']}")


        if l["done_trading"] or ltp is None:
            continue

        print(f"{s} | LTP: {ltp} | High: {l['high']} | Low: {l['low']} | Traded: {l['traded']}")

        # TRAILING STOP EXIT
        if l["traded"] and l["position"] == "long" and ltp < l["trailing_stop"]:
            order_id = place_trade(s, -1)
            if order_id:
                exit_price = confirm_order(order_id) or ltp
                pl = (exit_price - l["entry_price"]) * l["quantity"]
                total_realized_pl += pl
                print(f"{s} LONG TSL hit. Exit P/L: ₹{pl:.2f}")
            l["done_trading"] = True
            l["position"] = None
            continue

        if l["traded"] and l["position"] == "short" and ltp > l["trailing_stop"]:
            order_id = place_trade(s, 1)
            if order_id:
                exit_price = confirm_order(order_id) or ltp
                pl = (l["entry_price"] - exit_price) * l["quantity"]
                total_realized_pl += pl
                print(f"{s} SHORT TSL hit. Exit P/L: ₹{pl:.2f}")
            l["done_trading"] = True
            l["position"] = None
            continue

        # TRADE ENTRY WITH BUFFER
        if not l["traded"] and calculate_total_pl() >= -daily_loss_limit:
            buffer = 0.2
            print(f"Checking entry: {s} | LTP: {ltp} | High: {l['high']} | Low: {l['low']}")
            print(f"Evaluating entry for {s} | LTP > High+Buffer: {ltp > l['high'] + buffer} | LTP < Low-Buffer: {ltp < l['low'] - buffer}")

            if ltp > l["high"] + buffer:
                order_id = place_trade(s, 1)
                if order_id:
                    entry = confirm_order(order_id) or ltp
                    l.update({
                        "traded": True,
                        "position": "long",
                        "entry_price": entry,
                        "stop_loss": l["low"],
                        "trailing_stop": l["low"],
                        "order_id": order_id
                    })
                    print(f"{s} LONG Entry at ₹{entry}")

            elif ltp < l["low"] - buffer:
                order_id = place_trade(s, -1)
                if order_id:
                    entry = confirm_order(order_id) or ltp
                    l.update({
                        "traded": True,
                        "position": "short",
                        "entry_price": entry,
                        "stop_loss": l["high"],
                        "trailing_stop": l["high"],
                        "order_id": order_id
                    })
                    print(f"{s} SHORT Entry at ₹{entry}")

        # ADVANCED TRAILING SL
        elif l["traded"]:
            if l["position"] == "long":
                moved = ltp - l["entry_price"]
                base = l["stop_loss"]
                new_sl = base + moved
                if new_sl > l["trailing_stop"]:
                    l["trailing_stop"] = new_sl
                    print(f"{s} Trailing SL (long) moved to ₹{l['trailing_stop']:.2f}")

            elif l["position"] == "short":
                moved = l["entry_price"] - ltp
                base = l["stop_loss"]
                new_sl = base - moved
                if new_sl < l["trailing_stop"]:
                    l["trailing_stop"] = new_sl
                    print(f"{s} Trailing SL (short) moved to ₹{l['trailing_stop']:.2f}")



def square_off():
    global total_realized_pl
    for s in stocks:
        l = levels[s]
        if l["position"] == "long":
            order_id = place_trade(s, -1)
            if order_id:
                exit_price = confirm_order(order_id)
                if exit_price:
                    pl = (exit_price - l["entry_price"]) * l["quantity"]
                    total_realized_pl += pl
                    print(f"{s} long exit: P/L={pl}")
        elif l["position"] == "short":
            order_id = place_trade(s, 1)
            if order_id:
                exit_price = confirm_order(order_id)
                if exit_price:
                    pl = (l["entry_price"] - exit_price) * l["quantity"]
                    total_realized_pl += pl
                    print(f"{s} short exit: P/L={pl}")
        l["position"] = None
        l["done_trading"] = True

# Main loop
print("Starting main loop...")

try:
    while True:
        now = get_ist_now()

        # PING Healthchecks once per minute
        if now.second == 0:
            try:
                requests.get("https://hc-ping.com/3ddd713f-35a0-4b08-9d02-3d25ca7509e9")
            except:
                pass

        if now.hour == 15 and now.minute >= 10:
            print("Market close — squaring off positions...")
            square_off()
            break

        manage_trades()
        time.sleep(2)

except KeyboardInterrupt:
    print("Stopped manually.")
finally:
    fyers_data_socket.unsubscribe(symbols=stocks)
    print("Exiting.")

