import time
import threading
import json
from datetime import datetime, timedelta
from fyers_apiv3 import fyersModel
from fyers_apiv3.FyersWebsocket import data_ws

# Load configuration from config.json
try:
    with open("config.json", "r") as config_file:
        config = json.load(config_file)
    stock_quantities = config["stocks"]
    stocks = list(stock_quantities.keys())
except FileNotFoundError:
    print("Error: config.json file not found. Please create it with 'stocks' dictionary.")
    exit(1)
except KeyError as e:
    print(f"Error: Missing key in config.json: {e}")
    exit(1)
except Exception as e:
    print(f"Error reading config.json: {e}")
    exit(1)

# Initialize FYERS API
client_id = "ZV86OJ348A-100"
access_token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhdWQiOlsiZDoxIiwiZDoyIiwieDowIiwieDoxIiwieDoyIl0sImF0X2hhc2giOiJnQUFBQUFCb0lzdGZxMmoxaC1VcGxiNzlXWFBCcGFWSHJxWWJrU21wZGhHM1hIdlZnRjJ6SGwxNVJSbnNkV2N6ckRuUVdwekdXYVJwMThNaG94ZVhhWkxRZ2wwaDVMTmxwdjdnOHl1Zmh3cXVBR3dfakZ3cUZ3bz0iLCJkaXNwbGF5X25hbWUiOiIiLCJvbXMiOiJLMSIsImhzbV9rZXkiOiJlODlhNjUxMjhiMGFhMDllMjJlMWJkZjFhZjgwMmQwOWE3YWE3MTQ2M2NiYzk3NzU4OTg5MmE0NCIsImlzRGRwaUVuYWJsZWQiOiJOIiwiaXNNdGZFbmFibGVkIjoiTiIsImZ5X2lkIjoiWUQwNDQzNyIsImFwcFR5cGUiOjEwMCwiZXhwIjoxNzQ3MTgyNjAwLCJpYXQiOjE3NDcxMTA3NTEsImlzcyI6ImFwaS5meWVycy5pbiIsIm5iZiI6MTc0NzExMDc1MSwic3ViIjoiYWNjZXNzX3Rva2VuIn0.6yfzwelUIL7HS1dyfIMw5fw2QqpSjpSAp2U7Ka2o9a4"  # Replace with your actual access token
print("Initializing FYERS API client...")
fyers = fyersModel.FyersModel(client_id=client_id, token=access_token, is_async=False, log_path="")
print("FYERS API client initialized.")

# Define parameters
trail_amount = 1
total_funds = 100000
loss_percentage = 5
daily_loss_limit = (loss_percentage / 100) * total_funds

# Global levels dictionary
levels = {}

# Function to find the last trading day (handles holidays)
def get_last_trading_day():
    current_date = datetime.now()
    previous_day = current_date - timedelta(days=1)
    
    while True:
        previous_day_str = previous_day.strftime("%Y-%m-%d")
        data = {
            "symbol": stocks[0],
            "resolution": "D",
            "date_format": "1",
            "range_from": previous_day_str,
            "range_to": previous_day_str,
            "cont_flag": "1"
        }
        try:
            historical_data = fyers.history(data)
            if 'candles' in historical_data and len(historical_data['candles']) > 0:
                print(f"Found trading day: {previous_day_str}")
                return previous_day_str
            else:
                print(f"No data for {previous_day_str} (likely a holiday), checking previous day...")
                previous_day -= timedelta(days=1)
        except Exception as e:
            print(f"Error checking {previous_day_str}: {e}, assuming holiday and checking previous day...")
            previous_day -= timedelta(days=1)

# Check if the current time is within trading hours
current_time = time.localtime()
if (current_time.tm_hour < 9 or (current_time.tm_hour == 9 and current_time.tm_min < 15) or 
    current_time.tm_hour >= 15 and current_time.tm_min >= 10):  # Updated to 3:10 PM
    print(f"Current time {current_time.tm_hour}:{current_time.tm_min} is outside trading hours (9:15 AM to 3:10 PM IST). Exiting script.")
    exit(0)

# Fetch the last trading day's date
previous_day = get_last_trading_day()
print(f"Using previous trading day: {previous_day}")

# Fetch previous trading day's high and low
print("Fetching historical data...")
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
        historical_data = fyers.history(data)
        if 'candles' in historical_data and len(historical_data['candles']) > 0:
            candle = historical_data['candles'][0]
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
            print(f"Successfully fetched historical data for {symbol}: High={candle[2]}, Low={candle[3]}")
        else:
            print(f"No data for {symbol} on {previous_day}: {historical_data}")
            levels[symbol] = None
    except Exception as e:
        print(f"Error fetching historical data for {symbol}: {e}")
        levels[symbol] = None

# Remove symbols with no historical data
stocks = [symbol for symbol in stocks if levels[symbol] is not None]

total_realized_pl = 0
print(f"Initial total realized P/L: {total_realized_pl}")

# WebSocket callbacks for real-time LTP updates
def on_connect():
    print("WebSocket Connected", flush=True)
    fyers_data_socket.subscribe(symbols=list(stock_quantities.keys()), data_type="SymbolUpdate")
    fyers_data_socket.keep_running()

def on_message(message):
    try:
        symbol = message.get('symbol')
        if not symbol:  # Skip messages without a symbol
            return
        ltp = message.get('ltp')
        timestamp = message.get('exch_feed_time')
        if symbol in levels:
            levels[symbol]['latest_ltp'] = ltp
            print(f"Updated LTP for {symbol}: {ltp} at {datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')}", flush=True)
        else:
            print(f"Symbol {symbol} not in levels", flush=True)
    except Exception as e:
        print(f"Error in on_message: {e}", flush=True)

def on_error(message):
    print(f"WebSocket Error: {message}", flush=True)

def on_close(message):
    print(f"WebSocket Closed: {message}", flush=True)
    print("Attempting to reconnect to WebSocket...", flush=True)

# Initialize WebSocket with callbacks
fyers_data_socket = data_ws.FyersDataSocket(
    access_token=f"{client_id}:{access_token}",
    log_path="",
    litemode=False,
    write_to_file=False,
    reconnect=True,
    on_connect=on_connect,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close
)

# Start WebSocket in a separate thread
def run_websocket():
    fyers_data_socket.connect()

print("Starting WebSocket thread...")
websocket_thread = threading.Thread(target=run_websocket)
websocket_thread.start()

# Wait for WebSocket to connect and receive initial updates
time.sleep(5)

def confirm_order(order_id):
    """Confirm if an order was executed and return the execution price."""
    max_retries = 3
    retry_delay = 2  # seconds
    for attempt in range(max_retries):
        try:
            response = fyers.get_orders()
            if response.get("s") == "ok" and response.get("data"):
                for order in response["data"]:
                    if order.get("id") == order_id:
                        status = order.get("status")
                        if status == 2:  # 2 means "Filled" in FYERS API
                            avg_price = order.get("tradedPrice", 0)
                            print(f"Order {order_id} executed successfully at {avg_price}")
                            return avg_price
                        else:
                            print(f"Order {order_id} not yet executed. Status: {status}")
                            return None
                print(f"Order {order_id} not found in order list (attempt {attempt + 1}/{max_retries}).")
            else:
                print(f"Failed to fetch orders (attempt {attempt + 1}/{max_retries}): {response}")
        except Exception as e:
            print(f"Error fetching orders for {order_id} (attempt {attempt + 1}/{max_retries}): {e}")
        if attempt < max_retries - 1:
            print(f"Retrying after {retry_delay} seconds...")
            time.sleep(retry_delay)
    print(f"Failed to confirm order {order_id} after {max_retries} attempts.")
    return None

def manage_trades():
    global levels, total_realized_pl
    print("Managing trades...")
    for symbol in stocks:
        if levels[symbol]['done_trading']:
            print(f"{symbol} has completed its trade for the session, skipping...")
            continue
        if levels[symbol]['latest_ltp'] is None:
            print(f"No LTP for {symbol}, skipping...")
            continue

        ltp = levels[symbol]['latest_ltp']
        print(f"Checking {symbol}: LTP={ltp}, High={levels[symbol]['high']}, Low={levels[symbol]['low']}")
        
        # Trade entry logic
        if not levels[symbol]['traded'] and not levels[symbol]['done_trading'] and calculate_total_pl() >= -daily_loss_limit:
            try:
                if ltp > levels[symbol]['high']:
                    order_data = {
                        "symbol": symbol,
                        "qty": levels[symbol]['quantity'],
                        "type": 2,  # Market order
                        "side": 1,  # Buy
                        "productType": "INTRADAY",
                        "limitPrice": 0,
                        "stopPrice": 0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "stopLoss": 0,
                        "takeProfit": 0
                    }
                    response = fyers.place_order(order_data)
                    if 'id' in response:
                        order_id = response['id']
                        print(f"Buy order placed for {symbol} at {ltp} with quantity {levels[symbol]['quantity']}, Order ID: {order_id}")
                        levels[symbol]['order_id'] = order_id
                        levels[symbol]['traded'] = True
                        avg_price = confirm_order(order_id)
                        if avg_price:
                            levels[symbol]['position'] = 'long'
                            levels[symbol]['entry_price'] = avg_price
                            levels[symbol]['stop_loss'] = levels[symbol]['low']
                            levels[symbol]['trailing_stop'] = levels[symbol]['low']
                        else:
                            print(f"Buy order for {symbol} not executed, position not updated.")
                    else:
                        print(f"Failed to place buy order for {symbol}: {response}")
                elif ltp < levels[symbol]['low']:
                    order_data = {
                        "symbol": symbol,
                        "qty": levels[symbol]['quantity'],
                        "type": 2,  # Market order
                        "side": -1,  # Sell
                        "productType": "INTRADAY",
                        "limitPrice": 0,
                        "stopPrice": 0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "stopLoss": 0,
                        "takeProfit": 0
                    }
                    response = fyers.place_order(order_data)
                    if 'id' in response:
                        order_id = response['id']
                        print(f"Sell order placed for {symbol} at {ltp} with quantity {levels[symbol]['quantity']}, Order ID: {order_id}")
                        levels[symbol]['order_id'] = order_id
                        levels[symbol]['traded'] = True
                        avg_price = confirm_order(order_id)
                        if avg_price:
                            levels[symbol]['position'] = 'short'
                            levels[symbol]['entry_price'] = avg_price
                            levels[symbol]['stop_loss'] = levels[symbol]['high']
                            levels[symbol]['trailing_stop'] = levels[symbol]['high']
                        else:
                            print(f"Sell order for {symbol} not executed, position not updated.")
                    else:
                        print(f"Failed to place sell order for {symbol}: {response}")
            except Exception as e:
                print(f"Error processing trade for {symbol}: {e}")
                continue

        # Trailing stop loss and exit logic
        try:
            if levels[symbol]['position'] == 'long':
                if ltp > levels[symbol]['trailing_stop']:
                    levels[symbol]['trailing_stop'] = max(levels[symbol]['trailing_stop'], ltp - trail_amount)
                    print(f"Updated trailing stop for {symbol} (long): {levels[symbol]['trailing_stop']}")
                if ltp < levels[symbol]['trailing_stop']:
                    order_data = {
                        "symbol": symbol,
                        "qty": levels[symbol]['quantity'],
                        "type": 2,
                        "side": -1,
                        "productType": "INTRADAY",
                        "limitPrice": 0,
                        "stopPrice": 0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "stopLoss": 0,
                        "takeProfit": 0
                    }
                    response = fyers.place_order(order_data)
                    if 'id' in response:
                        order_id = response['id']
                        print(f"Exit sell order placed for {symbol} at {ltp} with quantity {levels[symbol]['quantity']}, Order ID: {order_id}")
                        avg_price = confirm_order(order_id)
                        if avg_price:
                            exit_price = avg_price
                            pl = (exit_price - levels[symbol]['entry_price']) * levels[symbol]['quantity']
                            total_realized_pl += pl
                            print(f"Realized P/L for {symbol}: {pl}, Total Realized P/L: {total_realized_pl}")
                            levels[symbol]['position'] = None
                            levels[symbol]['entry_price'] = None
                            levels[symbol]['stop_loss'] = None
                            levels[symbol]['trailing_stop'] = None
                            levels[symbol]['order_id'] = None
                            levels[symbol]['done_trading'] = True
                    else:
                        print(f"Failed to place exit sell order for {symbol}: {response}")
            elif levels[symbol]['position'] == 'short':
                if ltp < levels[symbol]['trailing_stop']:
                    levels[symbol]['trailing_stop'] = min(levels[symbol]['trailing_stop'], ltp + trail_amount)
                    print(f"Updated trailing stop for {symbol} (short): {levels[symbol]['trailing_stop']}")
                if ltp > levels[symbol]['trailing_stop']:
                    order_data = {
                        "symbol": symbol,
                        "qty": levels[symbol]['quantity'],
                        "type": 2,
                        "side": 1,
                        "productType": "INTRADAY",
                        "limitPrice": 0,
                        "stopPrice": 0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "stopLoss": 0,
                        "takeProfit": 0
                    }
                    response = fyers.place_order(order_data)
                    if 'id' in response:
                        order_id = response['id']
                        print(f"Exit buy order placed for {symbol} at {ltp} with quantity {levels[symbol]['quantity']}, Order ID: {order_id}")
                        avg_price = confirm_order(order_id)
                        if avg_price:
                            exit_price = avg_price
                            pl = (levels[symbol]['entry_price'] - exit_price) * levels[symbol]['quantity']
                            total_realized_pl += pl
                            print(f"Realized P/L for {symbol}: {pl}, Total Realized P/L: {total_realized_pl}")
                            levels[symbol]['position'] = None
                            levels[symbol]['entry_price'] = None
                            levels[symbol]['stop_loss'] = None
                            levels[symbol]['trailing_stop'] = None
                            levels[symbol]['order_id'] = None
                            levels[symbol]['done_trading'] = True
                    else:
                        print(f"Failed to place exit buy order for {symbol}: {response}")
        except Exception as e:
            print(f"Error managing position for {symbol}: {e}")
            continue

def calculate_total_pl():
    global total_realized_pl, levels
    unrealized = 0
    for symbol in stocks:
        if levels[symbol]['position'] == 'long' and levels[symbol]['latest_ltp'] is not None:
            unrealized += (levels[symbol]['latest_ltp'] - levels[symbol]['entry_price']) * levels[symbol]['quantity']
        elif levels[symbol]['position'] == 'short' and levels[symbol]['latest_ltp'] is not None:
            unrealized += (levels[symbol]['entry_price'] - levels[symbol]['latest_ltp']) * levels[symbol]['quantity']
    total_pl = total_realized_pl + unrealized
    print(f"Calculated total P/L: Realized={total_realized_pl}, Unrealized={unrealized}, Total={total_pl}")
    return total_pl

def square_off():
    print("Starting square-off process...")
    while True:
        current_time = time.localtime()
        print(f"Checking time for square-off: {current_time.tm_hour}:{current_time.tm_min}")
        
        if current_time.tm_hour >= 15 and current_time.tm_min >= 10:  # Updated to 3:10 PM
            for symbol in stocks:
                if levels[symbol]['position'] == 'long':
                    order_data = {
                        "symbol": symbol,
                        "qty": levels[symbol]['quantity'],
                        "type": 2,
                        "side": -1,
                        "productType": "INTRADAY",
                        "limitPrice": 0,
                        "stopPrice": 0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "stopLoss": 0,
                        "takeProfit": 0
                    }
                    try:
                        response = fyers.place_order(order_data)
                        if 'id' in response:
                            order_id = response['id']
                            print(f"Square-off sell order placed for {symbol} with quantity {levels[symbol]['quantity']}, Order ID: {order_id}")
                            avg_price = confirm_order(order_id)
                            if avg_price and levels[symbol]['latest_ltp'] is not None:
                                exit_price = avg_price
                                pl = (exit_price - levels[symbol]['entry_price']) * levels[symbol]['quantity']
                                global total_realized_pl
                                total_realized_pl += pl
                                print(f"Realized P/L for {symbol}: {pl}, Total Realized P/L: {total_realized_pl}")
                            levels[symbol]['position'] = None
                            levels[symbol]['entry_price'] = None
                            levels[symbol]['stop_loss'] = None
                            levels[symbol]['trailing_stop'] = None
                            levels[symbol]['order_id'] = None
                            levels[symbol]['done_trading'] = True
                        else:
                            print(f"Failed to place square-off sell order for {symbol}: {response}")
                    except Exception as e:
                        print(f"Error placing square-off sell order for {symbol}: {e}")
                elif levels[symbol]['position'] == 'short':
                    order_data = {
                        "symbol": symbol,
                        "qty": levels[symbol]['quantity'],
                        "type": 2,
                        "side": 1,
                        "productType": "INTRADAY",
                        "limitPrice": 0,
                        "stopPrice": 0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "stopLoss": 0,
                        "takeProfit": 0
                    }
                    try:
                        response = fyers.place_order(order_data)
                        if 'id' in response:
                            order_id = response['id']
                            print(f"Square-off buy order placed for {symbol} with quantity {levels[symbol]['quantity']}, Order ID: {order_id}")
                            avg_price = confirm_order(order_id)
                            if avg_price and levels[symbol]['latest_ltp'] is not None:
                                exit_price = avg_price
                                pl = (levels[symbol]['entry_price'] - exit_price) * levels[symbol]['quantity']
                                total_realized_pl += pl
                                print(f"Realized P/L for {symbol}: {pl}, Total Realized P/L: {total_realized_pl}")
                            levels[symbol]['position'] = None
                            levels[symbol]['entry_price'] = None
                            levels[symbol]['stop_loss'] = None
                            levels[symbol]['trailing_stop'] = None
                            levels[symbol]['order_id'] = None
                            levels[symbol]['done_trading'] = True
                        else:
                            print(f"Failed to place square-off buy order for {symbol}: {response}")
                    except Exception as e:
                        print(f"Error placing square-off buy order for {symbol}: {e}")
            print("Square-off complete.")
            print("Exiting square-off thread due to end of trading session.")
            break
        time.sleep(60)

# Start the square-off thread
print("Starting square-off thread...")
square_off_thread = threading.Thread(target=square_off)
square_off_thread.start()

# Main loop to manage trades
print("Starting main loop...")
try:
    while True:
        current_time = time.localtime()
        print(f"Current time: {current_time.tm_hour}:{current_time.tm_min}")
        # Check if within trading hours (9:15 AM to 3:10 PM)
        if (current_time.tm_hour > 9 or (current_time.tm_hour == 9 and current_time.tm_min >= 15)) and \
           (current_time.tm_hour < 15 or (current_time.tm_hour == 15 and current_time.tm_min < 10)):  # Updated to 3:10 PM
            manage_trades()
            time.sleep(1)
        if current_time.tm_hour >= 15 and current_time.tm_min >= 10:  # Updated to 3:10 PM
            print("Trading session complete. Exiting main loop.")
            break
        time.sleep(1)
except KeyboardInterrupt:
    print("Trading session interrupted by user.")
finally:
    print("Script stopped.")
    fyers_data_socket.unsubscribe(symbols=list(stock_quantities.keys()))
