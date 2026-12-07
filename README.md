
# FYERS TradeEngine

A Python-based automated trading system integrating the FYERS API to monitor live stock market data, identify previous-day high/low breakouts, and execute trades automatically.

## Overview

FYERS TradeEngine is an algorithmic trading automation project built using Python and the FYERS API.

The system retrieves historical market data, identifies previous trading day's high and low levels, monitors live prices through WebSocket connections, and executes trades when predefined breakout conditions are met.

## Features

- FYERS API integration for market data and order execution
- Previous trading day high/low breakout strategy
- Real-time market monitoring using WebSockets
- Automated market buy and sell orders
- Dynamic trailing stop-loss management
- Daily profit and loss tracking
- Configurable daily loss limit
- Automated position square-off
- Health monitoring endpoint
- Environment-based API credential management

## Technology Stack

- Python
- FYERS API v3
- REST API
- WebSockets
- JSON
- Threading
- HTTP Server
- Replit (original hosting environment)

## Project Structure

```text
FYERS-TradeEngine/
├── bot.py
├── keep_alive.py
├── config.json
├── requirements.txt
├── .gitignore
└── README.md
```

## Trading Strategy

The system follows a previous-day high/low breakout approach.

1. Retrieves the previous trading day's high and low prices.
2. Subscribes to live market data through FYERS WebSocket.
3. Monitors price movements against breakout levels.
4. Places buy orders when price breaks above the previous day's high.
5. Places sell orders when price breaks below the previous day's low.
6. Updates trailing stop-loss levels as the market moves.
7. Tracks realized and unrealized profit/loss.
8. Squares off open positions near the end of the trading session.

## Risk Management

- Configurable stock quantities
- Daily loss threshold
- Trailing stop-loss logic
- End-of-day position square-off

## Configuration

Stock symbols and quantities are configured through `config.json`.

FYERS API credentials and monitoring URLs are supplied through environment variables.

## Installation

Clone the repository:

```bash
git clone https://github.com/YOUR_USERNAME/FYERS-TradeEngine.git
cd FYERS-TradeEngine
```

Install dependencies:

```bash
pip install -r requirements.txt
```

Configure the required environment variables:

```text
CLIENT_ID=your_client_id
ACCESS_TOKEN=your_access_token
HEALTHCHECK_URL=your_healthcheck_url
```

## Disclaimer

This project is developed for educational and portfolio demonstration purposes.

Automated trading involves financial risk. The strategy is not guaranteed to generate profits. Review and test all trading logic in a safe environment before using real funds.

