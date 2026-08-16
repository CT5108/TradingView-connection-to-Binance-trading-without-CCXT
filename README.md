Ultra-Lightweight Async Binance Futures Trading Bot
An enterprise-grade, high-performance automated trading bot for Binance USDT-M Futures. Built natively with Python's asyncio and aiohttp to process Webhook signals from TradingView and execute complex position management strategies with minimal latency.
⚡ Key Highlight: Zero CCXT Dependency Architecture
Unlike typical algorithmic trading bots that depend heavily on monolithic frameworks like CCXT—which introduce heavy dependency chains, CPU overhead, and potential abstraction latency—this trading engine is 100% CCXT-Free.
Why Native Async aiohttp Beats CCXT for Production Execution:
Ultra-Low Latency Execution: Communicates directly with native Binance Futures REST APIs (/fapi/v1 and /fapi/v2) over persistent HTTP/2 aiohttp client sessions.
Zero Dependency Bloat: Eliminates megabytes of unused third-party exchange code. Only relies on Python standard libraries and lightweight HTTP components.
Optimized Async I/O Event Loop: Concurrent execution of signal queue consumption, real-time account PnL calculation, automated DCA averaging, and amplitude limit TP placement—all running seamlessly on a non-blocking asyncio event loop.
Native Precision Handling: Direct extraction of exchange precision rules (PRICE_FILTER, LOT_SIZE, MIN_NOTIONAL) guarantees zero precision conversion bugs.
🔥 Key Features
Smart Taker/Maker Execution Engine:
Automatically attempts post-only Maker limit orders (GTX) with configurable tick offsets to capture maker fee rebates.
Automatically falls back to Market orders if limit fills are not achieved within the configured timeout window, ensuring complete signal execution.
Global Account PnL Risk Manager:
Continuously calculates net unrealized account profit/loss considering real-time estimated trading fees.
Automatically closes all open positions and cancels open orders when account-wide stop-loss or take-profit targets are met.
Dynamic DCA / Position Averaging:
Monitors individual position drawdowns. Automatically scales into positions when float loss crosses configured threshold percentages.
Features intelligent cooldown timers and minimum notional order size protections.
Amplitude Limit Take-Profit Engine:
Dynamically places reduceOnly limit Take Profit orders when favorable price amplitude swing thresholds are hit.
Seamless TradingView Webhook Integration:
Embedded lightweight Webhook listener endpoint (/webhook) supporting JSON signal payloads from TradingView alerts.
Automatic conversion for standard TradingView symbol formats (e.g., stripping .P suffix from BTCUSDT.P).
One-Way Position Mode Native Support:
Built specifically for single-way position modes with robust direction-flipping logic (automatic position exit prior to opening reverse positions).
🚀 Quick Start
1. Prerequisites
Python 3.9+
A Binance Futures account with API key permissions enabled for Futures Trading.
2. Configuration Setup
Create or update config.json in the root directory:
code
JSON
{
  "api_key": "YOUR_BINANCE_API_KEY",
  "api_secret": "YOUR_BINANCE_API_SECRET",
  "webhook_passphrase": "your_secure_passphrase",
  "server_port": 5264,
  
  "global_pnl_management": {
    "enabled": true,
    "take_profit_threshold_usdc": 50.0,
    "stop_loss_threshold_usdc": 500.0,
    "fee_rate": 0.0004,
    "auto_close_on_trigger": true
  },
  
  "trade_params": {
    "fixed_usdc_amount": 100
  },
  
  "execution_params": {
    "max_maker_retries": 3,
    "maker_wait_ms": 500,
    "maker_price_offset_ticks": 1,
    "verification_retries": 6,
    "verification_interval_s": 0.5
  }
}
3. Run the Bot
Dependencies (aiohttp, flask, waitress) are automatically verified and installed upon startup:
code
Bash
python bn.py
📡 TradingView Webhook Signal Formats
Configure your TradingView Alert Webhook URL to point to your server IP:
http://YOUR_SERVER_IP:5264/webhook
Payload JSON Examples
Open Long Signal:
code
JSON
{
  "passphrase": "your_secure_passphrase",
  "symbol": "{{ticker}}",
  "command": "BUY"
}
Open Short Signal:
code
JSON
{
  "passphrase": "your_secure_passphrase",
  "symbol": "{{ticker}}",
  "command": "SELL"
}
Exit Long Signal:
code
JSON
{
  "passphrase": "your_secure_passphrase",
  "symbol": "{{ticker}}",
  "command": "EL"
}
Exit Short Signal:
code
JSON
{
  "passphrase": "your_secure_passphrase",
  "symbol": "{{ticker}}",
  "command": "ES"
}
📊 System Health Endpoint
Inspect live status, uptime, active orders, and PnL metrics via HTTP:
code
Bash
curl http://localhost:5264/status
⚠️ Disclaimer
This trading system is provided for educational and open-source purposes. Crypto trading involves substantial risk. Perform your own testing on testnets or with small capital before deploying large balance amounts.
