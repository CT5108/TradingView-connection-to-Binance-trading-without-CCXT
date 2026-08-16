# -*- coding: utf-8 -*-

# ==============================================================================
# 0. Automatic Dependency Management (Lightweight Native Async Architecture)
# ==============================================================================
import os
import sys
import subprocess

def auto_install_dependencies():
    dependencies = {
        'aiohttp': 'aiohttp',
        'flask': 'flask',
        'waitress': 'waitress'
    }
    for module_name, pip_name in dependencies.items():
        try:
            __import__(module_name)
        except ImportError:
            print(f"\n[System Notice] Missing core dependency: {module_name}")
            print(f"Automatically installing {pip_name}, please wait...\n")
            try:
                subprocess.check_call([sys.executable, "-m", "pip", "install", pip_name])
                print(f"✅ {pip_name} installed successfully!\n")
            except Exception as e:
                print(f"❌ Auto-installation failed. Please manually run: pip install {pip_name}")
                sys.exit(1)

auto_install_dependencies()

import logging
import json
import asyncio
from flask import Flask, request, jsonify
from typing import Dict, Any, Optional, Tuple, Set
import threading
import time

import aiohttp
import hmac
import hashlib
import urllib.parse

# ==============================================================================
# 1. Native Binance Async Futures API Client (Fully CCXT-Free Architecture)
# ==============================================================================
class BinanceAsyncClient:
    def __init__(self, api_key: str, api_secret: str):
        self.api_key = api_key
        self.api_secret = api_secret
        self.base_url = "https://fapi.binance.com"
        self.session = None
        self.markets = {}
        self.options = {'is_hedge_mode': False}

    async def _init_session(self):
        if not self.session or self.session.closed:
            self.session = aiohttp.ClientSession(headers={'X-MBX-APIKEY': self.api_key})

    async def close(self):
        if self.session and not self.session.closed:
            await self.session.close()

    async def request(self, method: str, path: str, params: dict = None, signed: bool = False):
        await self._init_session()
        params = params or {}
        params = {k: v for k, v in params.items() if v is not None}

        if signed:
            params['timestamp'] = int(time.time() * 1000)
            params['recvWindow'] = 10000

        query_string = urllib.parse.urlencode(params)
        
        if signed:
            signature = hmac.new(
                self.api_secret.encode('utf-8'),
                query_string.encode('utf-8'),
                hashlib.sha256
            ).hexdigest()
            query_string += f"&signature={signature}"

        url = f"{self.base_url}{path}?{query_string}" if query_string else f"{self.base_url}{path}"
        
        try:
            async with self.session.request(method, url) as response:
                data = await response.json()
                if response.status != 200:
                    code = data.get('code', 0)
                    msg = data.get('msg', 'Unknown Error')
                    raise Exception(f"APIError [{code}]: {msg}")
                return data
        except aiohttp.ClientError as e:
            raise Exception(f"NetworkError: {e}")

    async def load_markets(self):
        data = await self.request("GET", "/fapi/v1/exchangeInfo")
        for symbol_info in data['symbols']:
            sym = symbol_info['symbol']
            filters = {f['filterType']: f for f in symbol_info['filters']}
            self.markets[sym] = {
                'symbol': sym,
                'pricePrecision': symbol_info['pricePrecision'],
                'quantityPrecision': symbol_info['quantityPrecision'],
                'tickSize': float(filters.get('PRICE_FILTER', {}).get('tickSize', 0)),
                'stepSize': float(filters.get('LOT_SIZE', {}).get('stepSize', 0)),
                'minNotional': float(filters.get('MIN_NOTIONAL', {}).get('notional', 0))
            }
        return self.markets

    def price_to_precision(self, symbol: str, price: float) -> str:
        prec = self.markets.get(symbol, {}).get('pricePrecision', 2)
        return f"{float(price):.{prec}f}"

    def amount_to_precision(self, symbol: str, amount: float) -> str:
        prec = self.markets.get(symbol, {}).get('quantityPrecision', 3)
        return f"{float(amount):.{prec}f}"

    async def fetch_ticker(self, symbol: str):
        data = await self.request("GET", "/fapi/v1/ticker/price", {'symbol': symbol})
        return {'last': float(data['price'])}

    async def fetch_l2_order_book(self, symbol: str, limit: int = 5):
        data = await self.request("GET", "/fapi/v1/depth", {'symbol': symbol, 'limit': limit})
        asks = [[float(p), float(q)] for p, q in data['asks']]
        bids = [[float(p), float(q)] for p, q in data['bids']]
        return {'asks': asks, 'bids': bids}

    async def create_limit_order(self, symbol: str, side: str, amount: float, price: float, params=None):
        p = {
            'symbol': symbol,
            'side': side.upper(),
            'type': 'LIMIT',
            'quantity': self.amount_to_precision(symbol, amount),
            'price': self.price_to_precision(symbol, price),
            'timeInForce': 'GTC'
        }
        if params: p.update(params)
        res = await self.request("POST", "/fapi/v1/order", p, signed=True)
        res['id'] = str(res['orderId'])
        return res

    async def create_market_order(self, symbol: str, side: str, amount: float, params=None):
        p = {
            'symbol': symbol,
            'side': side.upper(),
            'type': 'MARKET',
            'quantity': self.amount_to_precision(symbol, amount)
        }
        if params: p.update(params)
        res = await self.request("POST", "/fapi/v1/order", p, signed=True)
        res['id'] = str(res['orderId'])
        return res

    async def fetch_order(self, order_id, symbol: str):
        data = await self.request("GET", "/fapi/v1/order", {'symbol': symbol, 'orderId': order_id}, signed=True)
        status_map = {'NEW': 'open', 'PARTIALLY_FILLED': 'open', 'FILLED': 'closed', 'CANCELED': 'canceled', 'REJECTED': 'rejected', 'EXPIRED': 'canceled'}
        data['status'] = status_map.get(data['status'], data['status'])
        data['average'] = float(data['avgPrice']) if float(data['avgPrice']) > 0 else None
        data['id'] = str(data['orderId'])
        return data

    async def cancel_order(self, order_id, symbol: str):
        return await self.request("DELETE", "/fapi/v1/order", {'symbol': symbol, 'orderId': order_id}, signed=True)

    async def cancel_all_orders(self, symbol: str):
        return await self.request("DELETE", "/fapi/v1/allOpenOrders", {'symbol': symbol}, signed=True)

    async def fetch_open_orders(self):
        data = await self.request("GET", "/fapi/v1/openOrders", signed=True)
        for d in data: d['id'] = str(d['orderId'])
        return data

    async def fetch_positions(self, symbols=None):
        data = await self.request("GET", "/fapi/v2/positionRisk", signed=True)
        positions = []
        for item in data:
            if symbols and item['symbol'] not in symbols: continue
            amt = float(item['positionAmt'])
            pos_side = item['positionSide'].lower() if item['positionSide'] != 'BOTH' else ('long' if amt > 0 else 'short' if amt < 0 else '')
            if not pos_side and amt == 0: pos_side = 'long' 
            positions.append({
                'info': item,
                'symbol': item['symbol'],
                'side': pos_side,
                'contracts': abs(amt),
                'entryPrice': float(item['entryPrice']),
                'notional': abs(float(item.get('notional', 0) or amt * float(item['entryPrice'])))
            })
        return positions

    async def fetch_balance(self):
        data = await self.request("GET", "/fapi/v2/account", signed=True)
        return {
            'info': {
                'totalUnrealizedProfit': data.get('totalUnrealizedProfit', 0),
                'totalWalletBalance': data.get('totalWalletBalance', 0),
                'totalMarginBalance': data.get('totalMarginBalance', 0)
            }
        }

    async def set_position_mode(self, hedged: bool):
        try:
            await self.request("POST", "/fapi/v1/positionSide/dual", {'dualSidePosition': 'true' if hedged else 'false'}, signed=True)
        except Exception as e:
            if "No need to change" not in str(e): raise e

    async def fetch_position_mode(self):
        data = await self.request("GET", "/fapi/v1/positionSide/dual", signed=True)
        return {'hedged': data['dualSidePosition']}

    def market(self, symbol: str):
        return self.markets.get(symbol, {})

# ==============================================================================
# 2. Global State & Logging Setup
# ==============================================================================
CONFIG: Dict[str, Any] = {}
EXCHANGE: BinanceAsyncClient = None
TRADE_QUEUE = asyncio.Queue()
ASYNC_LOOP = None
FLASK_APP = Flask(__name__)

GLOBAL_TRADE_LOCK = asyncio.Lock()
PRINT_LOCK = threading.Lock()
LAST_STATUS_LINE = ""

START_TIME = time.time()
LAST_ERROR_MESSAGE = "None"

AVERAGING_COOLDOWNS: Dict[Tuple[str, str], float] = {}
AMPLITUDE_TP_ORDERS: Dict[Tuple[str, str], str] = {}
UNTRADEABLE_SYMBOLS: Set[str] = set()

class StatusAwareStreamHandler(logging.StreamHandler):
    def emit(self, record: logging.LogRecord):
        global LAST_STATUS_LINE, LAST_ERROR_MESSAGE
        with PRINT_LOCK:
            if record.levelno >= logging.ERROR:
                LAST_ERROR_MESSAGE = record.getMessage()

            if LAST_STATUS_LINE:
                self.stream.write('\r\033[K')
            
            super().emit(record)
            
            if LAST_STATUS_LINE:
                self.stream.write(LAST_STATUS_LINE)
            
            self.stream.flush()

def setup_logging():
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    
    console_handler = StatusAwareStreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    
    log_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'trader_log.txt')
    file_handler = logging.FileHandler(log_file_path, 'a', 'utf-8')
    file_handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    if root_logger.hasHandlers():
        root_logger.handlers.clear()
    
    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)

    logging.getLogger('werkzeug').setLevel(logging.ERROR)

def load_config(config_path: str) -> Dict[str, Any]:
    if not os.path.exists(config_path):
        sys.exit(f"Error: Config file not found: {config_path}")
    try:
        with open(config_path, 'r', encoding='utf-8-sig') as f:
            content = ''.join(line for line in f if not line.strip().startswith('//') and not line.strip().startswith('_comment'))
            return json.loads(content)
    except Exception as e:
        sys.exit(f"Error loading config file '{config_path}': {e}")

# ==============================================================================
# 3. Core Trading & Execution Logic
# ==============================================================================
def format_quantity(symbol: str, quantity: float) -> float:
    try:
        return float(EXCHANGE.amount_to_precision(symbol, quantity))
    except Exception:
        return quantity

async def get_current_price(symbol: str) -> Optional[float]:
    try:
        ticker = await EXCHANGE.fetch_ticker(symbol)
        return ticker.get('last')
    except Exception as e:
        logging.error(f"Failed to fetch ticker price for {symbol}: {e}")
        return None

async def execute_smart_order(
    symbol: str, side: str, amount: float, position_side: str,
    reduce_only: bool = False
) -> Optional[Dict[str, float]]:
    exec_params = CONFIG.get('execution_params', {})
    max_retries = exec_params.get('max_maker_retries', 10)
    maker_wait_ms = exec_params.get('maker_wait_ms', 1000)
    offset_ticks = exec_params.get('maker_price_offset_ticks', 1)
    
    verification_retries = exec_params.get('verification_retries', 5)
    verification_interval_s = exec_params.get('verification_interval_s', 0.5)

    formatted_amount = format_quantity(symbol, amount)
    if formatted_amount <= 0:
        logging.warning(f"SmartOrder: {symbol} formatted quantity is 0, canceling.")
        return None
    
    order_params = {}
    is_hedge_mode = EXCHANGE.options.get('is_hedge_mode', False)
    if is_hedge_mode:
        order_params['positionSide'] = position_side.upper()
    
    if reduce_only:
        if not is_hedge_mode:
            order_params['reduceOnly'] = "true"

    log_prefix = f"SmartOrder({'CLOSE' if reduce_only else 'OPEN/ADD'}) {symbol} {side.upper()} {formatted_amount}"

    for i in range(max_retries):
        logging.info(f"[{log_prefix}] Limit Maker attempt {i + 1}/{max_retries}...")
        try:
            orderbook = await EXCHANGE.fetch_l2_order_book(symbol, limit=5)
            price_tick = float(EXCHANGE.market(symbol).get('tickSize', 0))

            if side == 'buy':
                best_price = orderbook['asks'][0][0]
                price = best_price - (price_tick * offset_ticks) if price_tick > 0 else best_price
            else:
                best_price = orderbook['bids'][0][0]
                price = best_price + (price_tick * offset_ticks) if price_tick > 0 else best_price
            
            price = EXCHANGE.price_to_precision(symbol, price)
            
            limit_order_params = {**order_params, 'timeInForce': 'GTX'} 
            logging.info(f"  > Submitting GTX limit order at price {price}, params: {limit_order_params}")
            
            order = await EXCHANGE.create_limit_order(symbol, side, formatted_amount, float(price), limit_order_params)
            await asyncio.sleep(maker_wait_ms / 1000.0)
            
            await asyncio.sleep(0.1) 
            fetched_order = await EXCHANGE.fetch_order(order['id'], symbol)

            if fetched_order['status'] == 'closed':
                avg_price = fetched_order.get('average') or price
                logging.info(f"✅ [SmartOrder Success] Maker order filled on attempt {i+1}! Avg Price: {avg_price}")
                return await _verify_position_update(symbol, position_side, verification_retries, verification_interval_s, reduce_only)
            else:
                logging.warning(f"  > Maker order not filled within {maker_wait_ms}ms, canceling and retrying...")
                await EXCHANGE.cancel_order(order['id'], symbol)

        except Exception as e:
            err_msg = str(e)
            if "Margin is insufficient" in err_msg or "-2019" in err_msg:
                logging.error(f"  > Attempt {i+1} caught [Insufficient Margin] error: {e}")
                logging.error("  > Further retries aborted due to insufficient margin. Falling back to market order attempt.")
                break
            elif "Order would immediately match" in err_msg or "immediately" in err_msg.lower() or "-2010" in err_msg:
                logging.warning(f"  > Attempt {i+1} failed: GTX order would take liquidity. Retrying in 0.2s...")
                await asyncio.sleep(0.2)
            elif "Unknown order" in err_msg or "-2011" in err_msg:
                logging.warning(f"  > Attempt {i+1} encountered 'Unknown Order', verifying position...")
                verification_result = await _verify_position_update(symbol, position_side, 1, 0, reduce_only)
                if verification_result:
                    return verification_result
            else:
                logging.error(f"  > Attempt {i+1} encountered unknown error: {e}")
                await asyncio.sleep(0.5)
    
    if max_retries > 0:
        logging.warning(f"[{log_prefix}] {max_retries} Maker attempts exhausted. Converting to Market order for execution!")
    else:
        logging.info(f"[{log_prefix}] Direct market order mode configured (max_maker_retries=0). Submitting Market order.")
        
    try:
        logging.info(f"  > Submitting Market Order, params: {order_params}")
        market_order = await EXCHANGE.create_market_order(symbol, side, formatted_amount, params=order_params)
        logging.info("✅ [SmartOrder Success] Market order submitted successfully!")
        return await _verify_position_update(symbol, position_side, verification_retries, verification_interval_s, reduce_only)
    except Exception as e:
        logging.error(f"❌ [SmartOrder Failure] Market order failed for {symbol}: {e}", exc_info=True)
        return None

async def close_all_positions_and_orders():
    async with GLOBAL_TRADE_LOCK:
        logging.info("Global close-all procedure initiated...")
        try:
            open_orders = await EXCHANGE.fetch_open_orders()
            symbols_with_orders = {o['symbol'] for o in open_orders}
            if symbols_with_orders:
                logging.info(f"Canceling open orders on symbols: {', '.join(symbols_with_orders)}")
                for symbol in symbols_with_orders:
                    try:
                        await EXCHANGE.cancel_all_orders(symbol)
                    except Exception as e:
                        logging.error(f"Error canceling orders on {symbol}: {e}")
                logging.info("✅ All cancel requests sent.")
        except Exception as e:
            logging.error(f"Critical error during order cancellation: {e}", exc_info=True)
        
        try:
            all_positions = await EXCHANGE.fetch_positions()
            active_positions = [p for p in all_positions if float(p.get('contracts', 0.0)) != 0]
        except Exception as e:
            logging.error(f"Failed to fetch positions before close-all: {e}. Aborting close procedure.")
            return

        if not active_positions:
            logging.info("No active positions to close.")
        else:
            logging.info(f"Detected {len(active_positions)} active position(s). Executing smart close...")
            
            close_tasks = []
            for pos in active_positions:
                pos_symbol = pos['info']['symbol']
                contracts = abs(float(pos.get('contracts', 0.0)))
                
                is_hedge_mode = EXCHANGE.options.get('is_hedge_mode', False)
                if is_hedge_mode:
                    position_side_str = pos.get('side', '').lower()
                else: 
                    position_side_str = "long" if float(pos.get('info', {}).get('positionAmt', 0.0)) > 0 else "short"

                if not position_side_str:
                    logging.error(f"Could not determine position side for {pos_symbol}, skipping.")
                    continue
                
                is_long_pos = position_side_str == 'long'
                close_side = 'sell' if is_long_pos else 'buy'
                
                logging.info(f"--- Creating close task for {pos_symbol} {position_side_str.upper()} ---")
                
                task = asyncio.create_task(execute_smart_order(
                    symbol=pos_symbol,
                    side=close_side,
                    amount=contracts,
                    position_side=position_side_str,
                    reduce_only=True
                ))
                close_tasks.append(task)
            
            await asyncio.gather(*close_tasks)
            logging.info("All smart close instructions dispatched.")
        
        await asyncio.sleep(10)
        logging.info("Global close-all completed. PnL monitoring active.")

async def _verify_position_update(symbol, position_side, retries, interval, reduce_only):
    log_msg = f"Expected contracts: {'0' if reduce_only else '> 0'}"
    logging.info(f"  > Verifying position state update... ({log_msg})")
    is_hedge_mode = EXCHANGE.options.get('is_hedge_mode', False)

    for i in range(retries):
        try:
            positions = await EXCHANGE.fetch_positions([symbol])
            pos = None
            if is_hedge_mode:
                pos = next((p for p in positions if p.get('info', {}).get('symbol') == symbol and p.get('side', '').lower() == position_side.lower()), None)
            else:
                pos = next((p for p in positions if p.get('info', {}).get('symbol') == symbol), None)
            
            current_contracts = float(pos.get('contracts', 0.0)) if pos else 0.0
            condition_met = (abs(current_contracts) == 0 and reduce_only) or \
                            (not reduce_only and abs(current_contracts) > 0)
                            
            if condition_met:
                entry_price = float(pos.get('entryPrice', 0.0)) if pos else 0.0
                logging.info(f"  > ✅ Position verified! Current contracts: {current_contracts:.4f}, Entry price: {entry_price}")
                return {'price': entry_price, 'contracts': current_contracts}
        except Exception as e:
            logging.warning(f"  > Verification error: {e}")
        await asyncio.sleep(interval)
    logging.error(f"❌ [Verification Failed] Position failed to update within {retries * interval:.1f}s. Please check exchange!")
    return None

async def webhook_trade_executor():
    logging.info("Trade Executor online (One-Way Position Mode), listening for signals...")
    while True:
        task = await TRADE_QUEUE.get()

        cleaned_symbol_for_check = task.get('symbol')
        if cleaned_symbol_for_check in UNTRADEABLE_SYMBOLS:
            logging.warning(f"[Trade Skipped] {cleaned_symbol_for_check} ignored as trade value is below min order size.")
            TRADE_QUEUE.task_done()
            continue
        
        async with GLOBAL_TRADE_LOCK:
            logging.info(f"================== New Signal Processing: {task} ==================")
            try:
                symbol, command = task['symbol'], task['command']
                trade_params = CONFIG.get('trade_params', {})
                fixed_usdc_amount = trade_params.get('fixed_usdc_amount')
                if not fixed_usdc_amount or fixed_usdc_amount <= 0:
                    logging.error("Execution failed: 'fixed_usdc_amount' not valid in config.json.")
                    TRADE_QUEUE.task_done()
                    continue
                
                is_hedge_mode = EXCHANGE.options.get('is_hedge_mode', False)
                command_upper = command.upper()
                is_close_only_command = False
                desired_side = None
                
                # Signal Parsing (Supports English standard codes & common Chinese webhook signals)
                if command_upper in ["EL", "EXITLONG", "LX", "CLOSELONG", "CLOSE_LONG", "平多"]:
                    desired_side = 'long' 
                    is_close_only_command = True
                elif command_upper in ["ES", "EXITSHORT", "SX", "CLOSESHORT", "CLOSE_SHORT", "平空"]:
                    desired_side = 'short' 
                    is_close_only_command = True
                elif command_upper in ["CLOSE", "EXIT", "平仓"]:
                    desired_side = 'any' 
                    is_close_only_command = True
                elif command_upper in ["L", "BUY", "LONG", "开多", "做多"]:
                    desired_side = 'long'
                elif command_upper in ["S", "SELL", "SHORT", "开空", "做空"]:
                    desired_side = 'short'
                else:
                    logging.error(f"Unknown command received '{command}', task canceled.")
                    TRADE_QUEUE.task_done()
                    continue
                
                # One-Way Mode Execution Logic
                if not is_hedge_mode:
                    positions = await EXCHANGE.fetch_positions([symbol])
                    pos = next((p for p in positions if p.get('info', {}).get('symbol') == symbol and float(p.get('info', {}).get('positionAmt', 0.0)) != 0), None)
                    
                    if pos:
                        existing_side = 'long' if float(pos.get('info', {}).get('positionAmt', 0.0)) > 0 else 'short'
                        contracts_to_close = abs(float(pos.get('contracts', 0.0)))
                        close_side = 'sell' if existing_side == 'long' else 'buy'

                        if is_close_only_command:
                            if desired_side == 'any' or existing_side == desired_side:
                                logging.info(f"[Close Signal] Received '{command_upper}'. Closing {symbol} {existing_side.upper()} position.")
                                close_result = await execute_smart_order(
                                    symbol=symbol,
                                    side=close_side,
                                    amount=contracts_to_close,
                                    position_side=existing_side,
                                    reduce_only=True
                                )
                                if close_result:
                                    logging.info(f"✅ [Close Success] {symbol} position closed.")
                                else:
                                    logging.error(f"❌ [Close Failed] Could not close {symbol} position.")
                            else:
                                logging.warning(f"[Ignored] Received '{command_upper}' for {desired_side.upper()}, but active position is {existing_side.upper()}.")
                            
                            TRADE_QUEUE.task_done()
                            continue 
                            
                        elif existing_side != desired_side:
                            logging.warning(f"[Flip Signal] Reverse signal for {symbol}. Active: {existing_side.upper()} -> Target: {desired_side.upper()}.")
                            logging.info("--- Executing Close Before Open ---")
                            
                            close_result = await execute_smart_order(
                                symbol=symbol,
                                side=close_side,
                                amount=contracts_to_close,
                                position_side=existing_side,
                                reduce_only=True
                            )
                            
                            if close_result:
                                logging.info(f"✅ [Flip Step 1 Success] Existing position closed. Proceeding to open new position.")
                                await asyncio.sleep(1) 
                            else:
                                logging.error(f"❌ [Flip Step 1 Failed] Failed to close active position. Aborting reverse open for safety.")
                                TRADE_QUEUE.task_done()
                                continue 
                    else:
                        if is_close_only_command:
                            logging.info(f"[Close Ignored] Received '{command_upper}', but {symbol} has no open position.")
                            TRADE_QUEUE.task_done()
                            continue

                await EXCHANGE.cancel_all_orders(symbol)
                
                current_price = await get_current_price(symbol)
                if not current_price:
                    logging.error(f"Unable to fetch market price for {symbol}, task canceled.")
                    TRADE_QUEUE.task_done()
                    continue
                
                contracts_to_open = fixed_usdc_amount / current_price
                open_side = 'buy' if desired_side == 'long' else 'sell'
                
                logging.info(f"[Open Order - {symbol}] Direction: {desired_side}, Target Size: {contracts_to_open:.4f}")
                await execute_smart_order(
                    symbol=symbol, side=open_side, amount=contracts_to_open, 
                    position_side=desired_side,
                    reduce_only=False
                )
            except Exception as e:
                logging.error(f"Error processing trade task: {e}", exc_info=True)
            finally:
                logging.info(f"================== Task Finished ==================")
                TRADE_QUEUE.task_done()

async def pnl_monitor_task():
    global LAST_STATUS_LINE
    pnl_config = CONFIG.get('global_pnl_management', {})
    if not pnl_config.get('enabled'):
        logging.info("Global PnL Monitor disabled.")
        return
    logging.info("Global PnL Monitor started.")

    profit_target = pnl_config.get('take_profit_threshold_usdc')
    loss_target = pnl_config.get('stop_loss_threshold_usdc')
    auto_close = pnl_config.get('auto_close_on_trigger', False)
    fee_rate = pnl_config.get('fee_rate', 0.0)
    
    if fee_rate <= 0:
        logging.warning("fee_rate is 0 or unconfigured. Net PnL will equal Gross PnL.")

    while True:
        await asyncio.sleep(5)
        try:
            balance_info = await EXCHANGE.fetch_balance()
            gross_unrealized_pnl = float(balance_info['info'].get('totalUnrealizedProfit', 0.0))
            wallet_balance = float(balance_info['info'].get('totalWalletBalance', 0.0))
            total_equity = float(balance_info['info'].get('totalMarginBalance', 0.0))
            
            total_estimated_fees = 0.0
            
            if fee_rate > 0:
                positions = await EXCHANGE.fetch_positions()
                active_positions = [p for p in positions if float(p.get('contracts', 0.0)) != 0]
                
                for pos in active_positions:
                    contracts = abs(float(pos.get('contracts', 0.0)))
                    entry_price = float(pos.get('entryPrice', 0.0))
                    notional_value = abs(float(pos.get('notional', 0.0)))
                    
                    if notional_value == 0 and entry_price > 0:
                        current_price = await get_current_price(pos['symbol']) or entry_price
                        notional_value = contracts * current_price

                    position_value_open = contracts * entry_price
                    round_trip_fee = (position_value_open + notional_value) * fee_rate
                    total_estimated_fees += round_trip_fee
            
            net_unrealized_pnl = gross_unrealized_pnl - total_estimated_fees
            
            status_line = (
                f"Total Equity: {total_equity:.3f} | "
                f"Wallet: {wallet_balance:.3f} | "
                f"Gross PnL: {gross_unrealized_pnl:+.3f} | "
                f"Est Fees: -{total_estimated_fees:.3f} | "
                f"Net PnL: {net_unrealized_pnl:+.3f} USDT"
            )
            
            with PRINT_LOCK:
                erase_and_write = '\r\033[K' + status_line
                sys.stdout.write(erase_and_write)
                sys.stdout.flush()
                LAST_STATUS_LINE = status_line

            triggered, reason = False, ""
            if profit_target is not None and net_unrealized_pnl >= profit_target:
                triggered, reason = True, f"Net PnL reached profit target (>= {profit_target} USDT)"
            elif loss_target is not None and net_unrealized_pnl <= -abs(loss_target):
                triggered, reason = True, f"Net PnL reached stop-loss limit (<= -{abs(loss_target)} USDT)"

            if triggered:
                logging.warning(f"\n[Global Trigger Hit] {reason}")
                if auto_close:
                    await close_all_positions_and_orders()
                else:
                    logging.warning("Global threshold reached, but auto_close_on_trigger is false. Please handle manually.")
                    logging.info("Pausing PnL Monitor alert for 1 hour...")
                    await asyncio.sleep(3600)
        except Exception as e:
            logging.error(f"PnL Monitor Error: {e}", exc_info=True)
            await asyncio.sleep(10)

# ==============================================================================
# 4. Automated Position Averaging (DCA Engine)
# ==============================================================================
async def position_averaging_monitor_task():
    global AVERAGING_COOLDOWNS
    avg_config = CONFIG.get('position_averaging', {})
    if not avg_config.get('enabled'):
        logging.info("Position Averaging module disabled.")
        return
        
    logging.info("Position Averaging Monitor started.")
    
    threshold = avg_config.get('loss_threshold_percent', 2.0)
    add_percent = avg_config.get('add_position_percent', 50.0)
    interval = avg_config.get('monitoring_interval_seconds', 15)
    cooldown_seconds = avg_config.get('cooldown_minutes', 60) * 60
    averaging_floor_usdc = avg_config.get('averaging_floor_usdc', 6.0)

    while True:
        await asyncio.sleep(interval)
        try:
            async with GLOBAL_TRADE_LOCK:
                positions = await EXCHANGE.fetch_positions()
                active_positions = [p for p in positions if float(p.get('contracts', 0.0)) != 0]

                if not active_positions:
                    continue

                for pos in active_positions:
                    symbol = pos['info']['symbol']
                    if symbol in UNTRADEABLE_SYMBOLS:
                        continue
                        
                    entry_price = float(pos.get('entryPrice', 0.0))
                    notional = float(pos.get('notional', 0.0))
                    
                    if entry_price == 0 or notional == 0:
                        continue
                    
                    is_hedge_mode = EXCHANGE.options.get('is_hedge_mode', False)
                    if is_hedge_mode:
                        position_side = pos.get('side', '').lower()
                    else: 
                        position_side = "long" if float(pos.get('info', {}).get('positionAmt', 0.0)) > 0 else "short"

                    if not position_side:
                        continue
                    
                    cooldown_key = (symbol, position_side)
                    last_avg_time = AVERAGING_COOLDOWNS.get(cooldown_key)
                    if last_avg_time and (time.time() - last_avg_time) < cooldown_seconds:
                        continue

                    current_price = await get_current_price(symbol)
                    if not current_price:
                        continue
                    
                    price_diff_percent = 0.0
                    is_loss_condition_met = False

                    if position_side == 'long' and current_price < entry_price:
                        price_diff_percent = (entry_price - current_price) / entry_price * 100
                        if price_diff_percent >= threshold:
                            is_loss_condition_met = True
                    
                    elif position_side == 'short' and current_price > entry_price:
                        price_diff_percent = (current_price - entry_price) / entry_price * 100
                        if price_diff_percent >= threshold:
                            is_loss_condition_met = True

                    if is_loss_condition_met:
                        logging.warning(f"\n[Averaging Triggered] {symbol} {position_side.upper()} position loss at {price_diff_percent:.2f}% (Threshold: {threshold}%).")
                        
                        amount_to_add_usdc = abs(notional) * (add_percent / 100.0)
                        min_notional = EXCHANGE.market(symbol).get('minNotional', 5.0) + 0.1
                        
                        final_amount_to_add_usdc = amount_to_add_usdc

                        if final_amount_to_add_usdc < min_notional:
                            target_amount = averaging_floor_usdc
                            if target_amount < min_notional:
                                target_amount = min_notional
                            final_amount_to_add_usdc = target_amount
                        
                        contracts_to_add = final_amount_to_add_usdc / current_price
                        add_side = 'buy' if position_side == 'long' else 'sell'
                        
                        result = await execute_smart_order(
                            symbol=symbol,
                            side=add_side,
                            amount=contracts_to_add,
                            position_side=position_side,
                            reduce_only=False
                        )
                        
                        if result:
                            logging.info(f"✅ [Averaging Executed] {symbol} {position_side.upper()} position increased.")
                            AVERAGING_COOLDOWNS[cooldown_key] = time.time()
                        break

        except Exception as e:
            logging.error(f"Position Averaging Monitor error: {e}", exc_info=False)
            await asyncio.sleep(30)

# ==============================================================================
# 5. Amplitude Limit Take-Profit Engine
# ==============================================================================
async def amplitude_tp_monitor_task():
    global AMPLITUDE_TP_ORDERS
    tp_config = CONFIG.get('amplitude_take_profit', {})
    if not tp_config.get('enabled'):
        logging.info("Amplitude Take-Profit module disabled.")
        return
        
    logging.info("Amplitude Take-Profit Monitor started.")
    
    trigger_percent = tp_config.get('swing_trigger_percent', 0.2)
    interval = tp_config.get('monitoring_interval_seconds', 10)
    is_hedge_mode = EXCHANGE.options.get('is_hedge_mode', False)

    while True:
        await asyncio.sleep(interval)
        try:
            async with GLOBAL_TRADE_LOCK:
                positions = await EXCHANGE.fetch_positions()
                active_positions = [p for p in positions if float(p.get('contracts', 0.0)) != 0]
                active_pos_keys = set()

                for pos in active_positions:
                    symbol = pos['info']['symbol']
                    entry_price = float(pos.get('entryPrice', 0.0))
                    contracts = abs(float(pos.get('contracts', 0.0)))
                    
                    if entry_price == 0 or contracts == 0:
                        continue

                    if is_hedge_mode:
                        position_side = pos.get('side', '').lower()
                    else: 
                        position_side = "long" if float(pos.get('info', {}).get('positionAmt', 0.0)) > 0 else "short"

                    if not position_side:
                        continue
                    
                    pos_key = (symbol, position_side)
                    active_pos_keys.add(pos_key)

                    if pos_key in AMPLITUDE_TP_ORDERS:
                        continue

                    current_price = await get_current_price(symbol)
                    if not current_price:
                        continue
                    
                    price_swing_percent = 0.0
                    should_place_tp = False
                    tp_price = 0.0
                    
                    if position_side == 'long' and current_price > entry_price:
                        price_swing_percent = (current_price - entry_price) / entry_price * 100
                        if price_swing_percent >= trigger_percent:
                            should_place_tp = True
                            tp_price = entry_price * (1 + trigger_percent / 100)
                    elif position_side == 'short' and current_price < entry_price:
                        price_swing_percent = (entry_price - current_price) / entry_price * 100
                        if price_swing_percent >= trigger_percent:
                            should_place_tp = True
                            tp_price = entry_price * (1 - trigger_percent / 100)

                    if should_place_tp:
                        tp_price_formatted = EXCHANGE.price_to_precision(symbol, tp_price)
                        tp_side = 'sell' if position_side == 'long' else 'buy'
                        
                        params = {}
                        if is_hedge_mode:
                            params['positionSide'] = position_side.upper()
                        else:
                            params['reduceOnly'] = "true"

                        try:
                            await EXCHANGE.cancel_all_orders(symbol)
                            tp_order = await EXCHANGE.create_limit_order(
                                symbol, tp_side, contracts, float(tp_price_formatted), params
                            )
                            AMPLITUDE_TP_ORDERS[pos_key] = tp_order['id']
                            logging.info(f"✅ [Take-Profit Placed] Limit order set for {symbol} {position_side.upper()}, Order ID: {tp_order['id']}")
                        except Exception as e:
                            logging.error(f"❌ [Take-Profit Failed] Error placing TP order for {symbol}: {e}")

                stale_keys = [key for key in AMPLITUDE_TP_ORDERS if key not in active_pos_keys]
                for key in stale_keys:
                    symbol, side = key
                    order_id = AMPLITUDE_TP_ORDERS.pop(key, None)
                    if order_id:
                        try:
                            await EXCHANGE.cancel_order(order_id, symbol)
                        except Exception as e:
                            if "Unknown order" in str(e) or "-2011" in str(e):
                                logging.info(f"  > Order {order_id} no longer exists, skipping cancellation.")
                            else:
                                logging.warning(f"  > Error cleaning stale TP order {order_id}: {e}")
            
        except Exception as e:
            logging.error(f"Amplitude TP Monitor error: {e}", exc_info=True)
            await asyncio.sleep(30)

# ==============================================================================
# 6. Webhook Server & Application Entry Point
# ==============================================================================
async def filter_untradeable_symbols_by_notional():
    global UNTRADEABLE_SYMBOLS
    logging.info("--- Filtering untradeable symbols by MIN_NOTIONAL requirements ---")
    
    trade_params = CONFIG.get('trade_params', {})
    fixed_usdc_amount = trade_params.get('fixed_usdc_amount')
    
    if not fixed_usdc_amount or fixed_usdc_amount <= 0:
        logging.warning("No valid 'fixed_usdc_amount' found in config. Skipping MIN_NOTIONAL filter.")
        return

    logging.info(f"Configured order amount: {fixed_usdc_amount} USDT. Filtering symbols requiring higher min notional...")

    untradeable_list = []
    for symbol, market in EXCHANGE.markets.items():
        min_notional_value = float(market.get('minNotional', 0.0))
        if fixed_usdc_amount < min_notional_value:
            clean_symbol = symbol.replace('.P', '').upper()
            untradeable_list.append(clean_symbol)

    if untradeable_list:
        UNTRADEABLE_SYMBOLS = set(untradeable_list)
        logging.warning(f"Detected {len(UNTRADEABLE_SYMBOLS)} symbols below min trade size. They will be ignored.")
    else:
        logging.info("All symbols meet min notional trade requirements.")

@FLASK_APP.route('/status', methods=['GET'])
def get_status():
    uptime_seconds = time.time() - START_TIME
    status_data = {
        "status": "running",
        "uptime": f"{int(uptime_seconds // 3600)}h {int((uptime_seconds % 3600) // 60)}m {int(uptime_seconds % 60)}s",
        "timestamp_utc": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        "trade_queue_size": TRADE_QUEUE.qsize(),
        "untradeable_symbols_count": len(UNTRADEABLE_SYMBOLS),
        "amplitude_tp_active_orders": len(AMPLITUDE_TP_ORDERS),
        "pnl_monitor_live_status": LAST_STATUS_LINE or "Initializing...",
        "last_error": LAST_ERROR_MESSAGE
    }
    return jsonify(status_data)

@FLASK_APP.route('/webhook', methods=['POST'])
def webhook_handler():
    try:
        data = request.json
        if not (data and 'passphrase' in data):
            logging.warning("Webhook received invalid payload: Missing data or passphrase.")
            return jsonify({"status": "error", "message": "Invalid data"}), 400
        if data['passphrase'] != CONFIG.get('webhook_passphrase'):
            logging.warning("Webhook authentication failed: Incorrect passphrase!")
            return jsonify({"status": "error", "message": "Unauthorized"}), 401
        
        original_symbol = data.get('symbol')
        command = str(data.get('command', '')).strip().upper()

        if not command and 'positionSide' in data and 'side' in data:
             pos_side = data.get('positionSide', '').upper()
             side = data.get('side', '').lower()
             if pos_side == 'LONG' and side == 'buy': command = 'L'
             elif pos_side == 'SHORT' and side == 'sell': command = 'S'
             elif pos_side == 'LONG' and side == 'sell': command = 'EL'
             elif pos_side == 'SHORT' and side == 'buy': command = 'ES'
        
        raw_json_str = json.dumps(data, ensure_ascii=False)
        if command in ['SELL', 'S', 'SHORT'] and ('平多' in raw_json_str or '"action": "close"' in raw_json_str.lower()):
            command = 'EL'
        elif command in ['BUY', 'L', 'LONG'] and ('平空' in raw_json_str or '"action": "close"' in raw_json_str.lower()):
            command = 'ES'

        if not all([command, original_symbol]):
            return jsonify({"status": "error", "message": "Invalid command or symbol"}), 400
            
        cleaned_symbol = original_symbol.replace('.P', '').upper()
        
        task_data = {"command": command, "symbol": cleaned_symbol}
        
        if ASYNC_LOOP:
            asyncio.run_coroutine_threadsafe(TRADE_QUEUE.put(task_data), ASYNC_LOOP)
            logging.info(f"Webhook signal queued: {task_data}")
        return jsonify({"status": "success", "message": "Task queued"}), 200
    except Exception as e:
        logging.error(f"Error handling Webhook request: {e}", exc_info=True)
        return jsonify({"status": "error", "message": "Internal server error"}), 500

def run_flask_app():
    port = CONFIG.get('server_port')
    if not port:
        logging.critical("Fatal Error: 'server_port' not configured in config.json.")
        os._exit(1)
    logging.info(f"Webhook server running at http://0.0.0.0:{port}/webhook")
    FLASK_APP.run(host='0.0.0.0', port=port, debug=False)

async def check_pre_existing_positions():
    logging.info("--- Checking pre-existing open positions ---")
    try:
        positions = await EXCHANGE.fetch_positions()
        active_positions = [p for p in positions if float(p.get('contracts', 0.0)) != 0]
        if not active_positions:
            logging.info("No active pre-existing positions found.")
        else:
            logging.warning(f"Found {len(active_positions)} active position(s). Enrolling into PnL and DCA monitoring:")
            for pos in active_positions:
                logging.warning(f"  -> {pos['symbol']} | Side: {pos['side'].upper()} | Qty: {pos['contracts']} | Entry Price: {pos['entryPrice']}")
    except Exception as e:
        logging.error(f"Error checking pre-existing positions: {e}")
    finally:
        logging.info("--- Position check complete ---")

async def main():
    global EXCHANGE, ASYNC_LOOP
    EXCHANGE = BinanceAsyncClient(CONFIG['api_key'], CONFIG['api_secret'])
    
    try:
        await EXCHANGE.set_position_mode(hedged=False)
        logging.info("Successfully requested One-Way position mode.")
    except Exception as e:
        logging.warning(f"API notice setting position mode: {e}. Fetching actual mode...")

    try:
        position_mode_info = await EXCHANGE.fetch_position_mode()
        is_hedge_mode = position_mode_info.get('hedged', False)
        EXCHANGE.options['is_hedge_mode'] = is_hedge_mode
        mode_str = "Hedge Mode" if is_hedge_mode else "One-Way Mode"
        logging.info(f"Account Position Mode: {mode_str}")
        if is_hedge_mode:
            logging.error("Fatal Error: Account is in Hedge Mode, but script requires One-Way Mode.")
            logging.error("Please change Position Mode to 'One-Way' on Binance Futures settings and restart.")
            await EXCHANGE.close()
            sys.exit(1)
    except Exception as e:
        await EXCHANGE.close()
        sys.exit(f"Fatal Error: Failed to fetch position mode. Exiting. Error: {e}")

    try:
        await EXCHANGE.load_markets()
        logging.info("Exchange market information loaded successfully.")
    except Exception as e:
        await EXCHANGE.close()
        sys.exit(f"Failed to initialize exchange: {e}")
    
    await filter_untradeable_symbols_by_notional()
    await check_pre_existing_positions()
    
    task1 = asyncio.create_task(webhook_trade_executor(), name="WebhookExecutor")
    task2 = asyncio.create_task(pnl_monitor_task(), name="PNLMonitor")
    task3 = asyncio.create_task(position_averaging_monitor_task(), name="PositionAveragingMonitor")
    task4 = asyncio.create_task(amplitude_tp_monitor_task(), name="AmplitudeTPMonitor")
    
    logging.info("All background monitor tasks initialized.")
    await asyncio.gather(task1, task2, task3, task4)

if __name__ == '__main__':
    setup_logging()
    
    try:
        logging.info("Loading config.json...")
        with open('config.json', 'r', encoding='utf-8-sig') as f:
            config_data = json.load(f)
        CONFIG = {k: v for k, v in config_data.items() if not k.startswith('_comment')}
        logging.info("✅ config.json loaded successfully.")
    except Exception as e:
        logging.critical(f"Error loading configuration: {e}")
        sys.exit(1)

    flask_thread = threading.Thread(target=run_flask_app, daemon=True, name="FlaskThread")
    flask_thread.start()

    ASYNC_LOOP = asyncio.new_event_loop()
    asyncio.set_event_loop(ASYNC_LOOP)

    try:
        ASYNC_LOOP.run_until_complete(main())
    except KeyboardInterrupt:
        with PRINT_LOCK:
            sys.stdout.write('\r\033[K')
            sys.stdout.flush()
        print("\n--> KeyboardInterrupt received. Gracefully exiting...")
    except SystemExit as e:
        if str(e) != '1': 
            logging.error(str(e))
    finally:
        logging.info("Shutting down application...")
        if EXCHANGE and hasattr(EXCHANGE, 'close'):
            if ASYNC_LOOP and ASYNC_LOOP.is_running():
                for task in asyncio.all_tasks(loop=ASYNC_LOOP):
                    task.cancel()
                try:
                    tasks = asyncio.all_tasks(loop=ASYNC_LOOP)
                    ASYNC_LOOP.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
                except asyncio.CancelledError:
                    pass
                ASYNC_LOOP.run_until_complete(EXCHANGE.close())
        
        if ASYNC_LOOP and not ASYNC_LOOP.is_closed():
             ASYNC_LOOP.close()
        print("Bot shutdown complete.")