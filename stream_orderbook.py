"""
Stream live order book (L2) data from Kalshi demo for a basketball game market.
Optimized for low latency.
"""
import asyncio
import json
import os
import sys
import time
from typing import Optional
from datetime import datetime

import websockets
import ssl
import certifi
from dotenv import load_dotenv

from orderbook import OrderBook

# Load environment variables from .env file
load_dotenv()

# ========== Fill at runtime ==========
# Can be set via .env file, environment variables, or command line arguments
KALSHI_API_KEY = ""
KALSHI_API_SECRET = ""
KALSHI_WS_URL = ""
# ======================================

MARKET_TICKER = "kxpgatour-sooih26"
ENVIRONMENT = "demo"


def sign_message(timestamp: str, method: str, path: str, private_key_pem: str) -> str:
    """
    Sign message using RSA-PSS with SHA-256.
    Returns base64-encoded signature.
    """
    import base64
    from cryptography.hazmat.primitives import serialization, hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    
    private_key = serialization.load_pem_private_key(
        private_key_pem.encode('utf-8'),
        password=None,
    )
    message = (timestamp + method + path).encode('utf-8')
    signature = private_key.sign(
        message,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.DIGEST_LENGTH
        ),
        hashes.SHA256()
    )
    return base64.b64encode(signature).decode('utf-8')


def get_ws_url(environment: str) -> str:
    """Get WebSocket URL based on environment."""
    if environment == "demo":
        return "wss://demo-api.kalshi.co/trade-api/ws/v2"
    else:
        return "wss://api.elections.kalshi.com/trade-api/ws/v2"


def log_update(timestamp: float, best_bid: Optional[float], best_ask: Optional[float], 
               spread: Optional[float], update_type: str = "update"):
    """
    Log order book update with timestamp, best bid, best ask, and spread.
    Optimized for low latency - minimal formatting overhead.
    """
    timestamp_str = datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    
    if best_bid is not None and best_ask is not None and spread is not None:
        print(f"[{timestamp_str}] {update_type.upper()}: "
              f"BestBid={best_bid:.4f} BestAsk={best_ask:.4f} Spread={spread:.4f}")
    else:
        print(f"[{timestamp_str}] {update_type.upper()}: "
              f"BestBid={best_bid} BestAsk={best_ask} Spread={spread}")


async def stream_orderbook(api_key: Optional[str] = None, api_secret: Optional[str] = None, ws_url_override: Optional[str] = None):
    """
    Stream order book data from Kalshi WebSocket.
    Maintains in-memory order book and logs updates.
    
    Args:
        api_key: Kalshi API key (uses module variable if not provided)
        api_secret: Kalshi API secret/private key (uses module variable if not provided)
        ws_url_override: WebSocket URL override (uses module variable if not provided)
    """
    print("Inside stream_orderbook() function", flush=True)
    # Use provided values or fall back to module-level variables
    api_key = api_key or KALSHI_API_KEY
    api_secret = api_secret or KALSHI_API_SECRET
    # If no override, use environment-based URL
    # If ENVIRONMENT is "demo", prefer demo URL unless explicitly overridden
    if ws_url_override:
        ws_url = ws_url_override
    elif ENVIRONMENT == "demo":
        # For demo environment, use demo URL even if .env has production URL
        ws_url = get_ws_url("demo")
        if KALSHI_WS_URL and KALSHI_WS_URL.strip() and "demo" not in KALSHI_WS_URL:
            print(f"WARNING: ENVIRONMENT is 'demo' but KALSHI_WS_URL points to production. Using demo URL instead.", flush=True)
    elif KALSHI_WS_URL and KALSHI_WS_URL.strip():
        ws_url = KALSHI_WS_URL
    else:
        ws_url = get_ws_url(ENVIRONMENT)
    print(f"WebSocket URL determined: {ws_url} (Environment: {ENVIRONMENT})", flush=True)
    
    # Ensure WebSocket URL has proper protocol prefix
    if ws_url and not ws_url.startswith(('ws://', 'wss://')):
        if ws_url.startswith('//'):
            ws_url = 'wss:' + ws_url
        else:
            ws_url = 'wss://' + ws_url
    
    # Prepare authentication
    path = "/trade-api/ws/v2"
    timestamp = str(int(time.time() * 1000))
    
    if not api_key or not api_secret:
        raise ValueError("KALSHI_API_KEY and KALSHI_API_SECRET must be set at runtime")
    
    # Verify private key can be loaded
    try:
        from cryptography.hazmat.primitives import serialization
        test_key = serialization.load_pem_private_key(
            api_secret.encode('utf-8'),
            password=None,
        )
    except Exception as e:
        raise ValueError(f"Failed to load private key. Check format. Error: {e}")
    
    signature = sign_message(timestamp, "GET", path, api_secret)
    headers = {
        "KALSHI-ACCESS-KEY": api_key,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
        "KALSHI-ACCESS-SIGNATURE": signature,
    }
    
    # Initialize order book
    orderbook = OrderBook()
    
    # SSL context for secure connection
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    
    print(f"Connecting to Kalshi WebSocket: {ws_url}", flush=True)
    print(f"Market ticker: {MARKET_TICKER}", flush=True)
    print(f"Environment: {ENVIRONMENT}", flush=True)
    print("-" * 80, flush=True)
    print("Attempting WebSocket connection...", flush=True)
    
    try:
        print("Creating WebSocket connection...", flush=True)
        try:
            # Add connection timeout
            connect_coro = websockets.connect(ws_url, additional_headers=headers, ssl=ssl_context)
            ws = await asyncio.wait_for(connect_coro.__aenter__(), timeout=15.0)
            print(f"[{time.time():.3f}] WebSocket connected", flush=True)
        except asyncio.TimeoutError:
            print("ERROR: WebSocket connection timed out after 15 seconds", flush=True)
            print("This might indicate an authentication issue or network problem.", flush=True)
            return
        except Exception as e:
            print(f"ERROR: Failed to connect to WebSocket: {e}", flush=True)
            import traceback
            traceback.print_exc()
            return
        
        try:
            async with ws:
                print(f"[{time.time():.3f}] WebSocket connection established", flush=True)
                
                # Subscribe to order book for the market immediately
                # Use "orderbook" channel as per Kalshi documentation
                subscribe_msg = {
                    "id": 1,
                    "cmd": "subscribe",
                    "params": {
                        "channels": ["orderbook"],
                        "market_tickers": [MARKET_TICKER]
                    }
                }
                
                subscribe_json = json.dumps(subscribe_msg)
                print(f"[{time.time():.3f}] Sending subscription...", flush=True)
                await ws.send(subscribe_json)
                print(f"[{time.time():.3f}] Sent subscription: {subscribe_json}", flush=True)
            print("-" * 80)
            print("Waiting for messages... (press Ctrl+C to stop)")
            print("Note: If no messages appear, the market may be inactive or the subscription format may need adjustment")
            print("-" * 80)
            
            # Start a background task to print status updates
            async def status_updater():
                while True:
                    await asyncio.sleep(10)  # Print status every 10 seconds
                    elapsed = time.time() - start_time
                    time_since_last = time.time() - last_message_time
                    print(f"[STATUS] Running for {elapsed:.1f}s | Messages received: {message_count} | Last message: {time_since_last:.1f}s ago")
            
            status_task = asyncio.create_task(status_updater())
            
            # Set a timeout to check if we're receiving messages
            message_count = 0
            last_message_time = time.time()
            start_time = time.time()
            
            # Process incoming messages with periodic status updates
            async def process_messages():
                nonlocal message_count, last_message_time
                async for raw_message in ws:
                    message_count += 1
                    last_message_time = time.time()
                    yield raw_message
            
            async for raw_message in process_messages():
                receive_time = time.time()
                
                # Debug: print full message for first few to understand structure
                if message_count <= 10:
                    print(f"[{receive_time:.3f}] Full message: {raw_message}")
                else:
                    print(f"[{receive_time:.3f}] Received message (first 200 chars): {raw_message[:200]}")
                
                try:
                    message = json.loads(raw_message)
                except json.JSONDecodeError as e:
                    print(f"[{receive_time:.3f}] ERROR: Failed to parse JSON: {e}")
                    print(f"Raw message: {raw_message[:500]}")
                    continue
                
                # Handle different message types
                msg_type = message.get("type") or message.get("msg_type") or message.get("event")
                # Kalshi messages have data in "msg" field
                msg_data = message.get("msg", message.get("data", message.get("payload", {})))
                
                # Debug: print message type and structure (only for first few messages)
                if message_count <= 5:
                    print(f"[{receive_time:.3f}] Message #{message_count} - type: {msg_type}, msg keys: {list(msg_data.keys()) if isinstance(msg_data, dict) else 'not dict'}")
                
                if msg_type == "orderbook_snapshot":
                    # Full order book snapshot
                    bids = []
                    asks = []
                    
                    # Parse snapshot format - check different possible structures
                    bids_data = msg_data.get("bids", [])
                    asks_data = msg_data.get("asks", [])
                    
                    # If bids/asks are not in msg, check top level
                    if not bids_data and not asks_data:
                        bids_data = message.get("bids", [])
                        asks_data = message.get("asks", [])
                    
                    # Handle list of [price, quantity] pairs or dicts
                    for bid in bids_data:
                        if isinstance(bid, list) and len(bid) >= 2:
                            price, qty = float(bid[0]), float(bid[1])
                            bids.append((price, qty))
                        elif isinstance(bid, dict):
                            price = float(bid.get("price", bid.get("p", 0)))
                            qty = float(bid.get("quantity", bid.get("q", bid.get("qty", 0))))
                            if price > 0 and qty > 0:
                                bids.append((price, qty))
                    
                    for ask in asks_data:
                        if isinstance(ask, list) and len(ask) >= 2:
                            price, qty = float(ask[0]), float(ask[1])
                            asks.append((price, qty))
                        elif isinstance(ask, dict):
                            price = float(ask.get("price", ask.get("p", 0)))
                            qty = float(ask.get("quantity", ask.get("q", ask.get("qty", 0))))
                            if price > 0 and qty > 0:
                                asks.append((price, qty))
                    
                    orderbook.apply_snapshot(bids, asks)
                    
                    best_bid = orderbook.get_best_bid()
                    best_ask = orderbook.get_best_ask()
                    spread = orderbook.get_spread()
                    
                    log_update(receive_time, best_bid, best_ask, spread, "snapshot")
                
                elif msg_type == "orderbook_delta" or msg_type == "orderbook_update":
                    # Incremental update
                    # Handle different delta formats - Kalshi uses "msg" field
                    side = msg_data.get("side", "").lower()
                    price = msg_data.get("price")
                    quantity = msg_data.get("quantity") or msg_data.get("qty") or msg_data.get("delta_quantity") or msg_data.get("delta")
                    
                    if price is None or quantity is None:
                        # Try alternative format
                        if "bid" in msg_data:
                            side = "bid"
                            price = msg_data.get("bid", {}).get("price")
                            quantity = msg_data.get("bid", {}).get("quantity")
                        elif "ask" in msg_data:
                            side = "ask"
                            price = msg_data.get("ask", {}).get("price")
                            quantity = msg_data.get("ask", {}).get("quantity")
                    
                    # Also check if it's a list of updates
                    if isinstance(msg_data, list):
                        # Process multiple updates
                        for update in msg_data:
                            side = update.get("side", "").lower()
                            price = update.get("price")
                            quantity = update.get("quantity") or update.get("qty")
                            if price is not None and quantity is not None and side in ("bid", "ask"):
                                price = float(price)
                                quantity = float(quantity)
                                orderbook.apply_delta(side, price, quantity)
                        
                        best_bid = orderbook.get_best_bid()
                        best_ask = orderbook.get_best_ask()
                        spread = orderbook.get_spread()
                        log_update(receive_time, best_bid, best_ask, spread, "delta")
                        continue
                    
                    if price is not None and quantity is not None and side in ("bid", "ask"):
                        price = float(price)
                        quantity = float(quantity)
                        orderbook.apply_delta(side, price, quantity)
                        
                        best_bid = orderbook.get_best_bid()
                        best_ask = orderbook.get_best_ask()
                        spread = orderbook.get_spread()
                        
                        log_update(receive_time, best_bid, best_ask, spread, "delta")
                
                elif msg_type == "subscribed":
                    # Subscription confirmation
                    print(f"[{receive_time:.3f}] Subscribed: {message}")
                
                elif msg_type == "error":
                    # Error message
                    print(f"[{receive_time:.3f}] ERROR from WebSocket: {message}")
                
                elif msg_type == "heartbeat" or msg_type == "ping":
                    # Heartbeat - respond if needed
                    if msg_type == "ping":
                        await ws.send(json.dumps({"type": "pong"}))
                
                else:
                    # Unknown message type - log for debugging
                    if msg_type:
                        print(f"[{receive_time:.3f}] Unknown message type: {msg_type}")
                    else:
                        # Print full message if no type field
                        print(f"[{receive_time:.3f}] Message without type field: {json.dumps(message)[:500]}")
            
            # Cancel status updater when done
            status_task.cancel()
            try:
                await status_task
            except asyncio.CancelledError:
                pass
        finally:
            # Ensure connection is closed
            if ws:
                await ws.close()
    
    except websockets.ConnectionClosed as e:
        print(f"\nWebSocket connection closed: code={e.code}, reason={e.reason}")
    except KeyboardInterrupt:
        print("\n" + "=" * 80)
        print("Stream stopped by user")
    except Exception as e:
        print(f"\nError in WebSocket stream: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    import codecs
    
    print("Script starting...", flush=True)
    
    # Priority order: command line args > script variables > .env file > environment variables
    print("Loading credentials from .env...", flush=True)
    api_key = (KALSHI_API_KEY or 
               os.getenv("KALSHI_API_KEY", ""))
    api_secret_raw = (KALSHI_API_SECRET or 
                      os.getenv("KALSHI_API_SECRET", ""))
    ws_url = (KALSHI_WS_URL or 
              os.getenv("KALSHI_WS_URL", ""))
    print(f"Credentials loaded. Key: {'SET' if api_key else 'EMPTY'}, Secret: {'SET' if api_secret_raw else 'EMPTY'}", flush=True)
    
    # Debug: Check if values are being loaded (only show if empty to avoid exposing secrets)
    if not api_key or not api_secret_raw:
        # Check if .env file exists and is readable
        env_path = os.path.join(os.path.dirname(__file__), '.env')
        if os.path.exists(env_path):
            print(f"DEBUG: .env file found at {env_path}")
            # Check what dotenv is actually reading
            print(f"DEBUG: api_key from os.getenv: {'SET (length=' + str(len(api_key)) + ')' if api_key else 'EMPTY'}")
            print(f"DEBUG: api_secret_raw from os.getenv: {'SET (length=' + str(len(api_secret_raw)) + ')' if api_secret_raw else 'EMPTY'}")
            # Check if keys exist in file
            with open(env_path, 'r') as f:
                content = f.read()
                # Find the actual value after KALSHI_API_KEY=
                key_line = [line for line in content.split('\n') if line.strip().startswith('KALSHI_API_KEY=')]
                if key_line:
                    key_value = key_line[0].split('=', 1)[1].strip()
                    print(f"DEBUG: KALSHI_API_KEY value in file: {'SET (starts with: ' + key_value[:10] + '...)' if key_value and key_value != '' else 'EMPTY'}")
                else:
                    print(f"DEBUG: KALSHI_API_KEY line not found in file")
        else:
            print(f"DEBUG: .env file not found at {env_path}")
    
    # Decode \n escape sequences in the private key
    # This handles cases where .env file has "\n" as literal characters
    if api_secret_raw:
        # Check if it already has actual newlines (already decoded by dotenv)
        if '\n' in api_secret_raw and '\r' not in api_secret_raw.replace('\r\n', ''):
            # Already has newlines, use as-is
            api_secret = api_secret_raw
        else:
            # Has literal \n characters, decode them
            # Try to decode escape sequences
            try:
                api_secret = api_secret_raw.encode('utf-8').decode('unicode_escape')
            except:
                # If decoding fails, try replacing \\n with \n
                api_secret = api_secret_raw.replace('\\n', '\n').replace('\\\\n', '\\n')
        
        # Verify the private key format
        if not api_secret.startswith('-----BEGIN'):
            print("WARNING: Private key doesn't start with '-----BEGIN'. Checking format...")
            # Try to find where the key actually starts
            begin_idx = api_secret.find('-----BEGIN')
            if begin_idx > 0:
                api_secret = api_secret[begin_idx:]
                print("Fixed: Removed leading characters before -----BEGIN")
    else:
        api_secret = ""
    
    # Override with command line arguments if provided
    if len(sys.argv) >= 3:
        api_key = sys.argv[1] if sys.argv[1] else api_key
        api_secret_cmd = sys.argv[2] if sys.argv[2] else ""
        if api_secret_cmd:
            # Decode escape sequences for command line arg too
            if '\n' in api_secret_cmd and '\\n' not in api_secret_cmd:
                api_secret = api_secret_cmd
            else:
                api_secret = api_secret_cmd.encode().decode('unicode_escape')
        if len(sys.argv) >= 4:
            ws_url = sys.argv[3] if sys.argv[3] else ws_url
    
    # Validate credentials
    if not api_key or not api_secret:
        print("ERROR: KALSHI_API_KEY and KALSHI_API_SECRET must be set")
        print("\nOptions to set credentials:")
        print("  1. .env file (recommended): Create .env file with:")
        print("     KALSHI_API_KEY=your_key")
        print("     KALSHI_API_SECRET=\"-----BEGIN PRIVATE KEY-----\\n...\\n-----END PRIVATE KEY-----\"")
        print("\n  2. Environment variables:")
        print("     export KALSHI_API_KEY=...")
        print("     export KALSHI_API_SECRET=...")
        print("\n  3. Command line arguments:")
        print("     python stream_orderbook.py <api_key> <api_secret> [ws_url]")
        print("\n  4. Edit script directly: Set KALSHI_API_KEY and KALSHI_API_SECRET in stream_orderbook.py")
        print("\nSee .env.example for a template.")
        sys.exit(1)
    
    print("=" * 80)
    print("Starting order book stream...")
    print(f"API Key: {'SET (length: ' + str(len(api_key)) + ')' if api_key else 'NOT SET'}")
    print(f"API Secret: {'SET (length: ' + str(len(api_secret)) + ')' if api_secret else 'NOT SET'}")
    print(f"WebSocket URL: {ws_url if ws_url else 'Using default'}")
    print("Press Ctrl+C to stop")
    print("=" * 80)
    print("Calling stream_orderbook()...", flush=True)
    
    try:
        asyncio.run(stream_orderbook(api_key=api_key, api_secret=api_secret, ws_url_override=ws_url if ws_url else None))
    except KeyboardInterrupt:
        print("\n" + "=" * 80)
        print("Stream stopped by user")
