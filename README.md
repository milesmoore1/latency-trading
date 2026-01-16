# kalshi-starter-code-python
Example python code for accessing api-authenticated endpoints on [Kalshi](https://kalshi.com). This is not an SDK. 

## Installation 
Install requirements.txt in a virtual environment of your choice and execute main.py from within the repo.

```
pip install -r requirements.txt
python main.py
```

## Order Book Streaming

Stream live order book (L2) data from Kalshi demo for a basketball game market.

### Setup

1. **Create `.env` file** (recommended):
   ```bash
   cp .env.example .env
   ```
   Then edit `.env` and fill in your credentials:
   ```bash
   KALSHI_API_KEY=your_api_key_here
   KALSHI_API_SECRET="-----BEGIN PRIVATE KEY-----\nYOUR_KEY_CONTENT\n-----END PRIVATE KEY-----"
   KALSHI_WS_URL=  # Optional, defaults to demo endpoint
   ```

2. **Run the stream:**
   ```bash
   python stream_orderbook.py
   ```

### Alternative Methods to Set Credentials

If you prefer not to use `.env` file:

1. **Environment variables:**
   ```bash
   export KALSHI_API_KEY="your_api_key"
   export KALSHI_API_SECRET="your_private_key_pem_content"
   python stream_orderbook.py
   ```

2. **Command line arguments:**
   ```bash
   python stream_orderbook.py <api_key> <api_secret> [ws_url]
   ```

3. **Edit the script directly:**
   ```python
   KALSHI_API_KEY = "your_api_key"
   KALSHI_API_SECRET = "your_private_key_pem_content"
   KALSHI_WS_URL = ""  # Optional, defaults to demo endpoint
   ```

### Features

- WebSocket connection to Kalshi demo API
- Maintains in-memory order book with sorted bids and asks
- Applies snapshots and incremental updates
- Logs updates with timestamp, best bid, best ask, and spread
- Optimized for low latency
- Read-only (no trades placed)

### Output

The script logs order book updates in the format:
```
[YYYY-MM-DD HH:MM:SS.mmm] UPDATE: BestBid=X.XXXX BestAsk=Y.YYYY Spread=Z.ZZZZ
```
