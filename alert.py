import asyncio
import websockets
import json
import time
import os
import base64
from datetime import datetime

# Track last alert time for each pair
last_alert = {}


def generate_sec_websocket_key():
    return base64.b64encode(os.urandom(16)).decode()


async def process_pairs(pairs):
    current_time_ms = int(time.time() * 1000)
    ten_days_ms = 10 * 24 * 60 * 60 * 1000

    for pair in pairs:
        try:
            # Solana only
            if pair.get("chainId") != "solana":
                continue

            pair_address = pair.get("pairAddress")
            if not pair_address:
                continue

            # Token age check
            created_at = pair.get("pairCreatedAt")
            if not created_at:
                continue

            age_ms = current_time_ms - created_at
            if age_ms < ten_days_ms:
                continue

            # 5-minute metrics
            volume_m5 = pair.get("volume", {}).get("m5", 0)
            makers_m5 = pair.get("makers", {}).get("m5", 0)

            # Spike conditions
            if volume_m5 < 5000:
                continue

            if makers_m5 < 30:
                continue

            # Anti-spam (one alert every 5 minutes)
            now = time.time()
            last_time = last_alert.get(pair_address, 0)

            if now - last_time < 300:
                continue

            last_alert[pair_address] = now

            # Token details
            base_token = pair.get("baseToken", {})
            token_name = base_token.get("name", "Unknown")
            token_symbol = base_token.get("symbol", "???")

            price_usd = pair.get("priceUsd", "N/A")
            liquidity_usd = pair.get("liquidity", {}).get("usd", 0)

            age_days = round(age_ms / (24 * 60 * 60 * 1000), 1)

            print("\n" + "=" * 80)
            print("🔥 SUDDEN VOLUME SPIKE DETECTED")
            print("=" * 80)
            print(f"Time       : {datetime.now()}")
            print(f"Token      : {token_name} ({token_symbol})")
            print(f"Pair       : {pair_address}")
            print(f"Age        : {age_days} days")
            print(f"5m Volume  : ${volume_m5:,.0f}")
            print(f"5m Makers  : {makers_m5}")
            print(f"Price      : ${price_usd}")
            print(f"Liquidity  : ${liquidity_usd:,.0f}")
            print(
                f"Link       : https://dexscreener.com/solana/{pair_address}"
            )
            print("=" * 80 + "\n")

        except Exception as err:
            print(f"Pair processing error: {err}")


async def run_bot():
    uri = (
        "wss://io.dexscreener.com/dex/screener/pairs/h24/1"
        "?rankBy[key]=trendingScoreH6"
        "&rankBy[order]=desc"
    )

    headers = {
        "Host": "io.dexscreener.com",
        "Connection": "Upgrade",
        "Pragma": "no-cache",
        "Cache-Control": "no-cache",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36"
        ),
        "Upgrade": "websocket",
        "Origin": "https://dexscreener.com",
        "Sec-WebSocket-Version": "13",
        "Sec-WebSocket-Key": generate_sec_websocket_key(),
    }

    print("🚀 Solana Volume Spike Bot Started")
    print("Criteria:")
    print("  • Older than 10 days")
    print("  • Volume > $5,000 in last 5m")
    print("  • Makers > 30 in last 5m")
    print("  • One alert per token every 5 minutes")
    print()

    while True:
        try:
            print("Connecting to DexScreener...")

            async with websockets.connect(
                uri,
                extra_headers=headers,
                ping_interval=20,
                ping_timeout=20,
            ) as ws:

                print("✅ Connected\n")

                while True:
                    raw_message = await ws.recv()

                    try:
                        data = json.loads(raw_message)

                        if data.get("type") != "pairs":
                            continue

                        pairs = data.get("pairs", [])

                        if pairs:
                            await process_pairs(pairs)

                    except json.JSONDecodeError:
                        print("Invalid JSON received")

                    except Exception as err:
                        print(f"Message processing error: {err}")

        except Exception as err:
            print(f"Connection error: {err}")
            print("Reconnecting in 5 seconds...\n")
            await asyncio.sleep(5)


if __name__ == "__main__":
    try:
        asyncio.run(run_bot())
    except KeyboardInterrupt:
        print("\n🛑 Bot stopped by user.")