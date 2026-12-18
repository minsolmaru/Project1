import asyncio, json
import websockets
import time, pathlib

URL = "wss://ws.kraken.com"

SUBSCRIPTION_MESSAGE = {
    "event": "subscribe",
    "pair": ["XBT/USD"],
    "subscription": {"name": "trade"}
}

OUT = pathlib.Path("data/raw")

def save(message):
    day = time.strftime("%Y-%m-%d", time.gmtime())
    line = json.dumps({"recv_ts": time.time(), "message": message})
    with open(OUT / f"{day}.json", "a") as f:
        f.write(line + "\n")


async def collect_data():
        backoff = 1

        while True:
            try:
                async with websockets.connect(URL) as websocket:

                    await websocket.send(json.dumps(SUBSCRIPTION_MESSAGE))

                    backoff = 1  # Reset backoff after a successful connection

                    async for message in websocket:
                        save(message)


            except Exception as e:
                print(f"Connection error: {e}. Retrying in {backoff} seconds...")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)  # Exponential backoff with a max of 60 seconds      x


asyncio.run(collect_data())

