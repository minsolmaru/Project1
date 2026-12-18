import asyncio
import json
import logging
import os
import pathlib
import time

import websockets

URL = os.environ.get("KRAKEN_WS_URL", "wss://ws.kraken.com")
SUBSCRIPTION_MESSAGE = {
    "event": "subscribe",
    "pair": ["XBT/USD"],
    "subscription": {"name": "trade"},
}

OUT = pathlib.Path(os.environ.get("COLLECTOR_OUT", "data/raw"))
OUT.mkdir(parents=True, exist_ok=True)

RECV_TIMEOUT = float(os.environ.get("RECV_TIMEOUT", 30))  # no message at all (heartbeats included) => connection is dead
TRADE_STALL_WARN = float(os.environ.get("TRADE_STALL_WARN", 300))  # heartbeats arriving but no trades => warn
MAX_BACKOFF = 60

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("collector")


class DailyWriter:
    """Appends JSON lines to one file per UTC day and keeps the file open."""

    def __init__(self, folder):
        self.folder = folder
        self.day = None
        self.f = None

    def write(self, record):
        day = time.strftime("%Y-%m-%d", time.gmtime())
        if day != self.day:
            if self.f:
                self.f.close()
            self.f = open(self.folder / f"{day}.jsonl", "a", buffering=1)  # line-buffered
            self.day = day
        self.f.write(json.dumps(record) + "\n")


writer = DailyWriter(OUT)
state = {"backoff": 1}


def save_message(message):
    """Raw message exactly as received, plus our own receive timestamp."""
    writer.write({"recv_ts": time.time(), "message": message})


def save_control(kind, detail=""):
    """Our own events (connect, disconnect, stall), stored in the same file so gaps are findable later."""
    writer.write({"recv_ts": time.time(), "control": kind, "detail": detail})
    log.info("%s %s", kind, detail)


async def run_once():
    async with websockets.connect(URL) as ws:
        save_control("connect")
        await ws.send(json.dumps(SUBSCRIPTION_MESSAGE))
        last_trade = time.time()
        stall_warned = False

        while True:
            # Raises TimeoutError if nothing (not even a heartbeat) arrives, so a silent stall triggers a reconnect.
            message = await asyncio.wait_for(ws.recv(), timeout=RECV_TIMEOUT)
            save_message(message)
            state["backoff"] = 1  # data is flowing, so the connection is healthy

            if '"status":"error"' in message:
                log.warning("Subscription error: %s", message[:200])

            if message.startswith("["):  # data messages are JSON arrays
                last_trade = time.time()
                stall_warned = False
            elif time.time() - last_trade > TRADE_STALL_WARN and not stall_warned:
                save_control("trade_stall", f"no trades for {TRADE_STALL_WARN:.0f}s")
                stall_warned = True


async def main():
    while True:
        try:
            await run_once()
        except Exception as e:
            save_control("disconnect", f"{type(e).__name__}: {e}")
        wait = state["backoff"]
        log.info("Reconnecting in %ss", wait)
        await asyncio.sleep(wait)
        state["backoff"] = min(wait * 2, MAX_BACKOFF)


if __name__ == "__main__":
    asyncio.run(main())