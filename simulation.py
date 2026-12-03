"""
Market Maker Boilerplate / Assignment Template

This file provides the necessary infrastructure to connect to the exchange, 
manage a strict wallet (no shorting allowed), read market data, and process 
fills. 

STUDENT TASK: Implement the `MarketMaker` class below.
"""
import json
import random
import socket
import statistics
import threading
import time
from collections import deque

# ---------------- Configuration ----------------
HOST, PORT = "127.0.0.1", 8080
TICKER = "AAPL"
BUY, SELL = 0, 1                  # enum Side { Buy, Ask }
LIMIT = 1                         # enum OrderType { marketOrder, limitOrder }

STARTING_DOLLARS = 100_000
STARTING_SHARES = 50_000
START_CENTS = 12000


class Wallet:
    """Cash and shares. Buys must be fully covered by free cash and sells by
    free shares, so neither cash nor inventory can ever go below zero.
    (This enforces the 'no shorting' rule)."""

    def __init__(self, dollars, shares=0):
        self.start = dollars * 100
        self.cash = self.start           # actual cash balance
        self.reserved = 0                # cash committed to resting buys
        self.buys = deque()              # [limit price, shares left], oldest first
        self.start_pos = shares
        self.pos = shares                # shares owned
        self.reserved_shares = 0         # shares committed to resting sells
        self.low = self.start            # lowest balance ever seen
        self.max_abs_pos = abs(shares)
        self.fills = 0
        self.traded = 0
        self.lock = threading.Lock()

    def allow(self, side, px, qty):
        """Reserve cash (buy) or shares (sell). False if not affordable/owned."""
        if qty <= 0:
            return False
        with self.lock:
            if side == BUY:
                cost = px * qty
                if self.cash - self.reserved < cost:
                    return False
                self.reserved += cost
                self.buys.append([px, qty])
                return True
            if self.pos - self.reserved_shares < qty:   # can't sell what we don't own
                return False
            self.reserved_shares += qty
            return True

    def fill(self, side, px, qty):
        with self.lock:
            if side == BUY:
                self.cash -= px * qty
                self.pos += qty
                left = qty                       # release the cash that was held
                while left and self.buys:
                    entry = self.buys[0]
                    take = min(left, entry[1])
                    self.reserved -= entry[0] * take
                    entry[1] -= take
                    left -= take
                    if entry[1] == 0:
                        self.buys.popleft()
                self.reserved = max(0, self.reserved)
            else:
                self.cash += px * qty
                self.pos -= qty
                self.reserved_shares = max(0, self.reserved_shares - qty)
            self.low = min(self.low, self.cash)
            self.max_abs_pos = max(self.max_abs_pos, abs(self.pos))
            self.fills += 1
            self.traded += qty

    def snapshot(self):
        with self.lock:
            return self.cash, self.pos

    def pnl(self, mark):
        """Mark-to-market profit in cents: cash change plus inventory value."""
        with self.lock:
            return self.cash - self.start + (self.pos - self.start_pos) * mark


class Tape:
    """Records public market trades. Each trade has exactly one BUY-side fill,
    so only BUY fills are recorded to prevent double-counting volume."""

    def __init__(self):
        self.lock = threading.Lock()
        self.last, self.volume, self.trades, self.prices = START_CENTS, 0, 0, []

    def record(self, px, qty):
        with self.lock:
            self.last = px
            self.volume += qty
            self.trades += 1
            self.prices.append(px)

    def touch(self, px):
        """Update the last price from a SELL-side fill (no volume counted)."""
        with self.lock:
            self.last = px

    def snapshot(self):
        with self.lock:
            return self.last, self.volume, self.trades


class Client:
    """Base connection to the exchange. Manages the socket, wallet, and tape."""

    def __init__(self, name, tape):
        self.tape = tape
        self.wallet = Wallet(STARTING_DOLLARS, STARTING_SHARES)
        self.wlock = threading.Lock()
        self.sock = socket.create_connection((HOST, PORT))
        self.send({"name": name, "capital": self.wallet.start})
        threading.Thread(target=self._listen, daemon=True).start()

    def send(self, obj):
        with self.wlock:
            self.sock.sendall((json.dumps(obj) + "\n").encode())

    def order(self, side, price, qty):
        """Send a limit order. Returns False if a buy is not affordable or sell lacks shares."""
        px, qty = int(round(price)), int(qty)
        if qty <= 0 or px <= 0 or not self.wallet.allow(side, px, qty):
            return False
        self.send({"ticker": TICKER, "side": side, "type": LIMIT,
                   "price": px, "volume": qty, "stop": 0})
        return True

    def _listen(self):
        try:
            for line in self.sock.makefile("r"):
                try:
                    msg = json.loads(line)
                except ValueError:
                    continue
                if msg.get("type") == "fill" and "price" in msg and "qty" in msg:
                    side = BUY if msg.get("side") in ("BUY", BUY) else SELL
                    px, qty = int(msg["price"]), int(msg["qty"])
                    self.wallet.fill(side, px, qty)
                    if side == BUY:
                        self.tape.record(px, qty)    # one BUY side per trade
                    else:
                        self.tape.touch(px)          # price moves on any fill
                    self.on_fill(side, px, qty)
        except OSError:
            pass

    def on_fill(self, side, px, qty):
        """Override this in the MarketMaker subclass to react to fills."""
        pass


# =====================================================================
# STUDENT IMPLEMENTATION AREA
# =====================================================================

class MarketMaker(Client):
    """
    STUDENT TASK: Implement your market making algorithm here.
    
    Hints:
    - You can call self.order(side, price, qty) to place a limit order.
    - You can read your inventory with self.wallet.snapshot()[1].
    - You can read the last trade price with self.tape.snapshot()[0].
    - Implement the `run()` method to loop and requote.
    - Override the `on_fill()` method to react when your orders execute.
    """
    
    def __init__(self, tape):
        super().__init__("StudentMarketMaker", tape)
        
    def run(self):
        """Example loop: Post a basic bid/ask and sleep."""
        print("[MarketMaker] Starting up...")
        while True:
            # Example: post a bid and ask around a fixed anchor
            self.order(BUY, 119.95, 10)
            self.order(SELL, 120.05, 10)
            time.sleep(1) # Requote every second


# =====================================================================
# SIMULATION HARNESS (Order Flow Generators)
# =====================================================================

def run_noise(c, stop):
    """Random buys and sells that cross the spread (Poisson arrivals)."""
    while not stop.is_set():
        time.sleep(random.expovariate(3))                  # ~3 orders/sec
        side = random.choice([BUY, SELL])
        ref = c.tape.snapshot()[0]
        px = ref + 40 if side == BUY else ref - 40
        c.order(side, px, random.randint(10, 60))


def run_informed(c, stop):
    """Hidden true value that random-walks; trades when the market is off it."""
    fair = float(START_CENTS)
    while not stop.is_set():
        fair += random.gauss(0, 2.0)
        last = c.tape.snapshot()[0]
        if fair > last + 6:
            c.order(BUY, fair, 30)                         # market is too cheap
        elif fair < last - 6:
            c.order(SELL, fair, 30)                        # market is too rich
        time.sleep(0.5)


def vol_bps(samples):
    """Std of 1-second returns, in basis points."""
    rets = [(b - a) / a * 10_000 for a, b in zip(samples, samples[1:]) if a]
    return statistics.pstdev(rets) if len(rets) > 1 else 0.0


# =====================================================================
# MAIN EXECUTION LOOP
# =====================================================================

if __name__ == "__main__":
    import sys
    DURATION_SECS = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    
    tape, stop = Tape(), threading.Event()
    try:
        mm = MarketMaker(tape)
        noise, informed = Client("Noise", tape), Client("Informed", tape)
    except ConnectionRefusedError:
        print(f"Could not connect. Start the exchange first (port {PORT}).")
        sys.exit(1)

    # Start the student's MM in a background thread
    threading.Thread(target=mm.run, daemon=True).start()
    time.sleep(1)  # Let initial quotes land
    
    # Start the order flow
    for fn, c in ((run_noise, noise), (run_informed, informed)):
        threading.Thread(target=fn, args=(c, stop), daemon=True).start()

    print(f"Simulating {TICKER} for {DURATION_SECS}s. Every agent starts with "
          f"${STARTING_DOLLARS:,} and {STARTING_SHARES} shares.\n")
    print(f"{'t':>3} {'last':>8} {'trades':>7} {'volume':>8} "
          f"{'MM cash':>12} {'MM shares':>10}")
    
    samples = [START_CENTS]
    for t in range(1, DURATION_SECS + 1):
        time.sleep(1)
        last, volume, trades = tape.snapshot()
        samples.append(last)
        cash, pos = mm.wallet.snapshot()
        print(f"{t:>3} {last / 100:>8.2f} {trades:>7} {volume:>8} "
              f"{cash / 100:>12,.2f} {pos:>10}")

    stop.set()
    time.sleep(0.3)
    
    # Final Summary
    last, volume, trades = tape.snapshot()
    prices = tape.prices or [START_CENTS]
    w = mm.wallet
    cash, pos = w.snapshot()
    
    print("\n" + "=" * 54)
    print("SUMMARY")
    print("=" * 54)
    print(f"Trades / shares traded   : {trades} / {volume}")
    print(f"Start -> end price       : {START_CENTS / 100:.2f} -> {last / 100:.2f}")
    print(f"Price range              : {min(prices) / 100:.2f} - {max(prices) / 100:.2f}")
    print(f"Volatility (1s returns)  : {vol_bps(samples):.2f} bps")
    print("-" * 54)
    print(f"Market maker fills       : {w.fills} ({w.traded} shares)")
    print(f"Starting cash            : ${w.start / 100:,.2f}")
    print(f"Ending cash              : ${cash / 100:,.2f}")
    print(f"Lowest cash balance      : ${w.low / 100:,.2f}")
    print(f"Inventory                : {pos} shares "
          f"(worth ${pos * last / 100:,.2f}, peak {w.max_abs_pos})")
    print(f"Mark-to-market P&L       : ${w.pnl(last) / 100:,.2f}")
    print(f"Noise P&L                : ${noise.wallet.pnl(last) / 100:,.2f} "
          f"(lowest cash ${noise.wallet.low / 100:,.2f})")
    print(f"Informed P&L             : ${informed.wallet.pnl(last) / 100:,.2f} "
          f"(lowest cash ${informed.wallet.low / 100:,.2f})")
    
    for s in (mm.sock, noise.sock, informed.sock):
        s.close()
