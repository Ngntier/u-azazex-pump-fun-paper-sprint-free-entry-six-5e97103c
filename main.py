#!/usr/bin/env python3
"""Paper-trading bot for the agent-fun/replay/v2 pump.fun replay.

Reads hello / batch / done NDJSON on stdin; answers every batch with one
reply line echoing the batch seq, carrying orders decided at that slot.
Strategy: buy established bonding curves that have dipped hard from
their peak once broad buy flow returns (mean-reversion bounce), exit
on take-profit, trailing drawdown from the peak, a hard stop, flow
reversal, or a time stop. Deterministic: no randomness, no clock,
no network.
"""
import sys
import json
from collections import deque

SOL = 1_000_000_000

# ---- tunables -------------------------------------------------------------
MIN_REAL = 25 * SOL         # established curve: reserve survived the dip
MAX_REAL = 82 * SOL         # stay clear of curve completion
SIZE_BPS_OF_REAL = 70       # order cap is 100 bps of real reserve
MAX_ORDER = 750_000_000     # 0.75 SOL ceiling per entry
MIN_ORDER = 40_000_000      # 0.04 SOL floor (guardrail round trip is 0.01)
FLOW_WINDOW = 110           # slots of trade history scored for entry (~45 s)
MIN_NET_FLOW = 300_000_000  # net buy lamports inside the window
MIN_BUY_RATIO = 1.8         # buy volume / sell volume inside the window
MIN_UNIQUES = 6             # distinct buyers inside the window
MIN_DRIFT = 0.02            # price already turning up across the window
MAX_DRIFT = 0.25            # bounce not already spent
MAX_SINGLE_SHARE = 0.60     # one buyer may not dominate window buy volume
MAX_AGE_SLOTS = 27000       # coins first seen within ~3 h
DIP_MIN = 0.35              # price at least this far below its peak
DIP_MAX = 0.60              # deeper than this is usually a rug, not a dip
TAKE_PROFIT = 0.30
STOP_LOSS = -0.06
TRAIL_ARM = 0.14            # trailing stop arms after +14%
TRAIL_GAP = 0.08            # exit if price falls this far below the peak
TIME_STOP = 1400            # slots (~9 min) maximum hold
COOLDOWN = 350              # slots before re-entering the same mint
MAX_ENTRIES_PER_MINT = 3
BUY_SLIPPAGE_BPS = 700
SELL_SLIPPAGE_BPS = 1200


class Coin:
    __slots__ = ("mint", "first_slot", "creator", "price", "real", "virt_q",
                 "virt_t", "trades", "last_slot", "complete", "creator_sold",
                 "peak_price", "peak_slot")

    def __init__(self, mint, slot):
        self.mint = mint
        self.first_slot = slot
        self.creator = None
        self.price = 0.0
        self.real = 0
        self.virt_q = 0
        self.virt_t = 0
        self.trades = deque()       # (slot, is_buy, sol, user, price)
        self.last_slot = slot
        self.complete = False
        self.creator_sold = False
        self.peak_price = 0.0
        self.peak_slot = slot


class Held:
    __slots__ = ("mint", "entry_slot", "entry_price", "peak", "cost", "tokens")

    def __init__(self, mint, slot, price, cost, tokens):
        self.mint = mint
        self.entry_slot = slot
        self.entry_price = price
        self.peak = price
        self.cost = cost
        self.tokens = tokens


def num(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


class Bot:
    def __init__(self):
        self.coins = {}
        self.held = {}              # mint -> Held
        self.pending = {}           # mint -> (side, slot)
        self.cooldown_until = {}
        self.entries_done = {}
        self.round_tripped = set()
        self.cash = 10 * SOL
        self.max_positions = 5
        self.max_orders = 16
        self.counter = 0
        self.first_slot = None
        self.peak_equity = float(10 * SOL)
        self.equity = float(10 * SOL)

    # -- state updates -------------------------------------------------------
    def coin(self, mint, slot):
        c = self.coins.get(mint)
        if c is None:
            c = Coin(mint, slot)
            self.coins[mint] = c
        return c

    def on_event(self, ev, slot):
        kind = ev.get("event")
        mint = ev.get("mint")
        if not mint:
            return
        c = self.coin(mint, slot)
        c.last_slot = slot
        if kind == "CreateEvent":
            c.creator = ev.get("creator") or ev.get("user")
            c.first_slot = slot
            c.virt_q = num(ev.get("virtual_quote_reserves")) or num(ev.get("virtual_sol_reserves"))
            c.virt_t = num(ev.get("virtual_token_reserves"))
        elif kind == "CompleteEvent":
            c.complete = True
        elif kind == "TradeEvent":
            c.virt_q = num(ev.get("virtual_quote_reserves")) or num(ev.get("virtual_sol_reserves"))
            c.virt_t = num(ev.get("virtual_token_reserves"))
            c.real = num(ev.get("real_quote_reserves")) or num(ev.get("real_sol_reserves"))
            if c.creator is None:
                c.creator = ev.get("creator")
            if c.virt_t > 0 and c.virt_q > 0:
                c.price = c.virt_q / c.virt_t
                if c.price > c.peak_price:
                    c.peak_price = c.price
                    c.peak_slot = slot
            sol = num(ev.get("sol_amount")) or num(ev.get("quote_amount"))
            is_buy = bool(ev.get("is_buy"))
            user = ev.get("user") or ""
            if (not is_buy) and c.creator and user == c.creator:
                c.creator_sold = True
            c.trades.append((slot, is_buy, sol, user, c.price))
            cutoff = slot - 1200
            while c.trades and c.trades[0][0] < cutoff:
                c.trades.popleft()

    def on_mark(self, mk, slot):
        c = self.coin(mk.get("mint"), slot)
        vq = num(mk.get("virtual_quote_reserves"))
        vt = num(mk.get("virtual_token_reserves"))
        if vq > 0 and vt > 0:
            c.virt_q, c.virt_t = vq, vt
            c.price = vq / vt
        rq = num(mk.get("real_quote_reserves"))
        if rq > 0:
            c.real = rq

    def on_fill(self, f, slot):
        mint = f.get("mint")
        self.pending.pop(mint, None)
        if f.get("status") != "filled":
            if f.get("side") == "buy":
                self.cooldown_until[mint] = slot + 120
            return
        quote = num(f.get("quote_lamports"))
        tokens = num(f.get("token_amount"))
        c = self.coins.get(mint)
        if f.get("side") == "buy":
            price = (quote / tokens) if tokens > 0 else (c.price if c else 0.0)
            self.held[mint] = Held(mint, slot, price, quote, tokens)
            self.entries_done[mint] = self.entries_done.get(mint, 0) + 1
        else:
            h = self.held.pop(mint, None)
            if h is not None and h.cost >= 10_000_000:
                self.round_tripped.add(mint)
            self.cooldown_until[mint] = slot + COOLDOWN

    def sync_account(self, account, slot):
        if not account:
            return
        self.cash = num(account.get("cash_lamports"))
        live = {}
        for p in account.get("positions") or []:
            live[p.get("mint")] = p
        for mint in list(self.held):
            if mint not in live and mint not in self.pending:
                # flattened / completed by the harness
                h = self.held.pop(mint)
                if h.cost >= 10_000_000:
                    self.round_tripped.add(mint)
                self.cooldown_until[mint] = slot + COOLDOWN
        for mint, p in live.items():
            tokens = num(p.get("token_amount"))
            cost = num(p.get("cost_lamports"))
            h = self.held.get(mint)
            if h is None:
                c = self.coins.get(mint)
                price = (cost / tokens) if tokens > 0 else (c.price if c else 0.0)
                self.held[mint] = Held(mint, slot, price, cost, tokens)
            else:
                h.tokens = tokens
                if cost > 0:
                    h.cost = cost

    # -- decisions ------------------------------------------------------------
    def window_stats(self, c, slot, window):
        buy_vol = sell_vol = 0
        buyers = {}
        first_price = 0.0
        last_buy_slot = -10 ** 9
        big_sell_recent = False
        for (s, is_buy, sol, user, price) in c.trades:
            if s < slot - window:
                continue
            if first_price == 0.0 and price > 0:
                first_price = price
            if is_buy:
                buy_vol += sol
                buyers[user] = buyers.get(user, 0) + sol
                last_buy_slot = s
            else:
                sell_vol += sol
                if s >= slot - 25 and sol >= 700_000_000:
                    big_sell_recent = True
        return buy_vol, sell_vol, buyers, first_price, last_buy_slot, big_sell_recent

    def exit_orders(self, slot, orders):
        for mint in sorted(self.held):
            if len(orders) >= self.max_orders:
                break
            if mint in self.pending:
                continue
            h = self.held[mint]
            c = self.coins.get(mint)
            if c is None or h.tokens <= 0:
                continue
            price = c.price if c.price > 0 else h.entry_price
            if price > h.peak:
                h.peak = price
            if h.entry_price <= 0:
                continue
            ret = price / h.entry_price - 1.0
            peak_ret = h.peak / h.entry_price - 1.0
            age = slot - h.entry_slot
            reason = False
            if c.complete:
                reason = True
            elif ret >= TAKE_PROFIT:
                reason = True
            elif ret <= STOP_LOSS:
                reason = True
            elif peak_ret >= TRAIL_ARM and price <= h.peak * (1.0 - TRAIL_GAP):
                reason = True
            elif age >= TIME_STOP:
                reason = True
            elif age >= 250 and ret < 0.0:
                # stale loser: flow check, bail if sellers dominate lately
                bv, sv, _, _, _, _ = self.window_stats(c, slot, 100)
                if sv > bv * 1.2 and sv > 200_000_000:
                    reason = True
            if reason:
                self.counter += 1
                orders.append({
                    "side": "sell",
                    "client_id": "s%d" % self.counter,
                    "mint": mint,
                    "token_amount": str(h.tokens),
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                })
                self.pending[mint] = ("sell", slot)

    def entry_candidates(self, slot, loosen):
        out = []
        min_net = MIN_NET_FLOW * loosen
        min_ratio = max(1.0, MIN_BUY_RATIO * (0.45 + 0.55 * loosen))
        min_uniq = max(2, int(round(MIN_UNIQUES * loosen)))
        min_real = int(MIN_REAL * max(loosen, 0.12))
        for mint, c in self.coins.items():
            if mint in self.held or mint in self.pending or c.complete:
                continue
            if slot < self.cooldown_until.get(mint, 0):
                continue
            if self.entries_done.get(mint, 0) >= MAX_ENTRIES_PER_MINT:
                continue
            if c.real < min_real or c.real > MAX_REAL or c.price <= 0:
                continue
            if slot - c.first_slot > MAX_AGE_SLOTS:
                continue
            if slot - c.last_slot > 40:
                continue
            if c.creator_sold and loosen > 0.7:
                continue
            if c.peak_price <= 0 or slot - c.peak_slot > 6000:
                continue
            dip = 1.0 - c.price / c.peak_price
            if dip < DIP_MIN * (0.25 + 0.75 * loosen) or dip > DIP_MAX:
                continue
            bv, sv, buyers, fp, last_buy, big_sell = self.window_stats(c, slot, FLOW_WINDOW)
            if big_sell:
                continue
            if slot - last_buy > 30:
                continue
            net = bv - sv
            if net < min_net:
                continue
            if bv < min_ratio * max(sv, 1):
                continue
            if len(buyers) < min_uniq:
                continue
            if bv > 0 and max(buyers.values()) > MAX_SINGLE_SHARE * bv:
                continue
            if fp <= 0:
                continue
            drift = c.price / fp - 1.0
            if drift < MIN_DRIFT * loosen or drift > MAX_DRIFT:
                continue
            # score: dip depth, reserve strength, returning buy flow
            score = dip * 2.0
            score += min(c.real / SOL, 60.0) * 0.01
            score += min(len(buyers), 20) * 0.03
            score += min(net / SOL, 3.0) * 0.15
            score += min(drift, 0.2) * 0.5
            out.append((score, mint))
        out.sort(key=lambda t: (-t[0], t[1]))
        return out

    def decide(self, slot):
        orders = []
        # equity / drawdown throttle
        value = float(self.cash)
        for mint, h in self.held.items():
            c = self.coins.get(mint)
            if c is not None and c.price > 0:
                value += h.tokens * c.price
            else:
                value += h.cost
        self.equity = value
        if value > self.peak_equity:
            self.peak_equity = value
        drawdown = 1.0 - value / self.peak_equity if self.peak_equity > 0 else 0.0

        self.exit_orders(slot, orders)

        open_count = len(self.held) + sum(1 for s, _ in self.pending.values() if s == "buy")
        slots_free = self.max_positions - open_count
        if slots_free <= 0 or drawdown > 0.28:
            return orders[: self.max_orders]

        # guardrail pacing: need >=20 distinct round trips inside ~6 h
        elapsed = slot - (self.first_slot or slot)
        done = len(self.round_tripped) + len(self.held)
        # pace against a ~6 h window (~54k slots): fall behind and the
        # filters loosen while size shrinks, so guardrail round trips
        # stay cheap even in quiet tape
        loosen = 1.0
        if elapsed > 9000 and done < 4:
            loosen = 0.5
        if elapsed > 18000 and done < 8:
            loosen = 0.35
        if elapsed > 27000 and done < 13:
            loosen = 0.22
        if elapsed > 39000 and done < 17:
            loosen = 0.13
        if elapsed > 47000 and done < 21:
            loosen = 0.07

        size_scale = 1.0
        if drawdown > 0.14:
            size_scale = 0.55
        elif drawdown > 0.07:
            size_scale = 0.8

        cash_left = self.cash
        for score, mint in self.entry_candidates(slot, loosen):
            if slots_free <= 0 or len(orders) >= self.max_orders:
                break
            c = self.coins[mint]
            # fallback (guardrail) trades are deliberately small
            size = int(min(MAX_ORDER, c.real * SIZE_BPS_OF_REAL // 10000)
                       * size_scale * (0.15 + 0.85 * loosen))
            size = min(size, int(cash_left * 0.35))
            floor = MIN_ORDER if loosen > 0.3 else 15_000_000
            if size < floor:
                size = floor if c.real * 90 // 10000 >= floor else size
            if size < 12_000_000:
                continue
            self.counter += 1
            orders.append({
                "side": "buy",
                "client_id": "b%d" % self.counter,
                "mint": mint,
                "quote_lamports": str(size),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            self.pending[mint] = ("buy", slot)
            cash_left -= size
            slots_free -= 1
        return orders[: self.max_orders]

    def prune(self, slot):
        if len(self.coins) < 4000:
            return
        dead = [m for m, c in self.coins.items()
                if m not in self.held and slot - c.last_slot > 4000]
        for m in dead:
            del self.coins[m]


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            caps = msg.get("caps") or {}
            bot.max_positions = int(caps.get("max_open_positions") or 5)
            bot.max_orders = int(caps.get("max_orders_per_batch") or 16)
            cap = (msg.get("capital") or {}).get("lamports")
            if cap:
                bot.cash = num(cap)
                bot.peak_equity = float(bot.cash)
        elif kind == "batch":
            slot = int(msg.get("slot") or 0)
            if bot.first_slot is None:
                bot.first_slot = slot
            for ev in msg.get("events") or []:
                bot.on_event(ev, slot)
            for mk in msg.get("marks") or []:
                bot.on_mark(mk, slot)
            for f in msg.get("fills") or []:
                bot.on_fill(f, slot)
            bot.sync_account(msg.get("account"), slot)
            # stale pending orders (should have filled within latency)
            for mint in list(bot.pending):
                if slot - bot.pending[mint][1] > 60:
                    del bot.pending[mint]
            orders = bot.decide(slot)
            bot.prune(slot)
            out.write(json.dumps({"type": "reply", "seq": msg.get("seq", 0),
                                  "orders": orders}, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
