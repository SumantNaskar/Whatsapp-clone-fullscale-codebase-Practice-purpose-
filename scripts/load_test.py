"""A few hundred users chat at a steady rate. Measures messages per second and delivery time.

Half the users send, and each has one friend who receives. Nginx decides which gateway each user
gets, so many messages cross between gateways. Run with the whole system up:
    python -m scripts.load_test
    python -m scripts.load_test --users 500 --rates 50 200
"""
import argparse
import asyncio
import sys
import time
from contextlib import AsyncExitStack

from scripts.live import Client, make_pairs, percentile, steady, table, wait_until

DRAIN_SECONDS = 60

def milliseconds(times:list, percent:int):
    return f"{percentile(times, percent)*1000:.0f} ms"

async def run_at(rate:int, seconds:int, chats:list):
    """Send at a fixed rate whether or not the system keeps up, as real users would."""
    sent = {}   # text -> (time, sender, receiver)
    start = time.perf_counter()
    async for n in steady(rate):
        if n == rate*seconds:
            break
        sender, receiver, chat_id = chats[n % len(chats)]
        text = f"{rate}/s {n}"
        sent[text] = (time.perf_counter(), sender, receiver)
        await sender.send(chat_id, text)
    sending_took = time.perf_counter() - start

    # Anything still on its way gets time to arrive, so "slow" isn't mistaken for "lost"
    await wait_until(lambda: all(text in s.acked and text in r.received for text, (_, s, r) in sent.items()), DRAIN_SECONDS)

    accepted = [s.acked[text]-at for text, (at, s, _) in sent.items() if text in s.acked]
    delivered = [r.received[text]-at for text, (at, _, r) in sent.items() if text in r.received]
    last = max(r.received[text] for text, (_, _, r) in sent.items() if text in r.received)
    lost = sum(text in s.acked and text not in r.received for text, (_, s, r) in sent.items())
    return [
        f"{len(sent)/sending_took:.0f}", f"{len(delivered)/(last-start):.0f}", milliseconds(accepted, 50),
        milliseconds(delivered, 50), milliseconds(delivered, 95), milliseconds(delivered, 99), lost
    ], lost == 0 and len(accepted) == len(sent)

async def main(users:int, rates:list, seconds:int):
    pairs = await make_pairs(users//2)
    async with AsyncExitStack() as sockets:
        chats = []
        for sender, receiver, chat_id in pairs:
            chats.append((await sockets.enter_async_context(Client(sender)),
                          await sockets.enter_async_context(Client(receiver)), chat_id))
        print(f"{len(chats)*2} users connected", file=sys.stderr)
        results = [await run_at(rate, seconds, chats) for rate in rates]
    print(table(["Sent per second", "Delivered per second", "ACK, median", "Delivery, median", "Delivery, 95%",
                 "Delivery, 99%", "Lost"], *[row for row, _ in results]))
    return all(passed for _, passed in results)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--users", type=int, default=300)
    parser.add_argument("--rates", type=int, nargs="+", default=[25, 50, 100, 200])
    parser.add_argument("--seconds", type=int, default=10)
    args = parser.parse_args()
    sys.exit(0 if asyncio.run(main(args.users, args.rates, args.seconds)) else 1)
