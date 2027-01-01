"""Read-only Axelar Amplifier monitor. Python 3.10+.

    python -m pip install -r requirements.txt
    python monitor.py --interval 900 --port 8080

Open http://127.0.0.1:8080/ after the first refresh. For a single
portable snapshot run python monitor.py and open index.html.
The first run may request roughly 1,900 completed epochs. Reuse cache/
between runs. Use AXELAR_RPC to select a trusted archival CometBFT RPC
for axelar-dojo-1. Pruned boundary states trigger a labelled approximation.
Contract addresses are pinned in config.json per axelar-contract-deployments.
Static aliases from the Axelar AXE directory are display hints only.

For opt-in Telegram alerts set TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
and VERIFIER (defaults to Redbooker) in the process environment and add
--telegram. The initial snapshot establishes a baseline. No signing keys
are used. Run a single writer in each working directory.
"""

import argparse
import base64
import gzip
import json
import os
import threading
import time
from datetime import datetime
from pathlib import Path
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

local = threading.local()
ROOT = Path(__file__).resolve().parent
CFG = json.loads((ROOT / "config.json").read_text())
RPC = os.getenv("AXELAR_RPC", "https://axelar-rpc.polkachu.com").rstrip("/")
CACHE = ROOT / "cache"
PERIODS = (7, 30, 90)
ME = "axelar1kr5f2wrq9l2denmvfqfky7f8rd07wk9kygxjak"


def write(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(data, encoding="utf8")
    tmp.replace(path)


def rpc(method, **params):
    url = RPC + "/" + method
    if not hasattr(local, "session"):
        local.session = requests.Session()
    for i in range(3):
        try:
            r = local.session.get(url, params=params, timeout=18)
            r.raise_for_status()
            body = r.json()
            return body["result"]
        except Exception:
            if i == 2:
                raise
            time.sleep(i + 1)


def varint(x):
    return bytes([x]) if x < 128 else bytes([128 + x % 128]) + varint(x // 128)


def field(n, b):
    return bytes([8 * n + 2]) + varint(len(b)) + b


class Pruned(Exception):
    pass


def smart(height, contract, msg):
    payload = field(1, contract.encode()) + field(
        2, json.dumps(msg, separators=(",", ":")).encode()
    )
    res = rpc(
        "abci_query",
        path='"/cosmwasm.wasm.v1.Query/SmartContractState"',
        data="0x" + payload.hex(),
        height=height,
    )["response"]
    if int(res["code"]):
        if "failed to load state" in res["log"]:
            raise Pruned(res["log"][:110])
        raise ValueError(res["log"][:130])
    if int(res["height"]) != height:
        raise ValueError("RPC height mismatch")
    b = base64.b64decode(res["value"])
    i = 1
    while b[i] >= 128:
        i += 1
    if field(1, b[i + 1 :]) != b:
        raise ValueError("Invalid smart query response")
    return json.loads(b[i + 1 :])


def timestamp(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def blocktime(h):
    header = rpc("block", height=h)["block"]["header"]
    if int(header["height"]) != h or header["chain_id"] != "axelar-dojo-1":
        raise ValueError("Unexpected block")
    return timestamp(header["time"])


def boundary(end, target):
    # Find the last excluded block for an inclusive lower time bound.
    lo, hi, h = 1, end, end
    for _ in range(32):
        delta = target - blocktime(h)
        if delta > 0:
            lo = h
        else:
            hi = h
        if hi - lo == 1:
            return lo
        guess = h + round(delta / 1.74)
        h = guess if lo < guess < hi else (lo + hi) // 2
    raise ValueError("Cannot locate time boundary")


def parse(x, e, origin, duration):
    if x is None:
        return [0, {}]
    info = x["epoch"]
    if (
        int(info["epoch_num"]) != e
        or int(info["block_height_started"]) != origin + duration * e
        or int(x["params"]["epoch_duration"]) != duration
    ):
        raise ValueError("Pool epoch schedule changed")
    return validate([x["event_count"], x["participation"]])


def validate(pair):
    total, counts = pair
    if (
        type(total) != int
        or total < 0
        or any(type(v) != int or not 0 <= v <= total for v in counts.values())
    ):
        raise ValueError("Invalid participation counts")
    return pair


def combine(items, subtract):
    count = 0
    credits = Counter()
    for total, data in items:
        count += total
        credits.update(data)
    credits.subtract(subtract[1])
    return validate([count - subtract[0], dict(credits)])


def pool(job):
    n, t, end, cuts = job
    pid = {
        "chain_name": n,
        "contract": CFG["chains"][n][0] if t == "v" else CFG["multisig"],
    }
    info = smart(end, CFG["rewards"], {"rewards_pool": {"pool_id": pid}})
    last = int(info["current_epoch_num"])
    duration = int(info["epoch_duration"])

    def query(h, e):
        return smart(
            h,
            CFG["rewards"],
            {"verifier_participation": {"pool_id": pid, "epoch_num": e}},
        )

    for e in range(last, max(-1, last - 15), -1):
        first = query(end, e)
        if first:
            origin = int(first["epoch"]["block_height_started"]) - e * duration
            break
    else:
        raise ValueError("No recent non-empty epoch for " + n + t)
    if (end - origin) // duration != last:
        raise ValueError("Inconsistent pool epoch " + n + t)

    def epoch(e):
        f = CACHE / f"{n}_{t}_{e}.json"
        if e != last and f.exists():
            return validate(json.loads(f.read_text()))
        val = parse(query(end, e), e, origin, duration)
        if e != last:
            write(f, json.dumps(val))
        return val

    start = max(0, (min(cuts.values()) - origin) // duration)
    data = {e: epoch(e) for e in range(start, last + 1)}
    windows = {}
    for d, h in cuts.items():
        low = max(0, (h - origin) // duration)
        prefix = [0, {}]
        actual = h + 1
        if h >= origin and data[low][0] and h + 1 != origin + (low + 1) * duration:
            try:
                prefix = parse(query(h, low), low, origin, duration)
            except Pruned:
                # Include or omit the boundary epoch, whichever is closer.
                low = round((h + 1 - origin) / duration)
                actual = origin + low * duration
        elif h >= origin and h + 1 == origin + (low + 1) * duration:
            low += 1
        windows[d] = [*combine([data[e] for e in range(low, last + 1)], prefix), actual]
    print(n, t, last, flush=True)
    return (
        n,
        t,
        windows,
        {str(e): data[e] for e in range(max(start, last - 2), last + 1)},
    )


def membership(job):
    n, h = job
    registry = smart(
        h,
        CFG["registry"],
        {"active_verifiers": {"service_name": "amplifier", "chain_name": n}},
    )
    vs = smart(h, CFG["chains"][n][1], "current_verifier_set")
    return n, {
        "active": [x["verifier_info"]["address"] for x in registry],
        "signers": list(vs.get("verifier_set", vs)["signers"]),
    }


def collect():
    CACHE.mkdir(exist_ok=True)
    seed = ROOT / "epochs.json.gz"
    if seed.exists() and not (CACHE / ".seeded").exists():
        with gzip.open(seed, "rt") as f:
            history = json.load(f)
        for n in CFG["chains"]:
            for t in "vs":
                for e, pair in history.get(n + "_" + t, {}).items():
                    f = CACHE / f"{n}_{t}_{int(e)}.json"
                    if not f.exists():
                        write(f, json.dumps(validate(pair)))
        (CACHE / ".seeded").touch()
    status = rpc("status")
    sync = status["sync_info"]
    if status["node_info"]["network"] != "axelar-dojo-1" or sync["catching_up"]:
        raise ValueError("Wrong network or syncing RPC")
    end = int(sync["latest_block_height"]) - 3
    now = blocktime(end)
    if abs(time.time() - now) > 900:
        raise ValueError("Stale RPC")
    print("Block", end, now, flush=True)
    with ThreadPoolExecutor(max_workers=5) as ex:
        cuts = dict(
            zip(PERIODS, ex.map(lambda d: boundary(end, now - d * 86400), PERIODS))
        )
        print(cuts, flush=True)
        chains = dict(ex.map(membership, [(n, end) for n in CFG["chains"]]))
        for n, t, w, recent in ex.map(
            pool, [(n, t, end, cuts) for n in chains for t in "vs"]
        ):
            chains[n][t] = w
            chains[n]["recent" + t] = recent
        gaps = {
            x[d][2]
            for ch in chains.values()
            for x in (ch["v"], ch["s"])
            for d in PERIODS
            if x[d][2] != cuts[d] + 1
        }
        times = dict(zip(gaps, ex.map(blocktime, gaps)))
    return dict(
        end=end, time=now, cuts=cuts, adjusted=times, chains=chains, names=CFG["names"]
    )


def changes(old, new, address):
    """Only compare continuous observation intervals with stable membership."""
    if not old or new["end"] <= old["end"]:
        return []
    lines = []
    for n, ch in new["chains"].items():
        prev = old["chains"].get(n)
        if not prev:
            continue
        for key in ("active", "signers"):
            if address in prev[key] and address not in ch[key]:
                lines.append(f"{n}: left {key}")
        for t, kind in [("v", "vote"), ("s", "signing")]:
            required = ("active",) if t == "v" else ("active", "signers")
            if not all(address in c[k] for k in required for c in (prev, ch)):
                continue
            before = prev["recent" + t]
            after = ch["recent" + t]
            first = max(map(int, before))
            if str(first) not in after:
                lines.append(f"{n} {kind}: observation gap")
                continue
            delta = 0
            for epoch, (total, counts) in after.items():
                if int(epoch) < first:
                    continue
                prev_total, prev_counts = before.get(epoch, [0, {}])
                delta += (
                    total
                    - prev_total
                    - counts.get(address, 0)
                    + prev_counts.get(address, 0)
                )
            if delta > 0:
                lines.append(f"{n}: {delta} additional uncredited {kind} event(s)")
    return lines


def notify(text):
    token = os.environ["TELEGRAM_BOT_TOKEN"]
    url = "https://api.telegram.org/bot" + token + "/sendMessage"
    try:
        r = requests.post(
            url,
            json={"chat_id": os.environ["TELEGRAM_CHAT_ID"], "text": text},
            timeout=15,
            allow_redirects=False,
        )
        if r.status_code != 200 or not r.json().get("ok"):
            raise ValueError()
    except Exception:
        raise RuntimeError(
            "Telegram delivery failed. Check bot credentials and chat access."
        ) from None


def render(snapshot):
    text = (ROOT / "dashboard.html").read_text(encoding="utf8")
    data = json.dumps(snapshot, separators=(",", ":")).replace("<", r"\u003c")
    write(ROOT / "index.html", text.replace(chr(34) + "PAYLOAD_TOKEN" + chr(34), data))


def refresh(alerts=False):
    data = json.loads(json.dumps(collect()))
    state = ROOT / "state.json"
    old = json.loads(state.read_text()) if state.exists() else None
    if old and old["end"] >= data["end"]:
        raise RuntimeError("RPC did not advance")
    render(data)
    if alerts:
        address = os.getenv("VERIFIER", ME)
        messages = changes(old, data, address)
        if messages:
            notify(
                "Axelar • block "
                + str(data["end"])
                + "\n"
                + address
                + "\n"
                + "\n".join(messages)
                + "\nCheck the explorer. Missing credit alone does not establish downtime."
            )
    write(state, json.dumps(data))


def serve(port):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Viewer(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.split("?")[0] not in ("/", "/index.html"):
                return self.send_error(404)
            if not (ROOT / "index.html").exists():
                return self.send_error(503, "First refresh in progress")
            body = (ROOT / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", port), Viewer)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"Open http://127.0.0.1:{port}/", flush=True)
    return server


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--interval",
        type=int,
        default=0,
        help="seconds between refreshes, minimum 300, default run once",
    )
    parser.add_argument(
        "--telegram", action="store_true", help="enable optional alerts"
    )
    parser.add_argument(
        "--port",
        type=int,
        help="Serve only the dashboard on localhost (use with --interval)",
    )
    args = parser.parse_args()
    if args.port and not args.interval:
        parser.error("--port requires --interval")
    if args.interval and args.interval < 300:
        parser.error("Interval must be at least 300 seconds")
    if args.telegram and not all(
        os.getenv(k) for k in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID")
    ):
        parser.error("Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in the environment")
    if args.port:
        serve(args.port)
    while True:
        try:
            refresh(args.telegram)
            print("Updated index.html", flush=True)
        except Exception as exc:
            if not args.interval:
                raise
            print("Refresh failed:", type(exc).__name__, str(exc)[:160], flush=True)
        if not args.interval:
            break
        time.sleep(args.interval)
