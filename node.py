"""One node: chat with Lamport/vector clocks and causal order, replicated KV store, Chandy-Lamport snapshot."""
import json
import os
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
ADDR = {p.split(":")[0]: p for p in PEERS}      # "node-b" -> "node-b:8000"

lock = threading.Lock()                         # guards everything below
has_work = threading.Condition(lock)

# Links between nodes: one FIFO queue and one sender thread per peer
outbox = {p: [] for p in ADDR}                  # (seq, message) not yet acknowledged
next_seq = {p: 0 for p in ADDR}
last_seq = {p: 0 for p in ADDR}                 # last seq processed from each peer

# Chat
lamport = 0
vc = {}
log = []                                        # shown messages
pending = []                                    # received, waiting for their causes
shown = {}                                      # sender -> number of its messages in log

# Store
store = {}                                      # key -> [{"value", "vc"}]
issued = {}                                     # key -> highest own counter ever used

# Snapshot
balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open"}
snapshot_count = 0


def send(peer, message):
    """Queue a message for one peer. Call with the lock held."""
    next_seq[peer] += 1
    outbox[peer].append((next_seq[peer], message))
    has_work.notify_all()


def broadcast(message):
    for peer in ADDR:
        send(peer, message)


def sender(peer):
    """Deliver the queue of one peer in order, retrying until it is acknowledged."""
    while True:
        with lock:
            while not outbox[peer]:
                has_work.wait()
            batch = outbox[peer][:100]
        data = json.dumps({"from": NODE_ID, "items": batch}).encode()
        request = urllib.request.Request(f"http://{ADDR[peer]}/internal", data,
                                         {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=1) as response:
                response.read()
        except OSError:                         # unreachable or timed out: send the same batch again
            time.sleep(0.2)
            continue
        with lock:
            del outbox[peer][:len(batch)]


def receive(source, items):
    for seq, message in items:
        if seq <= last_seq[source]:             # duplicate: the answer to an earlier try was lost
            continue
        last_seq[source] = seq
        kind = message["type"]
        if kind == "chat":
            pending.append(message)
            show_ready()
        elif kind == "kv":
            add_version(message["key"], message["version"])
        elif kind == "transfer":
            receive_money(source, message["amount"])
        elif kind == "marker":
            receive_marker(source, message["id"])


# --- Parts 1-3: chat ---

def say(text):
    global lamport
    lamport += 1
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
    broadcast({"type": "chat", "seen": dict(shown), **message})
    log.append(message)
    shown[NODE_ID] = shown.get(NODE_ID, 0) + 1


def show_ready():
    """Show every waiting message whose causes are already in the log."""
    global lamport
    progress = True
    while progress:
        progress = False
        for m in pending:
            if all(shown.get(node, 0) >= count for node, count in m["seen"].items()):
                pending.remove(m)
                lamport = max(lamport, m["lamport"]) + 1
                for node, count in m["vc"].items():
                    vc[node] = max(vc.get(node, 0), count)
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
                log.append({k: m[k] for k in ("text", "from", "lamport", "vc")})
                shown[m["from"]] = shown.get(m["from"], 0) + 1
                progress = True
                break


# --- Part 4: store ---

def covers(x, y):
    """True if clock x is equal to or after clock y."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                                  # we already have this one or a newer one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def put(key, value, context):
    own = max([issued.get(key, 0), context.get(NODE_ID, 0)]
              + [v["vc"].get(NODE_ID, 0) for v in store.get(key, [])]) + 1
    issued[key] = own
    version = {"value": value, "vc": {**context, NODE_ID: own}}
    add_version(key, version)
    broadcast({"type": "kv", "key": key, "version": version})


# --- Part 6: Chandy-Lamport snapshot ---

def transfer(to, amount):
    global balance
    balance -= amount
    send(to, {"type": "transfer", "amount": amount})


def receive_money(source, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if source in snapshot["open"]:          # sent before the marker, arrived after we recorded
            snapshot["in_flight"][source].append(amount)


def record(snapshot_id):
    """Record own state, start recording all incoming channels, send markers."""
    snapshots[snapshot_id] = {"balance": balance, "in_flight": {p: [] for p in ADDR}, "open": set(ADDR)}
    broadcast({"type": "marker", "id": snapshot_id})


def receive_marker(source, snapshot_id):
    if snapshot_id not in snapshots:
        record(snapshot_id)
    snapshots[snapshot_id]["open"].discard(source)


# --- HTTP ---

class Handler(BaseHTTPRequestHandler):
    disable_nagle_algorithm = True

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    # Each handler builds the answer under the lock and writes it to the network after releasing it.
    def do_GET(self):
        status, answer = 200, None
        with lock:
            if self.path == "/health":
                answer = {"node": NODE_ID}
            elif self.path == "/log":
                answer = {"messages": list(log)}
            elif self.path == "/balance":
                answer = {"balance": balance}
            elif self.path.startswith("/kv/"):
                answer = {"versions": list(store.get(self.path[4:], []))}
            elif self.path.startswith("/snapshot/") and self.path[10:] in snapshots:
                s = snapshots[self.path[10:]]
                answer = {"done": not s["open"], "balance": s["balance"],
                          "in_flight": {p: list(x) for p, x in s["in_flight"].items()}}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_POST(self):
        global snapshot_count
        body = self.body()
        status, answer = 200, {"ok": True}
        with lock:
            if self.path == "/internal":
                receive(body["from"], body["items"])
            elif self.path == "/say":
                say(body["text"])
            elif self.path == "/transfer":
                if body["to"] in ADDR:
                    transfer(body["to"], body["amount"])
                else:
                    status, answer = 400, {"error": "unknown node"}
            elif self.path == "/snapshot":
                snapshot_count += 1
                snapshot_id = f"{NODE_ID}-{snapshot_count}"
                record(snapshot_id)
                answer = {"id": snapshot_id}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_PUT(self):
        body = self.body()
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        with lock:
            put(self.path[4:], body["value"], body.get("context") or {})
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


for peer in ADDR:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
Server(("0.0.0.0", 8000), Handler).serve_forever()
