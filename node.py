"""One node: chat (Parts 1-3), replicated store (Part 4) and bank (Part 6). Standard library only.

A request changes the data under one lock and never waits for the network. Everything the other nodes must know
goes into an outbox, and one background thread per peer delivers it. So a client gets a fast answer even while
this node is cut off.
"""
import json
import os
import threading
import time
import traceback
import uuid
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}        # e.g. {"node-b": "node-b:8000", ...}

lock = threading.Condition()                    # protects all data below and wakes up the delivery threads


# ---------- Vector clocks: {"node-a": 2, "node-b": 1}, a missing counter means 0 ----------

def leq(x, y):
    """X <= Y: every counter in X is less than or equal to the one in Y."""
    return all(count <= y.get(node, 0) for node, count in x.items())


def merge(x, y):
    """The maximum of every counter."""
    return {node: max(x.get(node, 0), y.get(node, 0)) for node in sorted({*x, *y})}


# ---------- Delivery between nodes ----------

class Link:
    """The connection to one peer. Every event arrives exactly once and in the order it was sent.

    Nothing is lost:    an event stays in the outbox until the peer confirms it. After a failure it is sent again.
    Nothing is doubled: events are numbered 1, 2, 3, ... and the receiver skips numbers it has already handled.
    Nothing overtakes:  one thread per peer, and the next batch leaves only after the previous one is confirmed.
    """

    def __init__(self, peer):
        self.peer = peer
        self.outbox = []
        self.sent = 0                           # number of the last event I put into the outbox
        self.received = 0                       # number of the last event I handled from this peer

    def send(self, event):
        self.sent += 1
        self.outbox.append({"number": self.sent, **event})
        lock.notify_all()

    def receive(self, events):
        for event in events:
            if event["number"] > self.received:
                handle(self.peer, event)
                self.received = event["number"]

    def deliver_forever(self):
        while True:
            with lock:
                lock.wait_for(lambda: self.outbox)
                batch = self.outbox[:100]
            if self.post(batch):                # no lock here: this can take a second
                with lock:
                    del self.outbox[:len(batch)]
            else:
                time.sleep(0.2)

    def post(self, events):
        """True if the peer confirmed the events."""
        connection = HTTPConnection(PEERS[self.peer], timeout=1)            # a cut connection hangs, so give up
        try:
            connection.request("POST", "/events", json.dumps({"from": NODE_ID, "events": events}))
            return connection.getresponse().status == 200
        except (OSError, HTTPException):
            return False
        finally:
            connection.close()


def broadcast(event):
    for link in links.values():
        link.send(event)


def handle(sender, event):
    """One event from another node."""
    match event["type"]:
        case "chat":
            chat.receive(event)
        case "write":
            store.add(event["key"], event["version"])
        case "money":
            bank.receive_money(sender, event["amount"])
        case "marker":
            bank.receive_marker(sender, event["id"])


# ---------- Parts 1-3: chat with a Lamport clock, a vector clock and causal order ----------

class Chat:
    def __init__(self):
        self.log = []                                           # messages in the order this node shows them
        self.shown = dict.fromkeys([NODE_ID, *PEERS], 0)        # how many messages from each node are in the log
        self.waiting = []                                       # messages that arrived before their question
        self.lamport = 0
        self.vc = {NODE_ID: 0}

    def say(self, text):
        """Sending is an event: both clocks go up by 1."""
        seen = dict(self.shown)                                 # what the sender knew when it wrote the message
        self.lamport += 1
        self.vc[NODE_ID] += 1
        message = {"text": text, "from": NODE_ID, "lamport": self.lamport, "vc": dict(self.vc)}
        self.add(message)
        broadcast({"type": "chat", "message": message, "seen": seen})
        return message

    def receive(self, event):
        """Show the message only when everything its sender had seen is in my log. Until then it waits."""
        self.waiting.append(event)
        progress = True
        while progress:                                         # a message we show can release others
            progress = False
            for e in list(self.waiting):
                if leq(e["seen"], self.shown):
                    self.waiting.remove(e)
                    self.show(e["message"])
                    progress = True

    def show(self, message):
        """Receiving is an event too, but it happens now, not while the message waits."""
        self.lamport = max(self.lamport, message["lamport"]) + 1
        self.vc = merge(self.vc, message["vc"])
        self.vc[NODE_ID] += 1
        self.add(message)

    def add(self, message):
        self.log.append(message)
        self.shown[message["from"]] += 1


# ---------- Part 4: key-value store, one vector clock per version ----------

class Store:
    def __init__(self):
        self.versions = {}                      # key -> list of versions, none of them is before another one

    def get(self, key):
        return self.versions.get(key, [])

    def put(self, key, value, context):
        """A write by a client. The new version is after everything in `context`."""
        context = {node: int(count) for node, count in context.items()}
        # Never use the same counter twice: take one more than the largest counter of mine in any version here.
        # (A version is dropped only when a later one, with counters at least as large, replaces it.)
        clocks = [context] + [v["vc"] for v in self.get(key)]
        last = max(vc.get(NODE_ID, 0) for vc in clocks)
        version = {"value": value, "vc": {**context, NODE_ID: last + 1}}
        self.add(key, version)
        broadcast({"type": "write", "key": key, "version": version})
        return version

    def add(self, key, new):
        """Keep the new version unless we have the same or a later one. Drop the versions that are before it."""
        old = self.get(key)
        if not any(leq(new["vc"], v["vc"]) for v in old):
            self.versions[key] = [v for v in old if not leq(v["vc"], new["vc"])] + [new]


# ---------- Part 6: bank with the Chandy-Lamport snapshot ----------

class Bank:
    def __init__(self):
        self.balance = 1000
        self.snapshots = {}                     # id -> what this node recorded

    def transfer(self, to, amount):
        if to not in PEERS or type(amount) is not int or amount < 1:
            raise ValueError("a transfer needs another node and a positive whole amount")
        self.balance -= amount
        links[to].send({"type": "money", "amount": amount})

    def receive_money(self, sender, amount):
        self.balance += amount
        for snapshot in self.snapshots.values():
            if sender in snapshot["open"]:      # it left before the sender's record and arrived after mine
                snapshot["in_flight"][sender].append(amount)

    def record(self, snapshot_id):
        """Record my balance and tell everybody. Nothing can get between these two steps: we hold the lock."""
        self.snapshots[snapshot_id] = {
            "balance": self.balance,
            "in_flight": {peer: [] for peer in PEERS},
            "open": set(PEERS),                 # peers whose marker has not arrived yet
        }
        broadcast({"type": "marker", "id": snapshot_id})

    def receive_marker(self, sender, snapshot_id):
        """Links keep the order, so after its marker a sender has no more money in flight for this snapshot."""
        if snapshot_id not in self.snapshots:
            self.record(snapshot_id)
        self.snapshots[snapshot_id]["open"].discard(sender)

    def result(self, snapshot_id):
        snapshot = self.snapshots[snapshot_id]
        return {"done": not snapshot["open"], "balance": snapshot["balance"], "in_flight": snapshot["in_flight"]}


# ---------- HTTP ----------

def route(method, path, body):
    """The answer to one request: (status, JSON)."""
    parts = path.lstrip("/").split("/", 1)      # "/log" -> ["log"], "/kv/milk" -> ["kv", "milk"]
    match [method, *parts]:
        case ["GET", "health"]:
            return 200, {"node": NODE_ID}
        case ["POST", "events"]:                # from another node, see Link
            links[body["from"]].receive(body["events"])
            return 200, {}

        case ["POST", "say"]:
            return 200, chat.say(body["text"])
        case ["GET", "log"]:
            return 200, {"messages": chat.log}

        case ["GET", "kv", key]:
            return 200, {"versions": store.get(unquote(key))}
        case ["PUT", "kv", key]:
            return 200, store.put(unquote(key), body["value"], body.get("context") or {})

        case ["GET", "balance"]:
            return 200, {"balance": bank.balance}
        case ["POST", "transfer"]:
            bank.transfer(body["to"], body["amount"])
            return 200, {"balance": bank.balance}
        case ["POST", "snapshot"]:
            snapshot_id = uuid.uuid4().hex
            bank.record(snapshot_id)
            return 200, {"id": snapshot_id}
        case ["GET", "snapshot", snapshot_id] if snapshot_id in bank.snapshots:
            return 200, bank.result(snapshot_id)
    return 404, {"error": "not found"}


class Handler(BaseHTTPRequestHandler):
    timeout = 5                                 # do not keep threads for connections that were cut in the middle

    def do_GET(self):
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
            with lock:
                status, answer = route(self.command, self.path, body)
                data = json.dumps(answer).encode()              # under the lock too: nobody may change it now
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            traceback.print_exc()
            status, data = 400, json.dumps({"error": repr(error)}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_POST = do_PUT = do_GET

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 1024                   # the default is 5: many clients at once overflow it and then hang


links = {peer: Link(peer) for peer in PEERS}
chat, store, bank = Chat(), Store(), Bank()

if __name__ == "__main__":
    for link in links.values():
        threading.Thread(target=link.deliver_forever, daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
