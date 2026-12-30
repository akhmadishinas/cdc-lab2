# Notes

Team: Akhmadishina Sofiya, IT-2407

**How to run my image:**

Three nodes, with the `compose.yml` from this repository:

```bash
export IMAGE=ghcr.io/akhmadishinas/cdc-lab2:0a6f233f2c02049a120358b66be54c94e7311d01
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'     # node-a is 8001, node-b 8002, node-c 8003
curl localhost:8003/log
docker compose down
```

**One design decision and why:**

Everything one node tells another (chat messages, store writes, money, snapshot markers) goes through one queue per
peer, emptied by one background thread. An event stays in the queue until the peer confirms it, and events are numbered,
so the peer skips repeated ones. This gives "exactly once, in the order it was sent" in one place: clients never wait for
the network, nothing is lost or doubled, and a snapshot marker cannot overtake money sent before it, which Chandy-Lamport
needs. The price: events to one peer never travel in parallel.

**One bug I had, how I found it, and a link to the commit that fixed it:**

When many clients came at the same moment, some requests hung. The lab tests do not show it, because they send requests
one by one. This command sends 100 at once and prints the slowest answer in seconds:

```bash
curl -sZ --parallel-immediate --parallel-max 100 -m 10 -o /dev/null -w '%{time_total}\n' 'localhost:8001/kv/[1-100]' | sort -n | tail -1
```

Before the fix it printed 2 to 10 (10 is the time limit), after it less than 0.1. The cause: Python's HTTP server lets
only 5 new connections wait in line, and the kernel drops the others. The fix is `request_queue_size = 1024` in class
`Server`.
Commit: the fix was made before the first push, so there is no separate commit
