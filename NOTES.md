# Notes

Team: Yerkhan Altay

**How to run my image:**

```bash
git clone https://github.com/yrkhn/cdc-lab2.git && cd cdc-lab2
IMAGE=ghcr.io/yrkhn/cdc-lab2:312fb962d2a8c58a90befc12411acaf821d7abb5 docker compose up -d   # nodes on ports 8001-8003
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

**One design decision and why:** each node has one FIFO outbox and one sender thread per peer. A batch stays in the
queue until the peer answers 200, and the receiver skips sequence numbers it has already processed. This gives
exactly-once processing over a broken network, and it keeps every channel FIFO, which Chandy-Lamport requires: a
marker can never overtake money sent before it.

**One bug I had, how I found it, and a link to the commit that fixed it:**
`POST /transfer` to an unknown node subtracted the money first and then crashed with `KeyError`, so the money was lost.
The tests passed anyway. I found it in a code review after the first green run: a transfer of 100 to `node-x` left
the balance at 900. Fix: check the target before changing the balance.
https://github.com/yrkhn/cdc-lab2/commit/312fb962d2a8c58a90befc12411acaf821d7abb5
