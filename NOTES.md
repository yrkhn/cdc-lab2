# Notes

Team: Yerkhan Altay

**How to run my image:**

```bash
git clone https://github.com/yrkhn/cdc-lab2.git && cd cdc-lab2
IMAGE=ghcr.io/yrkhn/cdc-lab2:FULL_COMMIT_SHA docker compose up -d   # nodes on ports 8001-8003
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

**One design decision and why:** each node has one FIFO outbox and one sender thread per peer. A batch stays in the
queue until the peer answers 200, and the receiver skips sequence numbers it has already processed. This gives
exactly-once processing over a broken network, and it keeps every channel FIFO, which Chandy-Lamport requires: a
marker can never overtake money sent before it.

**One bug I had, how I found it, and a link to the commit that fixed it:**
All tests passed on my first run, so I have no bug-fix commit to link.
