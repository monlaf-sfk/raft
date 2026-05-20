import multiprocessing
import signal
import sys

from raft.node import Node

NODES = 5
BASE_PORT = 10000


def run_node(meta):
    Node(meta).run()


def main() -> int:
    addrs = {str(i): ("localhost", BASE_PORT + i) for i in range(NODES)}

    procs = []
    for nid in addrs:
        meta = {
            "group_id": "demo",
            "id": nid,
            "addr": addrs[nid],
            "peers": {k: v for k, v in addrs.items() if k != nid},
        }
        p = multiprocessing.Process(target=run_node, args=(meta,))
        p.start()
        procs.append(p)
        print(f"started node {nid} pid={p.pid} addr={addrs[nid]}")

    def shutdown(*_):
        for p in procs:
            if p.is_alive():
                p.terminate()
        for p in procs:
            p.join(timeout=2)
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    for p in procs:
        p.join()
    return 0


if __name__ == "__main__":
    sys.exit(main())
