import json
import random
import socket
import sys

from raft import config

NODES = 5
BASE_PORT = 10000
CLUSTER = [("localhost", BASE_PORT + i) for i in range(NODES)]
RETRIES = 10


def make_socket():
    conf = config.load_conf()
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind((conf.IP, conf.CLIENT_PORT))
    s.settimeout(2.0)
    return s


def send_and_recv(sock, payload, expect_types):
    addrs = list(CLUSTER)
    random.shuffle(addrs)
    for i in range(RETRIES):
        addr = addrs[i % len(addrs)]
        try:
            sock.sendto(json.dumps(payload).encode(), addr)
            raw, _ = sock.recvfrom(65535)
            resp = json.loads(raw)
            if resp.get('type') in expect_types:
                return resp
        except (socket.timeout, TimeoutError):
            continue
        except Exception as exc:
            print(f"error: {exc}", file=sys.stderr)
    return None


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 1

    op = sys.argv[1]
    sock = make_socket()
    try:
        if op == "set":
            if len(sys.argv) < 4:
                print("usage: client.py set <key> <value>")
                return 1
            key, raw = sys.argv[2], sys.argv[3]
            try:
                value = json.loads(raw)
            except json.JSONDecodeError:
                value = raw
            payload = {"type": "client_append_entries", "op": "set", "key": key, "value": value}
            resp = send_and_recv(sock, payload, {"commit_response"})
        elif op == "del":
            if len(sys.argv) < 3:
                print("usage: client.py del <key>")
                return 1
            payload = {"type": "client_append_entries", "op": "del", "key": sys.argv[2]}
            resp = send_and_recv(sock, payload, {"commit_response"})
        elif op == "get":
            key = sys.argv[2] if len(sys.argv) > 2 else None
            payload = {"type": "client_read", "key": key}
            resp = send_and_recv(sock, payload, {"read_response"})
        else:
            print(f"unknown op: {op}")
            return 1

        if resp is None:
            print("no response after retries")
            return 1
        print(json.dumps(resp, indent=2))
        return 0
    finally:
        sock.close()


if __name__ == "__main__":
    sys.exit(main())
