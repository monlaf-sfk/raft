import sys

from raft import config, rpc


def main() -> int:
    conf = config.load_conf()
    rpc_endpoint = rpc.Endpoint()

    act = sys.argv[1]

    if act == "create_node":
        metas = [
            {
                "meta": {
                    "group_id": "2",
                    "id": "0",
                    "addr": ("localhost", 10000),
                    "peers": {"1": ("localhost", 10001), "2": ("localhost", 10002)},
                }
            },
            {
                "meta": {
                    "group_id": "2",
                    "id": "1",
                    "addr": ("localhost", 10001),
                    "peers": {"0": ("localhost", 10000), "2": ("localhost", 10002)},
                }
            },
            {
                "meta": {
                    "group_id": "2",
                    "id": "2",
                    "addr": ("localhost", 10002),
                    "peers": {"0": ("localhost", 10000), "1": ("localhost", 10001)},
                }
            },
        ]

        for meta in metas:
            data = {"type": "create_node", "meta": meta}
            print(data)
            rpc_endpoint.send(data, (conf.IP, conf.CLIENT_PORT))

    elif act == "stop_slave":
        data = {"type": "stop_slave"}
        print(data)
        rpc_endpoint.send(data, (conf.IP, conf.SLAVE_PORT))

    rpc_endpoint.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
