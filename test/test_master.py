import sys

from raft import config, rpc


def main() -> int:
    conf = config.load_conf()
    rpc_endpoint = rpc.Endpoint()

    act = sys.argv[1]

    if act == "create_group":
        data = {"type": "create_group", "meta": {"num": 3}}
    elif act == "stop_group":
        data = {"type": "stop_group"}
    elif act == "stop_master":
        data = {"type": "stop_master"}

    else:
        print(f"eror: unkonwn act {act}")
        return


    print(data)

    rpc_endpoint.send(data, (conf.IP, conf.MASTER_PORT))
    rpc_endpoint.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
