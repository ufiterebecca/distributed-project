import argparse
import json
import sys

from .protocol import json_request, quote_key


def print_json(value):
    print(json.dumps(value, indent=2, sort_keys=True))


def main(argv=None):
    parser = argparse.ArgumentParser(description="Client for the distributed key-value store demo")
    parser.add_argument("--node", required=True, help="Base URL of any cluster node")
    sub = parser.add_subparsers(dest="command", required=True)

    put_parser = sub.add_parser("put")
    put_parser.add_argument("key")
    put_parser.add_argument("value")

    get_parser = sub.add_parser("get")
    get_parser.add_argument("key")

    delete_parser = sub.add_parser("delete")
    delete_parser.add_argument("key")

    partition_parser = sub.add_parser("partition")
    partition_parser.add_argument("key")

    sub.add_parser("keys")
    sub.add_parser("status")

    args = parser.parse_args(argv)
    base = args.node.rstrip("/")

    if args.command == "put":
        status, body = json_request("PUT", f"{base}/kv/{quote_key(args.key)}", {"value": args.value})
    elif args.command == "get":
        status, body = json_request("GET", f"{base}/kv/{quote_key(args.key)}")
    elif args.command == "delete":
        status, body = json_request("DELETE", f"{base}/kv/{quote_key(args.key)}")
    elif args.command == "partition":
        status, body = json_request("GET", f"{base}/partition/{quote_key(args.key)}")
    elif args.command == "keys":
        status, body = json_request("GET", f"{base}/keys")
    else:
        status, body = json_request("GET", f"{base}/status")

    print_json(body)
    return 0 if status < 400 else 1


if __name__ == "__main__":
    sys.exit(main())
