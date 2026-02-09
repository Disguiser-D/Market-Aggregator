from __future__ import annotations

import argparse

import msgpack
import zmq


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ZMQ SUB client example")
    parser.add_argument("--address", default="tcp://localhost:5555")
    parser.add_argument("--topic", default="", help="Topic prefix")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    ctx = zmq.Context()
    sub = ctx.socket(zmq.SUB)
    sub.connect(args.address)
    sub.setsockopt(zmq.SUBSCRIBE, args.topic.encode("utf-8"))

    print(f"Subscribed to {args.address} with prefix={args.topic!r}")
    try:
        while True:
            topic, payload = sub.recv_multipart()
            data = msgpack.unpackb(payload, raw=False)
            print(f"[{topic.decode('utf-8')}] {data}")
    finally:
        sub.close(linger=0)
        ctx.term()


if __name__ == "__main__":
    main()

