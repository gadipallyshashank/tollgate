"""Run a mock server: python -m mock_servers orders --port 9001"""

from __future__ import annotations

import argparse

import uvicorn

from .server import SERVERS, create_mock_app


def main() -> None:
    parser = argparse.ArgumentParser(prog="mock_servers")
    parser.add_argument("server", choices=sorted(SERVERS))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--log-level", default="info", choices=["debug", "info", "warning", "error"])
    args = parser.parse_args()
    uvicorn.run(create_mock_app(SERVERS[args.server]()), host=args.host, port=args.port,
                log_level=args.log_level, access_log=args.log_level in ("debug", "info"))


if __name__ == "__main__":
    main()
