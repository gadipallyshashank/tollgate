"""Run the gateway: python -m tollgate --config config/gateway.yaml"""

from __future__ import annotations

import argparse
import logging

import uvicorn

from .app import create_app
from .auth import load_secret
from .config import load_config


def main() -> None:
    parser = argparse.ArgumentParser(prog="tollgate")
    parser.add_argument("--config", default="config/gateway.yaml")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    app = create_app(load_config(args.config), load_secret())
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
