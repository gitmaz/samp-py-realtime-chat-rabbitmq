from __future__ import annotations

import os
import time
from argparse import ArgumentParser

import jwt


def main() -> None:
    ap = ArgumentParser()
    ap.add_argument("--userId", required=True)
    args = ap.parse_args()

    secret = os.getenv("JWT_SECRET", "dev-secret")
    now = int(time.time())
    token = jwt.encode({"sub": str(args.userId), "iat": now, "exp": now + 60 * 60 * 24}, secret, algorithm="HS256")
    print(token)


if __name__ == "__main__":
    main()

