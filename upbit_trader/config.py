from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def load_env(path: str = ".env.upbit") -> None:
    p = Path(path)
    if not p.exists():
        return
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip("'\""))


@dataclass(frozen=True)
class Config:
    mode: str = "paper"
    market: str = "KRW-BTC"
    access_key: str = ""
    secret_key: str = ""
    order_krw: float = 10_000
    starting_krw: float = 1_000_000
    stop_loss: float = 0.008
    take_profit: float = 0.015
    trailing_stop: float = 0.006
    daily_loss_limit: float = 0.03
    disable_halts: bool = False
    poll_seconds: int = 10
    database_url: str = ""
    db_schema: str = "upbit"

    @classmethod
    def from_env(cls, path: str = ".env.upbit") -> "Config":
        load_env(path)
        return cls(
            mode=os.getenv("UPBIT_MODE", "paper").lower(), market=os.getenv("UPBIT_MARKET", "KRW-BTC").upper(),
            access_key=os.getenv("UPBIT_ACCESS_KEY", ""), secret_key=os.getenv("UPBIT_SECRET_KEY", ""),
            order_krw=float(os.getenv("UPBIT_ORDER_KRW", "10000")), starting_krw=float(os.getenv("UPBIT_STARTING_KRW", "1000000")),
            stop_loss=float(os.getenv("UPBIT_STOP_LOSS", "0.008")), take_profit=float(os.getenv("UPBIT_TAKE_PROFIT", "0.015")),
            trailing_stop=float(os.getenv("UPBIT_TRAILING_STOP", "0.006")), daily_loss_limit=float(os.getenv("UPBIT_DAILY_LOSS_LIMIT", "0.03")),
            disable_halts=os.getenv("UPBIT_DISABLE_HALTS", "").strip().lower() in {"1", "true", "yes", "on"},
            poll_seconds=int(os.getenv("UPBIT_POLL_SECONDS", "10")), database_url=os.getenv("DATABASE_URL", ""),
            db_schema=os.getenv("UPBIT_DB_SCHEMA", "upbit"),
        )

    def validate(self) -> None:
        if self.mode not in {"paper", "live"}: raise ValueError("UPBIT_MODE must be paper or live")
        if not self.market.startswith("KRW-"): raise ValueError("Only KRW markets are supported")
        if self.order_krw < 5_000: raise ValueError("UPBIT_ORDER_KRW must be at least 5000")
        if not self.database_url: raise ValueError("DATABASE_URL is required")
        if not self.db_schema.replace("_", "").isalnum(): raise ValueError("Invalid UPBIT_DB_SCHEMA")
        if self.mode == "live" and (not self.access_key or not self.secret_key): raise ValueError("Live mode requires API keys")
