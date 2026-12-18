from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def load_dotenv(path: str | Path = ".env") -> None:
    env_path = Path(path)
    if not env_path.exists():
        return

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


@dataclass(frozen=True)
class KISConfig:
    app_key: str
    app_secret: str
    account_no: str
    account_product_code: str = "01"
    env: str = "paper"
    hts_id: str = ""
    contact_phone: str = ""

    @classmethod
    def from_env(cls, dotenv_path: str | Path = ".env") -> "KISConfig":
        load_dotenv(dotenv_path)
        return cls(
            app_key=os.getenv("KIS_APP_KEY", ""),
            app_secret=os.getenv("KIS_APP_SECRET", ""),
            account_no=os.getenv("KIS_ACCOUNT_NO", ""),
            account_product_code=os.getenv("KIS_ACCOUNT_PRODUCT_CODE", "01"),
            env=os.getenv("KIS_ENV", "paper"),
            hts_id=os.getenv("KIS_HTS_ID", ""),
            contact_phone=os.getenv("KIS_CONTACT_PHONE", ""),
        )

    @property
    def base_url(self) -> str:
        if self.env == "mock":
            return "mock://local"
        if self.env == "live":
            return "https://openapi.koreainvestment.com:9443"
        if self.env == "paper":
            return "https://openapivts.koreainvestment.com:29443"
        raise ValueError("KIS_ENV must be 'mock', 'paper', or 'live'")

    @property
    def env_dv(self) -> str:
        return "real" if self.env == "live" else "demo"

    @property
    def websocket_url(self) -> str:
        if self.env == "live":
            return "ws://ops.koreainvestment.com:21000/tryitout"
        if self.env == "paper":
            return "ws://ops.koreainvestment.com:31000/tryitout"
        return "mock://local"

    @property
    def token_cache_path(self) -> Path:
        return Path(f".kis_token_{self.env}.json")

    def validate_for_api(self) -> None:
        if self.env == "mock":
            return
        missing = []
        if not self.app_key:
            missing.append("KIS_APP_KEY")
        if not self.app_secret:
            missing.append("KIS_APP_SECRET")
        if not self.account_no:
            missing.append("KIS_ACCOUNT_NO")
        if missing:
            raise ValueError(f"Missing environment variables: {', '.join(missing)}")
