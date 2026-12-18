from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _dotenv_values(path: str | Path) -> dict[str, str]:
    env_path = Path(path)
    if not env_path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _value(values: dict[str, str], name: str, default: str = "") -> str:
    return os.environ.get(name, values.get(name, default)).strip()


def _secret(values: dict[str, str], value_name: str, file_name: str) -> str:
    value = _value(values, value_name)
    if value:
        return value
    path = _value(values, file_name)
    if not path:
        return ""
    secret_path = Path(path).expanduser()
    if not secret_path.is_file():
        # A still-valid private token cache can keep read-only collectors alive
        # while a removable or rotated credential file is temporarily absent.
        return ""
    return secret_path.read_text(encoding="utf-8").strip()


def _credential_pair(values: dict[str, str]) -> tuple[str, str] | None:
    path = _value(values, "KIWOOM_CREDENTIALS_FILE")
    if not path:
        return None
    credential_path = Path(path).expanduser()
    if not credential_path.is_file():
        return None
    lines = [
        line.strip()
        for line in credential_path.read_text(encoding="utf-8-sig").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    if len(lines) == 2:
        return lines[0], lines[1]
    # Shared Kiwoom credential notes sometimes include short labels or
    # explanatory lines before the two 32+ character credentials. Accept only
    # standalone token-shaped lines so labels can never be sent to OAuth.
    candidates = [line for line in lines if len(line) >= 32 and "=" not in line and " " not in line]
    if len(candidates) == 2:
        return candidates[0], candidates[1]
    raise ValueError("KIWOOM_CREDENTIALS_FILE must contain App Key then App Secret")


@dataclass(frozen=True)
class KiwoomConfig:
    app_key: str
    secret_key: str
    mode: str = "mock"
    live_trading_enabled: bool = False
    token_cache_path: Path = Path(".kiwoom_token.json")
    expected_account: str = ""
    # Kiwoom applies a per-TR order flow limit. Keep the limiter configuration
    # on the client config so separate processes share one lock/timestamp.
    order_rate_limit_file: Path = Path(".kiwoom_order_rate.json")
    order_min_interval_seconds: float = 1.1
    starting_equity: float = 0.0

    @classmethod
    def from_env(cls, dotenv_path: str | Path = ".env.kiwoom") -> "KiwoomConfig":
        values = _dotenv_values(dotenv_path)
        mode = _value(values, "KIWOOM_MODE", "mock").lower()
        if mode not in {"mock", "live"}:
            raise ValueError("KIWOOM_MODE must be 'mock' or 'live'")
        pair = _credential_pair(values)
        try:
            order_interval = max(
                0.0,
                float(_value(values, "KIWOOM_ORDER_MIN_INTERVAL_SECONDS", "1.1")),
            )
        except ValueError:
            order_interval = 1.1
        # The same REST client is used for the domestic and US mock accounts,
        # but each credential file has its own capital-basis key.  Select the
        # key present in that file first so a process-wide US value can never
        # override the domestic 100M KRW basis (or vice versa).
        if "KIWOOM_US_MOCK_STARTING_EQUITY" in values:
            starting_equity_key = "KIWOOM_US_MOCK_STARTING_EQUITY"
        elif "KIWOOM_MOCK_STARTING_EQUITY" in values:
            starting_equity_key = "KIWOOM_MOCK_STARTING_EQUITY"
        elif os.environ.get("KIWOOM_US_MOCK_STARTING_EQUITY"):
            starting_equity_key = "KIWOOM_US_MOCK_STARTING_EQUITY"
        else:
            starting_equity_key = "KIWOOM_MOCK_STARTING_EQUITY"
        try:
            starting_equity = max(
                0.0,
                float(_value(values, starting_equity_key, "0")),
            )
        except ValueError:
            starting_equity = 0.0
        return cls(
            app_key=pair[0] if pair else _secret(values, "KIWOOM_APP_KEY", "KIWOOM_APP_KEY_FILE"),
            secret_key=pair[1] if pair else _secret(values, "KIWOOM_SECRET_KEY", "KIWOOM_SECRET_KEY_FILE"),
            mode=mode,
            live_trading_enabled=_value(values, "KIWOOM_LIVE_TRADING_ENABLED", "false").lower() == "true",
            token_cache_path=Path(_value(values, "KIWOOM_TOKEN_CACHE", f".kiwoom_token_{mode}.json")),
            expected_account=_value(values, "KIWOOM_EXPECTED_ACCOUNT"),
            order_rate_limit_file=Path(
                _value(values, "KIWOOM_ORDER_RATE_LIMIT_FILE", ".kiwoom_order_rate.json")
            ).expanduser(),
            order_min_interval_seconds=order_interval,
            starting_equity=starting_equity,
        )

    @property
    def base_url(self) -> str:
        return "https://api.kiwoom.com" if self.mode == "live" else "https://mockapi.kiwoom.com"

    def validate(self) -> None:
        missing = []
        if not self.app_key:
            missing.append("KIWOOM_APP_KEY(_FILE)")
        if not self.secret_key:
            missing.append("KIWOOM_SECRET_KEY(_FILE)")
        if missing:
            raise ValueError(f"Missing Kiwoom credentials: {', '.join(missing)}")
