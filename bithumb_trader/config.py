from __future__ import annotations
import os
from dataclasses import dataclass
from upbit_trader.config import load_env

@dataclass(frozen=True)
class Config:
    mode:str="paper"; market:str="KRW-BTC"; access_key:str=""; secret_key:str=""
    order_krw:float=10_000; starting_krw:float=1_000_000; stop_loss:float=.008
    take_profit:float=.015; trailing_stop:float=.006; daily_loss_limit:float=.03; disable_halts:bool=False
    poll_seconds:int=10; database_url:str=""; db_schema:str="bithumb"
    @classmethod
    def from_env(cls,path:str=".env.bithumb"):
        load_env(path)
        return cls(mode=os.getenv("BITHUMB_MODE","paper").lower(),market=os.getenv("BITHUMB_MARKET","KRW-BTC").upper(),
            access_key=os.getenv("BITHUMB_ACCESS_KEY",""),secret_key=os.getenv("BITHUMB_SECRET_KEY",""),
            order_krw=float(os.getenv("BITHUMB_ORDER_KRW","10000")),starting_krw=float(os.getenv("BITHUMB_STARTING_KRW","1000000")),
            stop_loss=float(os.getenv("BITHUMB_STOP_LOSS",".008")),take_profit=float(os.getenv("BITHUMB_TAKE_PROFIT",".015")),
            trailing_stop=float(os.getenv("BITHUMB_TRAILING_STOP",".006")),daily_loss_limit=float(os.getenv("BITHUMB_DAILY_LOSS_LIMIT",".03")),
            disable_halts=os.getenv("BITHUMB_DISABLE_HALTS","").strip().lower() in {"1","true","yes","on"},
            poll_seconds=int(os.getenv("BITHUMB_POLL_SECONDS","10")),database_url=os.getenv("DATABASE_URL",""),db_schema=os.getenv("BITHUMB_DB_SCHEMA","bithumb"))
    def validate(self):
        if self.mode not in {"paper","live"}: raise ValueError("BITHUMB_MODE must be paper or live")
        if not self.market.startswith("KRW-"): raise ValueError("Only KRW markets are supported")
        if self.order_krw<5000: raise ValueError("BITHUMB_ORDER_KRW must be at least 5000")
        if not self.database_url: raise ValueError("DATABASE_URL is required")
        if not self.db_schema.replace("_","").isalnum(): raise ValueError("Invalid BITHUMB_DB_SCHEMA")
        if self.mode=="live" and (not self.access_key or not self.secret_key): raise ValueError("Live mode requires Bithumb API keys")
