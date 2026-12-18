from __future__ import annotations

import argparse, json, mimetypes
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlparse

from .client import UpbitClient
from .config import Config
from .store import Store
from .strategy import signal

STATIC = Path(__file__).with_name("static")


class State:
    def __init__(self, env_file: str):
        self.config = Config.from_env(env_file); self.config.validate()
        self.client = UpbitClient(self.config.access_key, self.config.secret_key)
        self.store = Store(self.config.database_url, self.config.starting_krw, self.config.db_schema)

    def payload(self):
        candles = self.client.candles(self.config.market, 80)
        action, metrics = signal(candles)
        state = self.store.state(); price = metrics.get("price", float(candles[0]["trade_price"]))
        equity = state["cash"] + state["volume"] * price
        unrealized = state["volume"] * (price - state["entry"]) if state["volume"] else 0
        day_pnl = equity - state["day_start"]
        return {"time": datetime.now(timezone.utc).isoformat(), "running": True, "exchange": "UPBIT",
            "mode": self.config.mode, "market": self.config.market, "signal": action,
            "price": price, "equity": equity, "unrealized": unrealized, "day_pnl": day_pnl,
            "day_return": day_pnl/state["day_start"]*100 if state["day_start"] else 0,
            "halted": not self.config.disable_halts and equity <= state["day_start"]*(1-self.config.daily_loss_limit),
            "state": state, "metrics": metrics, "trades": self.store.trades(50),
            "risk": {"order_krw": self.config.order_krw, "stop_loss": self.config.stop_loss*100,
                "take_profit": self.config.take_profit*100, "trailing_stop": self.config.trailing_stop*100,
                "daily_loss_limit": self.config.daily_loss_limit*100},
            "candles": [{"time":x["candle_date_time_kst"],"open":x["opening_price"],"high":x["high_price"],
                "low":x["low_price"],"close":x["trade_price"],"volume":x["candle_acc_trade_volume"]} for x in reversed(candles[:60])],
        }


def handler(state: State):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args): print("%s - %s" % (self.log_date_time_string(), fmt % args))
        def do_GET(self):
            path=urlparse(self.path).path
            try:
                if path == "/api/status": return self.send_json(state.payload())
                file = STATIC / ("index.html" if path == "/" else path.removeprefix("/static/"))
                if path != "/" and not path.startswith("/static/"): return self.send_error(404)
                if not file.is_file() or STATIC not in file.resolve().parents: return self.send_error(404)
                data=file.read_bytes(); self.send_response(200); self.send_header("Content-Type",mimetypes.guess_type(file.name)[0] or "application/octet-stream"); self.send_header("Content-Length",str(len(data))); self.end_headers(); self.wfile.write(data)
            except Exception as e:
                try: state.store.db.rollback()
                except Exception: pass
                self.send_json({"error":str(e)},500)
        def send_json(self,value,status=200):
            data=json.dumps(value,ensure_ascii=False,default=str).encode(); self.send_response(status); self.send_header("Content-Type","application/json; charset=utf-8"); self.send_header("Cache-Control","no-store"); self.send_header("Content-Length",str(len(data))); self.end_headers(); self.wfile.write(data)
    return Handler


def main(argv=None):
    p=argparse.ArgumentParser(); p.add_argument("--host",default="127.0.0.1"); p.add_argument("--port",type=int,default=8770); p.add_argument("--env-file",default=".env.upbit"); a=p.parse_args(argv)
    server=HTTPServer((a.host,a.port),handler(State(a.env_file))); print(f"Upbit Scalper UI running at http://{a.host}:{a.port}")
    try: server.serve_forever()
    except KeyboardInterrupt: pass
    finally: server.server_close()

if __name__ == "__main__": main()
