"""Pydantic v2 schema for the unwrapped Binance trade WebSocket event."""

from typing import Literal

from pydantic import BaseModel, Field


class BinanceTradeEvent(BaseModel):
    e: Literal["trade"]
    E: int = Field(..., gt=0)             # event time ms
    s: Literal["BTCUSDT", "ETHUSDT"]
    t: int = Field(..., gt=0)             # trade id
    p: str                                 # price (Binance sends as string)
    q: str                                 # quantity (Binance sends as string)
    T: int = Field(..., gt=0)             # trade time ms
    m: bool                                # is buyer maker
