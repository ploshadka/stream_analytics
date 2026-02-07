from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class OrderLogEvent:
    pos: int
    DateTime: int
    OrderID: int
    Price: float
    Size: int
    Action: int
    Side: str
    DealID: int
    DealPrice: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "pos": self.pos,
            "DateTime": int(self.DateTime),
            "OrderID": int(self.OrderID),
            "Price": float(self.Price),
            "Size": int(self.Size),
            "Action": int(self.Action),
            "Side": str(self.Side),
            "DealID": int(self.DealID),
            "DealPrice": float(self.DealPrice),
        }


def decode_side(v: Any) -> str:
    # NumPy может вернуть bytes (b'B'/b'S') вместо строки.
    if isinstance(v, (bytes, bytearray)):
        return v.decode("ascii")
    return str(v)


def from_np_record(pos: int, r: Any) -> OrderLogEvent:
    return OrderLogEvent(
        pos=pos,
        DateTime=int(r["DateTime"]),
        OrderID=int(r["OrderID"]),
        Price=float(r["Price"]),
        Size=int(r["Size"]),
        Action=int(r["Action"]),
        Side=decode_side(r["Side"]),
        DealID=int(r["DealID"]),
        DealPrice=float(r["DealPrice"]),
    )


def parse_event_dict(d: dict[str, Any]) -> OrderLogEvent:
    return OrderLogEvent(
        pos=int(d["pos"]),
        DateTime=int(d["DateTime"]),
        OrderID=int(d["OrderID"]),
        Price=float(d["Price"]),
        Size=int(d["Size"]),
        Action=int(d["Action"]),
        Side=str(d["Side"]),
        DealID=int(d.get("DealID", 0)),
        DealPrice=float(d.get("DealPrice", 0.0)),
    )
