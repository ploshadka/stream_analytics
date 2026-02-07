from dataclasses import dataclass, field
from datetime import UTC, datetime


@dataclass
class StreamState:
    # [символ -> ISO timestamp (время последней отправки события)]
    last_event_sent_at: dict[str, str] = field(default_factory=dict)
    active_streams: int = 0

    def mark_sent(self, symbol: str) -> None:
        self.last_event_sent_at[symbol] = datetime.now(UTC).isoformat()


STREAM_STATE = StreamState()
