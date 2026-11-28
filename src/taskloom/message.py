from __future__ import annotations

import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Union


@dataclass
class Message:
    """A single task invocation as it travels through Redis."""

    task: str
    args: List[Any] = field(default_factory=list)
    kwargs: Dict[str, Any] = field(default_factory=dict)
    queue: str = "default"
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    attempts: int = 0
    max_retries: int = 3
    created_at: float = field(default_factory=time.time)
    last_error: Optional[str] = None

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, raw: Union[str, bytes]) -> Message:
        return cls(**json.loads(raw))
