
from typing import Any, Dict, Optional
from pydantic import BaseModel

class QueryRequest(BaseModel):
    match: str
    filters: Dict[str, Any] = {}
    size: int = 10
    provided_stats: Optional[Dict[str, Any]] = None
    provided_stats: Optional[dict] = None