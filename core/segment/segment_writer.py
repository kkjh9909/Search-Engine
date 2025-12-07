import os
import json
from config import SEGMENT_DIR

class SegmentWriter:
    def __init__(self):
        os.makedirs(SEGMENT_DIR, exist_ok=True)

    def write_segment(self, segment_id: int, postings: dict, metadata: dict):
        seg_path = os.path.join(SEGMENT_DIR, f"segment_{segment_id}.json")

        data = {
            "postings": postings,
            "metadata": metadata
        }

        with open(seg_path, "w", encoding="utf-8") as f:
            json.dump(data, f)

        return seg_path
