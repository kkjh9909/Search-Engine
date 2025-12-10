import json
import os

from config import SEGMENT_DIR

class SegmentFileWriter:
    def __init__(self):
        self.segment_dir = SEGMENT_DIR
        os.makedirs(SEGMENT_DIR, exist_ok=True)

    def write_segment(self, segment_id: int, postings: dict, metadata: dict):
        segment_path = os.path.join(self.segment_dir, f"segment_{segment_id}.json")

        data = {
            "postings": postings,
            "metadata": metadata
        }

        with open(segment_path, "w", encoding="utf-8") as f:
            json.dump(data, f)

        return segment_path