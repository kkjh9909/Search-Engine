import json
import os
import time
import platform
from typing import List, Tuple
from cluster_config import SEGMENT_DIR, NODE_ID

class SegmentFileWriter:
    COMMIT_FILE = f"segments_metadata.json"

    def __init__(self):
        self.segment_dir = SEGMENT_DIR        
        os.makedirs(SEGMENT_DIR, exist_ok=True)

    """ 세그먼트 페이지 캐시 파일 생성"""
    def write_segment_cache(self, segment_id: int, postings: dict, metadata: dict):
        segment_path = os.path.join(self.segment_dir, f"segment_{segment_id}_cache.json")

        data = {
            "postings": postings,
            "metadata": metadata
        }

        with open(segment_path, "w", encoding="utf-8") as f:
            json.dump(data, f)
            f.flush()

        return segment_path

    def write_segment(self, segment_id: int, postings: dict, metadata: dict):
        segment_path = os.path.join(self.segment_dir, f"segment_{segment_id}.json")

        data = {
            "postings": postings,
            "metadata": metadata
        }

        with open(segment_path, "w", encoding="utf-8") as f:
            json.dump(data, f)
            f.flush()
            os.fsync(f.fileno())

        return segment_path

    """
    세그먼트 메타데이터 파일 생성
    새 파일을 만들고 전체 상태 데이터를 새로 씀
    """
    def commit_metadata(self, segment_list: List[str], generation: int) -> str:
        temp_path = os.path.join(self.segment_dir, f"{self.COMMIT_FILE}.{generation}.tmp")
        final_path = os.path.join(self.segment_dir, self.COMMIT_FILE)

        commit_data = {
            "generation": generation,
            "segments": segment_list,
            "timestamp": time.time()
        }

        try:
            with open(temp_path, "w", encoding="utf-8") as f:
                json.dump(commit_data, f)
                f.flush()
                os.fsync(f.fileno())
        except Exception as e:
            print(f"[ERROR] Failed to write temporary commit file: {e}")
            raise

        os.replace(temp_path, final_path)
        if hasattr(os, "O_DIRECTORY"):
            dir_fd = os.open(self.segment_dir, os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)

        return final_path

    def read_latest_commit(self) -> Tuple[List[str], int]:
        real_path = os.path.join(self.segment_dir, self.COMMIT_FILE)

        if not os.path.exists(real_path):
            return [], 0

        with open(real_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data.get("segments", []), data.get("generation", 0)