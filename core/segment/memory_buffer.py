import os
import json
import threading
import time
from queue import Queue
from collections import defaultdict

from cluster_config import SEGMENT_DIR
from core.segment.segment_manager import SegmentManager

# Write In-Memory Buffer
# Not write system files
class MemoryBuffer:
    def __init__(
        self,
        segment_manager: SegmentManager,
        flush_interval_sec: int = 5,
        merge_threshold: int = 500,
        max_docs: int = 500,
        max_bytes: int = 2 * 1024 * 1024, # 2MB
    ):
        os.makedirs(SEGMENT_DIR, exist_ok=True)

        self.flush_threshold = merge_threshold
        self.flush_interval_sec = flush_interval_sec

        # Flush Policy
        self.max_docs = max_docs
        self.max_bytes = max_bytes

        self.current_bytes = 0

        self.postings = defaultdict(dict)
        self.metadata = {}
        self.doc_len = {}

        self.index_lock = threading.RLock()

        self.last_insert_time = time.time()

        self.segment_manager = segment_manager

        self.flush_queue = Queue()

        self.is_flushing = False

    def insert(self, doc_id, tokens, metadata):
        with self.index_lock:
            for term, freq in tokens.items():
                self.postings[term][doc_id] = freq
                
            metadata["_op"] = "upsert"
            self.metadata[doc_id] = metadata
            self.doc_len[doc_id] = sum(tokens.values())

            doc_size = (
                sum(len(term) + 8 for term in tokens.keys()) +
                len(json.dumps(metadata)) + 32
            )
            self.current_bytes += doc_size
    
    def delete(self, doc_id):
        with self.index_lock:   
            if doc_id in self.metadata:
                self.current_bytes -= self.doc_len[doc_id]
            
            self.metadata[doc_id] = {"id": doc_id, "_op": "delete"}
            self.doc_len[doc_id] = 0
            
            for term in list(self.postings.keys()):
                if doc_id in self.postings[term]:
                    del self.postings[term][doc_id]
                    
            self.current_bytes += 64

    def get_count(self):
        with self.index_lock:
            return len(self.metadata)

    def is_full(self):
        with self.index_lock:
            return len(self.metadata) >= self.max_docs or self.current_bytes >= self.max_bytes

    def collect_data(self):
        with self.index_lock:
            if not self.metadata:
                return None

            metadata_to_save = self.metadata.copy()
            for doc_id, meta in metadata_to_save.items():
                meta["doc_len"] = self.doc_len[doc_id]
            postings_to_save = dict(self.postings)

            # 버퍼 초기화
            self.postings.clear()
            self.metadata.clear()
            self.doc_len.clear()
            self.current_bytes = 0

            return postings_to_save, metadata_to_save


