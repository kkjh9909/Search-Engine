import os
import json
import threading
import time
from queue import Queue
from collections import defaultdict

from config import SEGMENT_DIR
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

        # self._flush_timer = threading.Timer(
        #     self.flush_interval_sec,
        #     self._timed_flush)

        self.postings = defaultdict(dict)
        self.metadata = {}
        self.doc_len = {}

        self.index_lock = threading.RLock()

        self.last_insert_time = time.time()
        self._flush_timer.start()

        self.segment_manager = segment_manager

        self.flush_queue = Queue()
        # self.flush_thread = threading.Thread(target=self._flush_worker, daemon=True)
        # self.flush_thread.start()

        self.is_flushing = False

    def insert(self, doc_id, tokens, metadata):
        with self.index_lock:
            for term, freq in tokens.items():
                self.postings[term][doc_id] = freq
            self.metadata[doc_id] = metadata
            self.doc_len[doc_id] = sum(tokens.values())

            doc_size = (
                sum(len(term) + 8 for term in tokens.keys()) +
                len(json.dumps(metadata)) + 32
            )
            self.current_bytes += doc_size

            # if self.max_bytes <= self.current_bytes or self.max_docs <= len(self.metadata):
            #     self.request_flush()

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



    # def request_flush(self):
    #     with self.index_lock:
    #         if not self.is_flushing:
    #             print(f"[MEMORY] Flush start...")
    #             self.flush_queue.put(1)

    # def _flush_worker(self):
    #     while True:
    #         self.flush_queue.get()
    #         self._flush()
    #         self.flush_queue.task_done()
    #
    # def _flush(self):
    #     with self.index_lock:
    #         if not self.postings:
    #             return
    #         print(f"[MEMORY] Flushing...")
    #         self.is_flushing = True
    #
    #         metadata_to_save = self.metadata.copy()
    #         for doc_id, meta in metadata_to_save.items():
    #             meta["doc_len"] = self.doc_len[doc_id]
    #
    #         postings_to_save = dict(self.postings)
    #
    #         self.postings.clear()
    #         self.metadata.clear()
    #         self.doc_len.clear()
    #         self.current_bytes = 0
    #
    #     self.segment_manager.flush(postings_to_save, metadata_to_save)
    #
    #     with self.index_lock:
    #         self.is_flushing = False
    #
    # def _timed_flush(self):
    #     while True:
    #         time.sleep(self.flush_interval_sec)
    #         with self.index_lock:
    #             idle = (time.time() - self.last_insert_time) >= self.flush_interval_sec
    #             if idle and self.metadata:
    #                 self.request_flush()
