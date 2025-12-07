from collections import defaultdict
import math
import threading
from .tokenizer import Tokenizer
from typing import Any, Counter, List, Dict, Tuple
from .segment.segment_manager import SegmentManager


class InvertedIndexer:
    def __init__(
        self,
        tokenizer: Tokenizer,
        segment_manager: SegmentManager,
        k1: float = 1.5,
        b: float = 0.75,
        flush_threshold: int = 500,
        flush_interval_sec: int = 5,
    ):
        self.tokenizer = tokenizer
        self.k1 = k1
        self.b = b
        self.postings: Dict[str, Dict[int, int]] = defaultdict(dict)
        self.doc_len: Dict[int, int] = {}
        self.metadata: Dict[int, Dict[str, Any]] = {}
        self.N = 0
        self._idf_cache: Dict[str, float] = {}
        self.flush_threshold = flush_threshold

        self.segment_manager = segment_manager
        self.flush_interval_sec = flush_interval_sec
        self.index_lock = threading.Lock()

        self._flush_timer = threading.Timer(self.flush_interval_sec, self._timed_flush)
        self._flush_timer.start()

    def get_in_memory_stats(self) -> Dict[str, Any]:
        with self.index_lock:
            total_len_mem = sum(self.doc_len.values())
            df_mem = {term: len(docs) for term, docs in self.postings.items()}

            return {
                "N_mem": self.N,
                "total_len_mem": total_len_mem,
                "df_mem": df_mem,
            }

    def get_in_memory_data(self):
        return (self.postings, self.doc_len, self.metadata, self.N)

    def add_document(self, doc_id: int, text: str, metadata: Dict[str, Any]):
        with self.index_lock:
            
            tokens = self.tokenizer.tokenize(text)
            tf = Counter(tokens)
            for term, freq in tf.items():
                self.postings[term][doc_id] = freq
            self.doc_len[doc_id] = len(tokens)
            self.metadata[doc_id] = metadata
            self.N = len(self.doc_len)
            
            if self.N >= self.flush_threshold:
                print(f"[Indexer] Document count {self.N} reached threshold. Auto-flushing...")
            self.flush()

    def remove_document(self, doc_id: int):
        if doc_id not in self.doc_len:
            return
        for term in list(self.postings.keys()):
            self.postings[term].pop(doc_id, None)
            if not self.postings[term]:
                del self.postings[term]
                self._idf_cache.pop(term, None)
        self.doc_len.pop(doc_id, None)
        self.metadata.pop(doc_id, None)
        self.N = len(self.doc_len)

    def update_document(self, doc_id: int, text: str, metadata: Dict[str, Any]):
        self.remove_document(doc_id)
        self.add_document(doc_id, text, metadata)

    def flush(self):
        with self.index_lock:
            if not self.postings:
                return
        metadata_to_save = self.metadata.copy()
        for doc_id, meta in metadata_to_save.items():
            meta["doc_len"] = self.doc_len.get(doc_id, 0)

        self.segment_manager.flush(self.postings, metadata_to_save)
        self.postings.clear()
        self.doc_len.clear()
        self.metadata.clear()
        self._idf_cache.clear()
        self.N = 0

    def _timed_flush(self):
        with self.index_lock:
            if self.N > 0:
                self.flush()

        self._flush_timer = threading.Timer(self.flush_interval_sec, self._timed_flush)
        self._flush_timer.start()
