from collections import defaultdict
import math
import threading

from .segment.memory_buffer import MemoryBuffer
from .tokenizer import Tokenizer
from typing import Any, Counter, List, Dict, Tuple
from .segment.segment_manager import SegmentManager


class IndexWriter:
    def __init__(
        self,
        tokenizer: Tokenizer,
        segment_manager: SegmentManager,
        memory_buffer: MemoryBuffer
    ):
        self.tokenizer = tokenizer
        # ------- Buffer -------
        self.postings: Dict[str, Dict[int, int]] = defaultdict(dict)
        self.doc_len: Dict[int, int] = {}
        self.metadata: Dict[int, Dict[str, Any]] = {}
        # -----------------------
        self.N = 0
        self._idf_cache: Dict[str, float] = {}

        self.segment_manager = segment_manager
        self.memory_buffer = memory_buffer
        self.index_lock = threading.RLock()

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
        tokens = self.tokenizer.tokenize(text)
        tf = Counter(tokens)

        self.memory_buffer.insert(doc_id, tf, metadata)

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


