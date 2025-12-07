from queue import Queue
import threading
from typing import Any, Dict

from core.inverted_indexer import InvertedIndexer

class NRTIndexer:
    def __init__(self, index: InvertedIndexer):
        self.index = index
        self.queue = Queue()
        self._stop = False
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def index_async(self, doc_id: int, text: str, metadata: Dict[str, Any]):
        self.queue.put((doc_id, text, metadata))

    def _run(self):
        documents_processed = 0
        while not self._stop:
            try:
                item = self.queue.get(timeout=0.5)
            except Exception:
                if documents_processed > 0 and (documents_processed % 50 == 0):
                    print("Flushing segment...")
                    self.index.flush()
                    documents_processed = 0
                continue
            
            doc_id, text, metadata = item
            
            self.index.update_document(doc_id, text, metadata)
            self.queue.task_done()
            documents_processed += 1
            
            if documents_processed >= self.index.flush_threshold:
                print(f"Threshold reached ({self.index.flush_threshold}). Flushing segment...")
                self.index.flush()
                documents_processed = 0

    # def _run(self):
    #      while not self._stop:
    #         try:
    #             item = self.queue.get(timeout=0.5)
    #         except Exception:
    #             continue
    #         doc_id, text, metadata = item
    #         self.index.add_document(doc_id, text, metadata)
    #         self.queue.task_done()

    def stop(self):
        self._stop = True
        self.thread.join(timeout=1)