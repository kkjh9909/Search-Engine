import time
import threading
from typing import Dict, Any, List

from core.index_writer import IndexWriter
from core.segment.segment_manager import SegmentManager
from core.document_builder import DocumentBuilder
from service.query_engine import QueryEngine 


class TestIngestionRunner:
    def __init__(self, indexer: IndexWriter, manager: SegmentManager, builder: DocumentBuilder, engine: QueryEngine):
        self.indexer = indexer
        self.manager = manager
        self.builder = builder
        self.engine = engine
        self.running = threading.Event()
        self.running.set()
        self.offset = 0
        self.batch_size = 1000
        self.ingestion_interval = 5
        self.global_doc_id_counter = 1000000

    def start_ingestion_loop(self):
        ingestion_thread = threading.Thread(target=self._ingestion_job, daemon=True)
        ingestion_thread.start()
        print(f"[Runner] Ingestion loop started. Inserting batches every {self.ingestion_interval}s.")

    def _ingestion_job(self):
        while self.running.is_set():
            try:            
                start_time = time.time()
            
                documents = self.builder.fetch_from_db(limit=self.batch_size, offset=self.offset)
            
                if not documents:
                    print(f"[Ingest] No more documents found after offset {self.offset}. Stopping loop.")
                    self.running.clear()
                    break

                print(f"[Ingest] Fetching {len(documents)} documents (Offset: {self.offset})...")
            
                for doc in documents:
                    doc_id = doc['issue_id']

                    self.indexer.add_document(
                        doc_id=doc_id,
                        text=self.builder.build_text(doc),
                        metadata={
                            "issue_id": doc['issue_id'],
                            "language": doc.get('repo_main_language', 'N/A'),
                            "labels": [lbl['name'] for lbl in doc.get('labels', [])],
                            "doc_len": len(self.indexer.tokenizer.tokenize(self.builder.build_text(doc))) 
                        }
                    )

                segment_count = len(self.manager.active_segments)
                print(f"[Ingest] Flush complete. Active Segments: {segment_count}")
                
                self.offset += self.batch_size
                self.global_doc_id_counter += 10000

                elapsed = time.time() - start_time
                sleep_time = max(0, self.ingestion_interval - elapsed)
                time.sleep(sleep_time)
            except Exception as e:
                print(f"[Ingest] Error during ingestion: {e}")
                self.running.clear()
                break

    def run_query_and_print_status(self, query_text: str, filters: Dict[str, Any]):
        segment_count = len(self.manager.active_segments)
        print("\n" + "="*50)
        print(f"[{time.strftime('%H:%M:%S')}] RUNNING QUERY...")
        print(f"Status: In-memory docs: {self.indexer.N}, Active Segments: {segment_count}")

        q = {"match": query_text, "filters": filters, "size": 5}
        results = self.engine.execute(q)
        
        print(f"Query: '{query_text}', Filters: {filters}")
        print(f"Total Hits: {results['total']}")
        for i, hit in enumerate(results['hits']):
            print(f"  {i+1}. Score: {hit['score']:.4f}, ID: {hit['id']} (Issue: {hit['metadata'].get('issue_id', 'N/A')}), Lang: {hit['metadata'].get('language')}")
        print("="*50 + "\n")

    def stop(self):
        self.running.clear()