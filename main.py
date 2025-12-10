import time
import os
from core.index_writer import IndexWriter
from core.segment.segment_file_writer import \
    SegmentFileWriter
from core.segment.segment_manager import SegmentManager
from core.segment.memory_buffer import MemoryBuffer
from core.tokenizer import Tokenizer
from core.document_builder import DocumentBuilder
from core.nrt.nrt_indexer import NRTIndexer
from service.query_engine import QueryEngine
from test.test_runner import TestIngestionRunner
from dotenv import load_dotenv

load_dotenv()

DB_HOST = os.getenv("DB_HOST")
DB_USER = os.getenv("DB_USER")
DB_PASS = os.getenv("DB_PASS")
DB_NAME = os.getenv("DB_NAME")

def setup_components():
    tokenizer = Tokenizer(mode='simple')
    file_writer = SegmentFileWriter()
    manager = SegmentManager(file_writer=file_writer)
    memory_buffer = MemoryBuffer(segment_manager=manager)
    indexer = IndexWriter(
        tokenizer=tokenizer, 
        segment_manager=manager,
        memory_buffer=memory_buffer,
    )

    builder = DocumentBuilder(
            host=DB_HOST,
            user=DB_USER, 
            password=DB_PASS, 
            db=DB_NAME
        )
    engine = QueryEngine(indexer=indexer, segment_manager=manager)
    
    return indexer, manager, builder, engine

def run_test_scenario():
    print("--- 컴포넌트 설정 초기화 중 ---")
    try:
        indexer, manager, builder, engine = setup_components()
        runner = TestIngestionRunner(indexer, manager, builder, engine)
    except Exception as e:
        print(f"❌ 컴포넌트 초기화 오류: DB 연결 또는 파일 경로를 확인하세요. Error: {e}")
        return

    print("--- 테스트 시작 ---")
    runner.start_ingestion_loop()
    time.sleep(runner.ingestion_interval + 2) 
    runner.run_query_and_print_status("bug", {"language": "Python"})
    
    time.sleep(runner.ingestion_interval + 2) 
    runner.run_query_and_print_status("bug", {"language": "Go"})
    
    time.sleep(runner.ingestion_interval + 2) 
    runner.run_query_and_print_status("bug", {"language": "Java"})
    
    print("\n[MAIN] 40초 대기 중. 세그먼트 병합이 중")
    time.sleep(40) 
    
    runner.run_query_and_print_status("api design", {"language": "typescript"})
    
    runner.stop()
    print("\n[MAIN] 테스트 종료")


if __name__ == "__main__":
    run_test_scenario()


# def run_search_engine():
#     tokenizer = Tokenizer(mode="simple")
#     index = InvertedIndexer(tokenizer)
#     indexer = NRTIndexer(index)
#     builder = builder = DocumentBuilder(
#         host=DB_HOST, user=DB_USER, password=DB_PASS, db=DB_NAME
#     )

#     print("1. Fetching from DB and indexing...")
#     rows = builder.fetch_from_db()

#     documents = builder.build_documents(rows)

#     print("2. Indexing documents...")
#     for doc in documents:
#         searchable_text = builder.build_text(doc)
#         indexer.index_async(
#             doc_id=doc["issue_id"],
#             text=searchable_text,
#             metadata={
#                 "type": doc["type"],
#                 "repositdoc": doc["repo_id"],
#                 "issue_id": doc.get("issue_id"),
#                 "full_name": doc.get("repo_full_name"),
#                 "title": doc.get("issue_title"),
#                 "labels": [lbl["name"] for lbl in doc.get("labels", [])],
#                 "language": doc.get("repo_main_language"),
#                 "stars": doc.get("repo_stars_count") or 0,
#                 "state": doc.get("state"),
#             },
#         )

#     print("3. Indexing complete.")
#     time.sleep(1)

#     engine = QueryEngine(index)
#     # q = {"match": "bug", "filters": {"language": "python", "stars_range": [0, 5000]}, "size": 5}
#     q = {"match": "fritzy", "filters": {"labels": ["bug"]}, "size": 5}
#     print(f"4. Executing query: {q}")
#     start_time = time.time()
#     res = engine.execute(q)
#     end_time = time.time()
    
#     elapsed = end_time - start_time
#     print(f"5. Query executed in {elapsed:.4f} seconds.")
    
#     print("5. Results:")
#     if res["hits"]:
#         for hit in res["hits"]:
#             print(
#                 f"ID: {hit['id']}, Score: {hit['score']:.4f}, Meta: {hit['metadata']}"
#             )
#     else:
#         print("No results found.")

#     indexer.stop()


# if __name__ == "__main__":
#     run_search_engine()
