import time
import httpx
from typing import Any, Dict
import sys
import os
from fastapi import FastAPI, Query, requests
from pydantic import BaseModel
from cluster_config import GRPC_PORT, CLUSTER_NODE, NODE_ID, REST_PORT
from models.QueryRequest import QueryRequest

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.index_writer import IndexWriter
from core.segment.memory_buffer import MemoryBuffer
from core.segment.segment_file_writer import SegmentFileWriter
from core.segment.segment_manager import SegmentManager
from core.segment.segment_scheduler import SegmentScheduler
from core.tokenizer import Tokenizer
from service.query_engine import QueryEngine
from cluster.cluster_manager import ClusterManager
from service.search_coordinator import SearchCoordinator

MY_GRPC_ADDR = f"localhost:{GRPC_PORT}"
MY_REST_ADDR = f"http://localhost:{REST_PORT}"
SEED_REST_URL = "http://localhost:9201"

cluster_manager = ClusterManager(self_id=NODE_ID, self_addr=MY_REST_ADDR)
file_writer = SegmentFileWriter()
segment_manager = SegmentManager(file_writer=file_writer)
memory_buffer = MemoryBuffer(segment_manager=segment_manager)
tokenizer = Tokenizer(mode = 'simple')
index_writer = IndexWriter(
    segment_manager=segment_manager, 
    tokenizer=tokenizer, 
    memory_buffer=memory_buffer
)
engine = QueryEngine(index_writer, segment_manager)
coordinator = SearchCoordinator(cluster_manager, engine)
scheduler = SegmentScheduler(
    index_writer=index_writer, 
    segment_manager=segment_manager, 
    memory_buffer=memory_buffer,
    refresh_interval=5.0,
    merge_interval=10.0
)

class DocumentRequest(BaseModel):
    doc_id: str
    text: str
    metadata: Dict[str, Any] = {}

app = FastAPI()

@app.post("/search/local")
async def search(query: QueryRequest):
    # results = await coordinator.distribute_search(query)
    results = engine.execute(query)
    return results

@app.post("/search/all")
async def all_node_search(query: QueryRequest):
    nodes = list(cluster_manager.nodes)
    global_stats = await coordinator.get_cluster_stats(nodes)
    
    query.provided_stats = global_stats
    
    results = await coordinator.distribute_search(query)
    
    return results

@app.get("/search/stats")
async def get_status():
    mem_stats = index_writer.get_in_memory_stats()
    return segment_manager.get_global_stats(mem_stats)

@app.get("/status")
async def get_status():
    return {
        "active_segments_count": len(segment_manager.active_segments),
        "segments": segment_manager.active_segments,
        "cluster_nodes": list(cluster_manager.nodes),
        "buffer_count": memory_buffer.get_count()
    }

@app.get("/debug/cluster")
async def debug_cluster():
    postings, _, _, _ = engine.indexer.get_in_memory_data()
    return {
        "memory_terms": list(postings.keys()),
        "buffer_size": len(postings),
    }


@app.on_event("startup")
async def register_node():
    cluster_manager.add_node(MY_REST_ADDR)
    
    if MY_REST_ADDR != CLUSTER_NODE[0]:
        try:
            async with httpx.AsyncClient() as client:
                # resp = await client.post(f"{SEED_REST_URL}/cluster/join", json={"addr": MY_GRPC_ADDR})
                resp = await client.post(f"{SEED_REST_URL}/cluster/join", json={"addr": MY_REST_ADDR})
                if resp.status_code == 200:
                    peers = resp.json().get("peers", [])
                    for peer in peers:
                        cluster_manager.add_node(peer)
        
        except Exception as e:
            print(f"Cluster add failed: {e}")


@app.post("/cluster/join")
async def join_cluster(data: dict):
    new_node = data['addr']
    cluster_manager.add_node(new_node)
    
    return {"peers": list(cluster_manager.nodes)}

@app.post("/index")
async def index_doc(doc: DocumentRequest):
    target_node = cluster_manager.get_node(doc.doc_id)
    
    print(f"[{NODE_ID}] [Debug] Doc ID: {doc.doc_id} -> Target Node: {target_node} (My Node: {MY_GRPC_ADDR})")
    
    if target_node == MY_GRPC_ADDR:
        index_writer.add_document(doc.doc_id, doc.text, doc.metadata)
        return {"status": "success", "node": MY_GRPC_ADDR}
    else:
        target_port = 9200 + (int(target_node.split(":")[1]) % 10)
        async with httpx.AsyncClient() as client:
            await client.post(f"http://localhost:{target_port}/index", json=doc.dict())
        return {"status": "forwarded", "to": target_node}
    

