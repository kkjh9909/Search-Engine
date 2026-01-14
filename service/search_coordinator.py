import httpx
import asyncio
from cluster.cluster_manager import ClusterManager
from models import QueryRequest
from service.query_engine import QueryEngine
from collections import defaultdict
from cluster.cluster_config import NODE_ADDRESS_MAP

class SearchCoordinator:
    def __init__(self, cluster_manager: ClusterManager, search_engine: QueryEngine):
        self.cluster_manager = cluster_manager
        self.search_engine = search_engine
        
    # Distibuted Top-K 검색 수행
    async def distribute_search(self, query_request: QueryRequest):
        nodes = list(self.cluster_manager.nodes)
        all_hits = []
        
        async with httpx.AsyncClient() as client:
            tasks = []
            for node_addr in nodes:
                if self.cluster_manager.is_self(node_addr):
                    local_res = self.search_engine.execute(query_request)
                    all_hits.extend(local_res.get('hits', []))
                    continue
                
                if node_addr and node_addr.startswith("http"):
                    url = f"{node_addr}/search/local"
                else:
                    url = f"http://{node_addr}/search/local"
                
                tasks.append(client.post(url, json=query_request.dict(), timeout=3.0))
                
            responses = await asyncio.gather(*tasks, return_exceptions=True)
            
            for response in responses:
                if isinstance(response, httpx.Response) and response.status_code == 200:
                    data = response.json()
                    node_hits = data.get('hits', [])
                    all_hits.extend(node_hits)
                elif isinstance(response, Exception):
                    print(f"[Coordinator] Node request failed: {response}")
                    
        all_hits.sort(key=lambda x: x.get("score", 0), reverse=True)
    
        return all_hits[:query_request.size]
    
    # Scatter-Gather 호출 함수
    async def all_node_search(self, query_request: QueryRequest):
        nodes = list(self.cluster_manager.nodes)
        
        global_stats = await self.get_cluster_stats(nodes)
       
        query_request.provided_stats = global_stats
        final_hits = await self.distribute_search(query_request)
        return {"hits": final_hits}

    # Scatter-Gather 방식으로 클러스터 전체 통계 수집
    async def get_cluster_stats(self, nodes):
        cluster_N = 0
        cluster_total_len = 0
        cluster_df = defaultdict(int)

        local_stats = self.search_engine.get_node_stats()
        n_local = local_stats.get('N', 0)
        cluster_N += n_local
        cluster_total_len += local_stats.get('avgdl', 0) * n_local
        
        for term, freq in local_stats.get('df', {}).items():
            cluster_df[term] += freq
        
        async with httpx.AsyncClient() as client:
            tasks = []
            for node_addr in nodes:
                if self.cluster_manager.is_self(node_addr):
                    continue
                
                if node_addr and node_addr.startswith("http"):
                    url = f"{node_addr}/search/stats"
                else:
                    url = f"http://{node_addr}/search/stats"
                tasks.append(client.get(url, timeout=3.0))
            
            if tasks:                      
                responses = await asyncio.gather(*tasks, return_exceptions=True)
                
                for response in responses:
                    if isinstance(response, httpx.Response) and response.status_code == 200:
                        data = response.json()
                        n_val = data.get('N', 0)
                        cluster_N += n_val
                        cluster_total_len += data.get('total_len', 0) * n_val
                        df = data.get('df', {})
                        for term, freq in df.items():
                            cluster_df[term] += freq
                    elif isinstance(response, Exception):
                        print(f"[Coordinator] Stats request failed: {response}")
                    
        cluster_avgdl = (cluster_total_len / cluster_N) if cluster_N > 0 else 1
        
        return {
            'N': cluster_N,
            'avgdl': cluster_avgdl,
            'df': dict(cluster_df)
        }
