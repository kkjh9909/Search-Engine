from typing import Any, Dict
from core.inverted_indexer import InvertedIndexer
from core.scorer.bm25 import BM25
from core.segment.segment_manager import SegmentManager

class QueryEngine:
    def __init__(self, indexer: InvertedIndexer, segment_manager: SegmentManager):
        self.indexer = indexer
        self.segment_manager = segment_manager

    def _filter_docs(self, candidate_docs: set, metadata_map: Dict[int, Dict[str, Any]], filters: Dict[str, Any]) -> set:
        if not filters:
            return candidate_docs
        
        result = set()
        for doc_id in candidate_docs:
            meta = self.metadata.get(doc_id, {})
            ok = True
            if 'language' in filters:
                if meta.get('language') != filters['language']:
                    ok = False
            if 'labels' in filters:
                doc_labels = set(l.lower() for l in meta.get('labels', []))
                required = set(l.lower() for l in filters['labels'])
                if not required.issubset(doc_labels):
                    ok = False
            if 'stars_range' in filters:
                low, high = filters['stars_range']
                stars = meta.get('stars', 0)
                if not (low <= stars <= high):
                    ok = False
            if ok:
                result.add(doc_id)
        return result

    # def execute(self, dsl: Dict[str, Any]) -> Dict[str, Any]:
    #     # {"match": "kafka consumer", "filters": {"language":"python","labels":["bug"],"stars_range":[10,10000]}, "size":10}
        
    #     match_text = dsl.get('match', '')
    #     filters = dsl.get('filters', {})
    #     size = dsl.get('size', 10)
    #     results = self.index.search(match_text, filters=filters, top_k=size)
        
    #     hits = []
    #     for doc_id, score in results:
    #         hits.append({
    #             'id': doc_id,
    #             'score': score,
    #             'metadata': self.index.metadata.get(doc_id, {})
    #         })
    #     return {'hits': hits, 'total': len(hits)}
    
    # def search(self, term: str):
    #     return self.index.index.get(term.lower(), [])
    
    def execute(self, dsl: Dict[str, Any]) -> Dict[str, Any]:
        match_text = dsl.get('match', '')
        filters = dsl.get('filters', {})
        size = dsl.get('size', 10)
        
        tokens = self.indexer.tokenizer.tokenize(match_text)
        if not tokens:
            return {'hits': [], 'total': 0}
        
        all_scored_results = []
        
        mem_stats = self.indexer.get_in_memory_stats()
        global_stats = self.segment_manager.get_global_stats(mem_stats)
        
        scorer = BM25(self.indexer.k1, self.indexer.b, global_stats)
        
        postings, doc_len_map, metadata_mem, _ = self.indexer.get_in_memory_data()
        candidates_mem = set().union(*(postings.get(t, {}).keys() for t in tokens))
        candidates_mem_filtered = self._filter_docs(candidates_mem, metadata_mem, filters)
        
        for doc_id in candidates_mem_filtered:
            score = scorer.calculate_score(tokens, doc_id, postings, doc_len_map.get(doc_id, 0))
            all_scored_results.append((doc_id, score, metadata_mem.get(doc_id, {})))
            
        segment_raw_data = self.segment_manager.multi_segment_search(tokens, filters)
        
        for raw_data in segment_raw_data:
            doc_id = raw_data['doc_id']
            score = scorer.calculate_score(
                tokens, doc_id, 
                raw_data['postings'], 
                raw_data['doc_len']
            )
            all_scored_results.append((doc_id, score, raw_data['metadata'])) 

        all_scored_results.sort(key=lambda x: x[1], reverse=True)
        
        hits = []
        for doc_id, score, metadata in all_scored_results[:size]:
            hits.append({
                'id': doc_id,
                'score': score,
                'metadata': metadata
            })
            
        return {'hits': hits, 'total': len(all_scored_results)}
    
    def search(self, term: str):
        return self.indexer.postings.get(term.lower(), {})