from typing import Any, Dict
from core.index_writer import IndexWriter
from core.scorer.bm25 import BM25
from core.segment.segment_manager import SegmentManager
from models.QueryRequest import QueryRequest

class QueryEngine:
    def __init__(self, indexer: IndexWriter, segment_manager: SegmentManager):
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
    
    def execute(self, query: QueryRequest) -> Dict[str, Any]:
        match_text = query.match
        filters = query.filters
        size = query.size
        
        if query.provided_stats:
            global_stats = query.provided_stats
        else:
            mem_stats = self.indexer.get_in_memory_stats()
            global_stats = self.segment_manager.get_global_stats(mem_stats)
            
        
        
        tokens = self.indexer.tokenizer.tokenize(match_text)
        if not tokens:
            return {'hits': [], 'total': 0}
        
        scorer = BM25(global_stats=global_stats)
        all_scored_results = []
        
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
    
    def get_term_stats(self, tokens: list):
        stats = {}
        mem_stats = self.indexer.get_in_memory_stats()
        global_stats = self.segment_manager.get_global_stats(mem_stats)
        
        for token in tokens:
            term_info = {
                'doc_freq': 0,
                'total_term_freq': 0
            }
            term = token.lower()
            if term in self.indexer.postings:
                term_info['doc_freq'] += len(self.indexer.postings[term])
                term_info['total_term_freq'] += sum(self.indexer.postings[term].values())
            seg_stats = self.segment_manager.get_term_stats(term)
            term_info['doc_freq'] += seg_stats.get('doc_freq', 0)
            term_info['total_term_freq'] += seg_stats.get('total_term_freq', 0)
            stats[term] = term_info
        return stats
    
        
    def get_node_stats(self):
        mem_stats = self.indexer.get_in_memory_stats()
        global_stats = self.segment_manager.get_global_stats(mem_stats)
        
        return global_stats