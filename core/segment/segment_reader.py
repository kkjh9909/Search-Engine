from collections import defaultdict
import json
from typing import Any, Dict, List, Tuple

class SegmentReader:
    def __init__(self, segment_path: str):
        self.path = segment_path
        with open(segment_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
            self.postings = data.get('postings', {})
            self.metadata = data.get('metadata', {})
        
        self.local_doc_count = len(self.metadata)
            
    def search_segment(self, tokens: List[str], filters: Dict[str, Any]) -> List[Dict[str, Any]]:
        candidates = set().union(*(self.postings.get(t, {}).keys() for t in tokens))
        filtered_candidates = self._filter_candidates(candidates, filters)
        
        results = []
        for doc_id in filtered_candidates:
            doc_metadata = self.metadata.get(doc_id, {})
            doc_len = doc_metadata.get('doc_len', 0) 
            
            doc_postings_subset = defaultdict(dict)
            for term in tokens:
                if doc_id in self.postings.get(term, {}):
                    doc_postings_subset[term][doc_id] = self.postings[term][doc_id]

            results.append({
                'doc_id': doc_id,
                'doc_len': doc_len,
                'metadata': doc_metadata,
                'postings': dict(doc_postings_subset)
            })

        return results

    def _filter_candidates(self, candidates: set, filters: Dict[str, Any]) -> set:
        """세그먼트의 metadata를 사용하여 후보 문서를 필터링합니다."""
        result = set()
        if not filters:
            return candidates
        
        for doc_id in candidates:
            meta = self.metadata.get(doc_id, {})
            # ... (이전에 InvertedIndex에 있던 필터링 로직)
            ok = True
            if 'language' in filters:
                if meta.get('language') != filters['language']:
                    ok = False
            # ... (나머지 필터 로직)
            if ok:
                result.add(doc_id)
        return result