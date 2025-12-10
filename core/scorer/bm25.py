
import math
from typing import Any, Dict, List


class BM25:
    def __init__(self, global_stats: Dict[str, Any], k1: float = 1.2, b: float = 0.75):
        self.k1 = k1
        self.b = b
        self.global_N = global_stats.get('N', 1) 
        self.global_avgdl = global_stats.get('avgdl', 1)
        self.global_df: Dict[str, int] = global_stats.get('df', {})
        self._idf_cache: Dict[str, float] = {}
        
    def _idf(self, term: str) -> float:
        if term in self._idf_cache:
            return self._idf_cache[term]
        df = self.global_df.get(term, 0)

        idf_val = math.log(1 + (self.global_N - df + 0.5) / (df + 0.5)) if self.global_N > 0 else 0.0
        self._idf_cache[term] = idf_val
        return idf_val

    def calculate_score(
        self, 
        tokens: List[str], 
        doc_id: int, 
        postings_for_doc: Dict[str, Dict[int, int]], # {term: {doc_id: tf}}
        doc_length: int
    ) -> float:
        score = 0.0
        for term in tokens:
            if doc_id not in postings_for_doc.get(term, {}):
                continue
            
            f = postings_for_doc[term][doc_id]
            idf = self._idf(term)
            
            denom = f + self.k1 * (1 - self.b + self.b * doc_length / self.global_avgdl)
            score += idf * (f * (self.k1 + 1)) / (denom if denom != 0 else 1)
        return score