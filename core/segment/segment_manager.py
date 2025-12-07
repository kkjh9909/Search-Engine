from __future__ import annotations

from collections import defaultdict
import json
import os
import threading
import time
from typing import Any, Dict, Tuple, List

# from core.inverted_indexer import InvertedIndexer
from core.segment.segment_reader import SegmentReader
from .segment_writer import SegmentWriter

class SegmentManager:
    def __init__(self):
        self.writer = SegmentWriter()
        self.segment_counter = 0
        
        self.active_segments: List[str] = []
        self.lock = threading.Lock()
        
        self.merge_thread = threading.Thread(target=self._merge_segments, daemon=True)
        self.merge_thread.start()

    def flush(self, postings: Dict[str, Dict[int, int]], metadata: Dict[int, Dict[str, Any]]) -> str:
        path = self.writer.write_segment(
            segment_id=self.segment_counter,
            postings=postings, 
            metadata=metadata
        )
        
        with self.lock:
            self.active_segments.append(path)
            self.segment_counter += 1
        
        return path
    
    def _merge_segments(self):
        MERGE_INTERVAL = 30
        
        MIN_SEGMENTS_TO_MERGE = 5
        while True:
            time.sleep(MERGE_INTERVAL)
            
            with self.lock:
                if len(self.active_segments) >= MIN_SEGMENTS_TO_MERGE:
                    segments_to_merge = self.active_segments[:MIN_SEGMENTS_TO_MERGE]
                else:
                    segments_to_merge = []
            
            if segments_to_merge:
                print(f"[Merge] Merging {len(segments_to_merge)} segments: {segments_to_merge}...")
                self._merge(segments_to_merge)
                
    def _merge(self, segments_to_merge: List[str]):
        merged_postings = {}
        merged_metadata = {}
        
        for seg_path in segments_to_merge:
            reader = SegmentReader(seg_path)
            
            for term, postings_list in reader.postings.items():
                if term not in merged_postings:
                    merged_postings[term] = {}
                
                merged_postings[term].update(postings_list)
                
            merged_metadata.update(reader.metadata)
            
        new_segment_id = self.segment_counter
        new_seg_path = self.writer.write_segment(
            segment_id=new_segment_id,
            postings=merged_postings,
            metadata=merged_metadata
        )
        
        with self.lock:
            self.active_segments = [
                seg for seg in self.active_segments if seg not in segments_to_merge
            ]
            self.active_segments.append(new_seg_path)
            
            self.segment_counter += 1

        for seg_path in segments_to_merge:
            try:
                os.remove(seg_path)
                print(f"[Merge] Successfully deleted old segment: {seg_path}")
            except OSError as e:
                print(f"[Merge Error] Failed to delete {seg_path}: {e}")

        print(f"[Merge] Completed. New segment created: {new_seg_path}")
          
    def multi_segment_search(self, tokens: List[str], filters: Dict[str, Any]) -> List[Dict[str, Any]]:
        all_raw_data = []
        
        with self.lock:
            segments_to_search = list(self.active_segments)
            
        for segment_path in segments_to_search:
            try:
                reader = SegmentReader(segment_path)
                segment_results = reader.search_segment(tokens, filters) 
                all_raw_data.extend(segment_results)
            except Exception as e:
                print(f"[Search Error] Failed to read segment {segment_path}: {e}")
                
        return all_raw_data
    
    def get_global_stats(self, mem_stats: Dict[str, Any]) -> Dict[str, Any]:
        N_mem = mem_stats['N_mem']
        total_len_mem = mem_stats['total_len_mem']
        df_mem = mem_stats['df_mem']

        N_disk = 0
        total_len_disk = 0
        df_disk = defaultdict(int)
        
        with self.lock:
            segments_to_check = list(self.active_segments)
        
        for seg_path in segments_to_check:
            # ⭐️ (가정) SegmentReader는 통계나 전체 데이터를 로드할 수 있습니다.
            # 효율을 위해 통계 파일(stats.json)을 별도로 관리하는 것이 좋지만, 
            # 여기서는 SegmentReader를 사용해 로드한다고 가정합니다.
            try:
                reader = SegmentReader(seg_path) 
                N_disk += len(reader.metadata)
                total_len_disk += sum(reader.metadata.get(doc_id, {}).get('doc_len', 0) for doc_id in reader.metadata)
                
                for term, postings_list in reader.postings.items():
                    df_disk[term] += len(postings_list)
            except Exception:
                continue

        # 3. 글로벌 통계 합산
        global_N = N_mem + N_disk
        global_total_len = total_len_mem + total_len_disk
        global_avgdl = (global_total_len / global_N) if global_N > 0 else 1
        
        global_df = df_disk
        for term, df in df_mem.items():
            global_df[term] += df
            
        return {
            'N': global_N,
            'avgdl': global_avgdl,
            'df': dict(global_df)
        }
