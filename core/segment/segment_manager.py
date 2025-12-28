from __future__ import annotations

from collections import defaultdict
import json
import os
import threading
import time
from typing import Any, Dict, Tuple, List

from core.segment.segment_file_writer import SegmentFileWriter
from core.segment.segment_reader import SegmentReader

# Write system segment files
class SegmentManager:
    def __init__(self, file_writer: SegmentFileWriter):
        self.segment_counter = 0

        self.file_writer = file_writer
        self.active_segments: List[str] = []
        self.lock = threading.Lock()
        self.generation = 0

        self._recover_segments()

    def _recover_segments(self):
        print("[Recover] Recovering segments...")

        active_paths, generation = self.file_writer.read_latest_commit()

        self.active_segments = active_paths
        self.segment_counter = generation

        max_id = -1
        for path in active_paths:
            seg_id = int(path.split("_")[-1].split(".")[0])
            max_id = max(max_id, seg_id)

        self.segment_counter = max_id + 1

        print(f"[Recover] Complete loading segments {len(self.active_segments)} segments up to generation {generation}.")

    def flush(self, postings: Dict[str, Dict[int, int]], metadata: Dict[int, Dict[str, Any]]):
        path = self.file_writer.write_segment(
            segment_id=self.segment_counter,
            postings=postings,
            metadata=metadata
        )

        with self.lock:
            self.active_segments.append(path)
            self.segment_counter += 1
        self.commit()

        return path
          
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
            try:
                reader = SegmentReader(seg_path) 
                N_disk += len(reader.metadata)
                total_len_disk += sum(reader.metadata.get(doc_id, {}).get('doc_len', 0) for doc_id in reader.metadata)
                
                for term, postings_list in reader.postings.items():
                    df_disk[term] += len(postings_list)
            except Exception:
                continue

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

    def _build_inverted_index(self, buffer):
        postings = defaultdict(dict)
        metadata = {}

        for doc in buffer:
            doc_id = doc['id']
            tokens = doc['text'].split()
            metadata[doc_id] = {"doc_len": len(tokens)}

            for token in tokens:
                postings[token][doc_id] = postings[token].get(doc_id, 0) + 1

        return postings, metadata

    def refresh(self, buffer_data: List[Dict]):
        if not buffer_data:
            return

        postings, metadata = self._build_inverted_index(buffer_data)

        with self.lock:
            path = self.file_writer.write_segment_cache(
                segment_id=self.segment_counter,
                postings=postings,
                metadata=metadata
            )

            self.active_segments.append(path)
            self.segment_counter += 1

    def commit(self):
        segments_snapshot = None

        print(f"[SegmentManager] Committing {len(self.active_segments)} segments...")
        with self.lock:
            if not self.active_segments:
                return
            segments_snapshot = list(self.active_segments)
            self.generation += 1
            generation = self.generation

        self.file_writer.commit_metadata(
            segment_list=segments_snapshot,
            generation=generation
        )

    """머지 대상이 있는지 확인하고 리스트 반환"""
    def get_merge_candidates(self, min_segments=5):
        with self.lock:
            if len(self.active_segments) >= min_segments:
                return self.active_segments[:min_segments]
        return None

    def merge(self, segments_to_merge: List[str]):
        if not segments_to_merge:
            return

        merged_postings = {}
        merged_metadata = {}
        for seg_path in segments_to_merge:
            reader = SegmentReader(seg_path)
            for term, postings_list in reader.postings.items():
                merged_postings.setdefault(term, {}).update(postings_list)
            merged_metadata.update(reader.metadata)

        new_seg_path = self.file_writer.write_segment(
            segment_id=self.segment_counter,
            postings=merged_postings,
            metadata=merged_metadata
        )

        with self.lock:
            self.active_segments = [s for s in self.active_segments if s not in segments_to_merge]
            self.active_segments.append(new_seg_path)
            self.segment_counter += 1

        self.commit()

        for path in segments_to_merge:
            if os.path.exists(path):
                os.remove(path)

