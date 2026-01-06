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
        self.generation = generation

        max_id = -1
        for path in active_paths:
            filename = os.path.basename(path)
            parts = filename.replace(".json", "").split("_")
            for part in parts:
                if part.isdigit():
                    seg_id = int(part)
                    max_id = max(max_id, seg_id)
                    break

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
            op = doc.get('_op', 'upsert')
            
            if op == "delete":
                metadata[doc_id] = {"_op": "delete"}
                continue
            
            tokens = doc.get('text', "").split()
            metadata[doc_id] = {"doc_len": len(tokens), "_op": "upsert"}

            for token in tokens:
                postings[token][doc_id] = postings[token].get(doc_id, 0) + 1

        return postings, metadata

    def refresh(self, postings: Dict, metadata: Dict):
        if not postings or not metadata:
            return None

        with self.lock:
            path = self.file_writer.write_segment_cache(
                segment_id=self.segment_counter,
                postings=postings,
                metadata=metadata
            )

            self.active_segments.append(path)
            self.segment_counter += 1

            print(f"[SegmentManager] Refresh: New segment created at {path} (docs: {len(metadata)})")
            
            return path
    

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
    
    """
    가장 오래된 세그먼트 5개를 머지 후보로 반환
    TODO: 파일 크기 기반으로 개선 가능
    """
    def get_merge_candidates(self, min_segments=5):
        with self.lock:
            if len(self.active_segments) >= min_segments:
                candidates = self.active_segments[:min_segments]
                return candidates
                
        return []

    # def merge(self, segments_to_merge: List[str]):
    #     if not segments_to_merge:
    #         return

    #     merged_postings = {}
    #     merged_metadata = {}
        
    #     for seg_path in sorted(segments_to_merge):
    #         reader = SegmentReader(seg_path)
            
    #         for doc_id, meta in reader.metadata.items():
    #             if meta.get('_op') == "delete":
    #                 if doc_id in merged_metadata:
    #                     del merged_metadata[doc_id]
    #             else:
    #                 merged_metadata[doc_id] = meta
                    
    #         for term, postings_list in reader.postings.items():
    #             if term in merged_postings:
    #                 merged_postings[term] = {}
                    
    #             for doc_id, freq in postings_list.items():
    #                 if doc_id in merged_metadata:
    #                     merged_postings[term][doc_id] = freq
    #                 else:
    #                     if doc_id in merged_postings[term]:
    #                         del merged_postings[term][doc_id]
        
    #     merged_postings = {k: v for k, v in merged_postings.items() if v}
    def merge(self, segments_to_merge: List[str]):
        if not segments_to_merge:
            return

        temp_postings = {}
        merged_metadata = {}
        
        # 1. 모든 세그먼트의 메타데이터를 먼저 합쳐서 "최종 생존자 목록" 확정
        # sorted를 통해 최신 삭제 마커가 이전의 upsert를 덮어쓰도록 함
        for seg_path in sorted(segments_to_merge):
            reader = SegmentReader(seg_path)
            for doc_id, meta in reader.metadata.items():
                if meta.get('_op') == 'delete':
                    # 삭제 마커라면 생존자 목록에서 제거
                    if doc_id in merged_metadata:
                        del merged_metadata[doc_id]
                else:
                    # 일반 문서라면 생존자 목록에 추가/업데이트
                    merged_metadata[doc_id] = meta

        # 2. 생존자 목록에 있는 doc_id의 포스팅만 합침
        merged_postings = {}
        for seg_path in segments_to_merge:
            reader = SegmentReader(seg_path)
            for term, postings_list in reader.postings.items():
                if term not in merged_postings:
                    merged_postings[term] = {}
                
                for doc_id, freq in postings_list.items():
                    # 오직 '최종 생존자 목록'에 있는 문서만 새 역색인에 포함
                    if doc_id in merged_metadata:
                        merged_postings[term][doc_id] = freq

        # 3. 단어가 하나도 남지 않은 단어(term) 정리
        merged_postings = {k: v for k, v in merged_postings.items() if v}

        # --- 이후 쓰기 로직 ---
        new_seg_path = self.file_writer.write_segment(
            segment_id=self.segment_counter,
            postings=merged_postings,
            metadata=merged_metadata
        )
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

