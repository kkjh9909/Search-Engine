import threading
import time

from core.index_writer import IndexWriter
from core.segment.memory_buffer import MemoryBuffer
from core.segment.segment_manager import SegmentManager
from concurrent.futures import ThreadPoolExecutor

class SegmentScheduler:
    def __init__(self, index_writer: IndexWriter, segment_manager: SegmentManager,
                 memory_buffer: MemoryBuffer,
                 refresh_interval: float = 1.0, commit_interval: float = 60.0, merge_interval=1.0):
        self.buffer = memory_buffer
        self.segment_manager = segment_manager
        self.writer = index_writer

        self.refresh_interval = refresh_interval
        self.commit_interval = commit_interval
        self.merge_interval = merge_interval

        self.last_refresh_time = time.time()
        self.last_commit_time = time.time()
        self.last_merge = time.time()
        
        self.merge_executor = ThreadPoolExecutor(max_workers=2)
        self.running = True
        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()

    def _run_loop(self):
        while self.running:
            self.maybe_refresh()
            self.maybe_commit()
            self.maybe_merge()
            time.sleep(0.1)

    def maybe_refresh(self):
        now = time.time()

        buffer_count = self.writer.memory_buffer.get_count()

        if (now - self.last_refresh_time >= self.refresh_interval) or self.buffer.is_full():
            data = self.buffer.collect_data()
            if data:
                postings, metadata = data
                self.segment_manager.refresh(postings=postings, metadata=metadata)
                self.last_refresh_time = now
                print(f"[Scheduler] Refresh executed at {now}")

    def maybe_commit(self):
        """페이지 캐시 -> 물리 디스크 (Flush/Commit)"""
        now = time.time()
        # 조건: 커밋 주기가 되었을 때
        if now - self.last_commit_time >= self.commit_interval:
            self.segment_manager.commit()
            self.last_commit_time = now
            print(f"[Scheduler] Commit(Disk Flush) executed at {now}")

    def maybe_merge(self):
        now = time.time()
        if now - self.last_merge >= self.merge_interval:
            
            candidates = self.segment_manager.get_merge_candidates(min_segments=5)
            if candidates:
                self.merge_executor.submit(self.segment_manager.merge, candidates)
                print(f"[Scheduler] Merge start for {len(candidates)} segments")
                
            self.last_merge = now

    def stop(self):
        self.running = False
