import hashlib
from bisect import bisect

class ClusterManager:
    def __init__(self, self_id: str, self_addr: str, virtual_nodes=10):
        self.self_id = self_id
        self.self_addr = self_addr
        self.nodes = set()
        self.ring = []
        self.virtual_nodes = virtual_nodes

    def _hash(self, key):
        return int(hashlib.md5(key.encode()).hexdigest(), 16)

    def add_node(self, node_addr):
        self.nodes.add(node_addr)
        for i in range(self.virtual_nodes):
            h = self._hash(f"{node_addr}:{i}")
            self.ring.append((h, node_addr))
        self.ring.sort()

    def remove_node(self, node_addr):
        self.nodes.remove(node_addr)
        self.ring = [item for item in self.ring if item[1] != node_addr]

    def get_node(self, doc_id):
        if not self.ring: return None
        h = self._hash(doc_id)
        idx = bisect(self.ring, (h, ""))
        if idx == len(self.ring): idx = 0
        return self.ring[idx][1]
    
    def is_self(self, node_addr: str):
        # return node_id == self.self_id
        return node_addr == self.self_addr
    
# cluster_manager = ClusterManager()