class Document:
    def __init__(self, doc_id: int, text: str, metadata: dict):
        self.doc_id = doc_id
        self.text = text
        self.metadata = metadata
