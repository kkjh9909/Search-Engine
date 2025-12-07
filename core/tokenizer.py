import re
from typing import List

class Tokenizer:
    def __init__(self, mode: str = "simple"):
        self.mode = mode

    def tokenize(self, text: str) -> List[str]:
        text = text or ""
        text = text.lower()
        
        if self.mode == "simple":
            tokens = re.findall(r"\w+", text)
            return [t for t in tokens if len(t) > 1]
        elif self.mode == "ngram":
            t = re.sub(r"\s+", "", text)
            grams = [t[i:i+2] for i in range(len(t)-1)]
            return grams
        else:
            return re.findall(r"\w+", text)