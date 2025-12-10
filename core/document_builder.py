import time
from typing import Any, Dict
import pymysql

from models.document import Document

class DocumentBuilder:
    def __init__(self, host, user, password, db):
        try:
            self.conn = pymysql.connect(
                host=host,
                user=user,
                password=password,
                db=db,
                charset="utf8mb4",
                cursorclass=pymysql.cursors.DictCursor
            )
            self.conn.autocommit(True)
            print("[DB] Connection successful.")
        except Exception as e:
            print(f"[DocumentBuilder] DB connection error: {e}")
            raise e
        
    def fetch_from_db(self, limit: int = 1000, offset: int = 0):
        print(f"[DB] Fetching documents with LIMIT {limit} OFFSET {offset}...")
        sql = f"""
            SELECT 
                i.id AS issue_id,
                i.title AS issue_title,
                i.html_url AS issue_url,
                i.state,
                r.html_url AS repo_url,
                r.stars_count,
                r.id AS repo_id,
                r.full_name AS repo_full_name,
                r.description AS repo_description,
                r.main_language AS repo_main_language,
                l.name AS label_name
            FROM issue i
            JOIN repository r ON r.id = i.repository_id
            LEFT JOIN issue_label il ON il.issue_id = i.id
            LEFT JOIN label l ON l.id = il.label_id 
            LIMIT {limit} OFFSET {offset};
        """
        
        time.sleep(2)  # Simulate delay
        
        with self.conn.cursor() as cursor:
            cursor.execute(sql)
            rows = cursor.fetchall()
        
        print(f"[DB] Fetched {len(rows)} documents.")
        return rows
        # self.build_documents(rows)
    
    def build_documents(self, rows):
        docs = {}
        
        for row in rows:
            issue_id = row['issue_id']
            
            if issue_id not in docs:
                docs[issue_id] = {
                    "type": "issue",
                    "issue_id": issue_id,
                    "issue_title": row["issue_title"],
                    "issue_url": row["issue_url"],
                    "state": row["state"],
                    "repository_url": row["repo_url"],
                    "repo_id": row["repo_id"],
                    "repo_full_name": row["repo_full_name"],
                    "repo_description": row["repo_description"],
                    "repo_main_language": row["repo_main_language"],
                    "labels": []
                }
            
            if row['label_name']:
                docs[issue_id]['labels'].append({
                        "name": row['label_name']    
                    })
        
        return list(docs.values())

    def build_text(self, doc):
        label_names = [lbl.get('name', '') for lbl in doc.get("labels", [])]
        
        parts = [
            doc["repo_full_name"],
            doc["repo_description"] or "",
            doc["repo_main_language"] or "",
            doc["issue_title"] or "",
            " ".join(label_names)
        ]
        return " ".join(parts)
    
    def from_db_row(self, row) -> Document:
        text = f"{row['title']} {row['body']}"
        metadata = {
            "repo": row["repo"]
        }
        return Document(row["id"], text, metadata)