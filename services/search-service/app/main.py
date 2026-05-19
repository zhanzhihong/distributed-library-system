import grpc
from concurrent import futures
from elasticsearch import Elasticsearch
from kafka import KafkaConsumer, KafkaProducer
import json
import os
import threading
import search_pb2
import search_pb2_grpc
import time

class SearchServicer(search_pb2_grpc.SearchServiceServicer):
    def __init__(self):
        # 连接 Elasticsearch，重试直到成功
        while True:
            try:
                self.es = Elasticsearch(ES_HOST)
                if self.es.ping():
                    print("Connected to Elasticsearch")
                    break
            except Exception as e:
                print(f"Waiting for Elasticsearch... {e}")
                time.sleep(5)
        
        # 确保索引存在
        if not self.es.indices.exists(index=INDEX_NAME):
            self.es.indices.create(index=INDEX_NAME, body={...})
ES_HOST = os.getenv("ES_HOST", "http://elasticsearch:9200")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INDEX_NAME = "books"

class SearchServicer(search_pb2_grpc.SearchServiceServicer):
    def __init__(self):
        self.es = Elasticsearch(ES_HOST)
        # 确保索引存在
        if not self.es.indices.exists(index=INDEX_NAME):
            self.es.indices.create(index=INDEX_NAME, body={
                "mappings": {
                    "properties": {
                        "isbn": {"type": "keyword"},
                        "title": {"type": "text"},
                        "author": {"type": "text"},
                        "genre": {"type": "keyword"},
                        "year": {"type": "integer"}
                    }
                }
            })

    def SearchBooks(self, request, context):
        body = {
            "query": {
                "multi_match": {
                    "query": request.query,
                    "fields": ["title", "author", "genre"]
                }
            },
            "from": (request.page - 1) * request.size if request.page > 0 else 0,
            "size": request.size
        }
        res = self.es.search(index=INDEX_NAME, body=body)
        hits = res['hits']['hits']
        results = []
        for hit in hits:
            src = hit['_source']
            results.append(search_pb2.BookDocument(
                isbn=src.get('isbn', ''),
                title=src.get('title', ''),
                author=src.get('author', ''),
                genre=src.get('genre', ''),
                year=src.get('year', 0)
            ))
        total = res['hits']['total']['value']
        return search_pb2.SearchResponse(results=results, total=total)

    def IndexBook(self, request, context):
        try:
            doc = {
                "isbn": request.isbn,
                "title": request.title,
                "author": request.author,
                "genre": request.genre,
                "year": request.year
            }
            self.es.index(index=INDEX_NAME, id=request.isbn, body=doc, refresh=True)
            return search_pb2.IndexResponse(success=True, message="Indexed")
        except Exception as e:
            return search_pb2.IndexResponse(success=False, message=str(e))

def kafka_consumer_thread():
    """后台线程：消费 Kafka 消息并索引到 ES"""
    consumer = KafkaConsumer(
        'book-events',
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset='earliest',
        group_id='search-service',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    es = Elasticsearch(ES_HOST)
    for msg in consumer:
        event = msg.value
        if event.get('action') in ('book_added', 'book_updated'):
            doc = {
                "isbn": event['isbn'],
                "title": event.get('title', ''),
                "author": event.get('author', ''),
                "genre": event.get('genre', ''),
                "year": event.get('year', 0)
            }
            try:
                es.index(index=INDEX_NAME, id=doc['isbn'], body=doc, refresh=True)
                print(f"Indexed book {doc['isbn']}")
            except Exception as e:
                print(f"Failed to index: {e}")

def serve():
    # 启动 Kafka 消费者线程
    t = threading.Thread(target=kafka_consumer_thread, daemon=True)
    t.start()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    search_pb2_grpc.add_SearchServiceServicer_to_server(SearchServicer(), server)
    server.add_insecure_port('[::]:50052')
    server.start()
    print("Search gRPC server started on port 50052")
    server.wait_for_termination()

if __name__ == '__main__':
    serve()