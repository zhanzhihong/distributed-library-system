import grpc
from concurrent import futures
import psycopg2
import os
import time
from kafka import KafkaProducer
import json

import catalog_pb2
import catalog_pb2_grpc

# Kafka 生产者（若 Kafka 不可用，生产消息会失败但不影响主流程）
producer = None
try:
    producer = KafkaProducer(
        bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
except Exception as e:
    print(f"Warning: Kafka producer initialization failed: {e}")

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "library")
DB_USER = os.getenv("DB_USER", "libuser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "libpass")


class CatalogServicer(catalog_pb2_grpc.CatalogServiceServicer):
    def __init__(self):
        while True:
            try:
                self.conn = psycopg2.connect(
                    host=DB_HOST, port=DB_PORT, database=DB_NAME,
                    user=DB_USER, password=DB_PASSWORD
                )
                self.conn.autocommit = True
                break
            except psycopg2.OperationalError:
                print("Waiting for database...")
                time.sleep(2)

    def AddBook(self, request, context):
        try:
            cur = self.conn.cursor()
            cur.execute(
                "INSERT INTO books (isbn, title, author, genre, year, status, location) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (request.isbn, request.title, request.author,
                 request.genre, request.year, "available",
                 request.location if hasattr(request, 'location') else "")
            )
            # 发送 Kafka 事件（只在不影响主流程的情况下）
            if producer:
                event = {
                    "action": "book_added",
                    "isbn": request.isbn,
                    "title": request.title,
                    "author": request.author,
                    "genre": request.genre,
                    "year": request.year,
                    "location": request.location if hasattr(request, 'location') else ""
                }
                producer.send('book-events', event)
            return catalog_pb2.AddBookResponse(success=True, message="Book added successfully")
        except psycopg2.Error as e:
            return catalog_pb2.AddBookResponse(success=False, message=str(e))

    def GetBook(self, request, context):
        cur = self.conn.cursor()
        cur.execute(
            "SELECT isbn, title, author, genre, year, status, location "
            "FROM books WHERE isbn=%s",
            (request.isbn,)
        )
        row = cur.fetchone()
        if row:
            return catalog_pb2.Book(
                isbn=row[0], title=row[1], author=row[2],
                genre=row[3], year=row[4], status=row[5],
                location=row[6] if len(row) > 6 else ""
            )
        else:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("Book not found")
            return catalog_pb2.Book()

    def ListBooks(self, request, context):
        cur = self.conn.cursor()
        cur.execute(
            "SELECT isbn, title, author, genre, year, status, location "
            "FROM books LIMIT 100"
        )
        rows = cur.fetchall()
        return catalog_pb2.BookList(books=[
            catalog_pb2.Book(
                isbn=r[0], title=r[1], author=r[2],
                genre=r[3], year=r[4], status=r[5],
                location=r[6] if len(r) > 6 else ""
            ) for r in rows
        ])

    def UpdateBook(self, request, context):
        try:
            cur = self.conn.cursor()
            cur.execute(
                "UPDATE books SET title=%s, author=%s, genre=%s, "
                "year=%s, status=%s, location=%s WHERE isbn=%s",
                (request.title, request.author, request.genre,
                 request.year, request.status,
                 request.location if hasattr(request, 'location') else "",
                 request.isbn)
            )
            if cur.rowcount == 0:
                return catalog_pb2.AddBookResponse(success=False, message="Book not found")
            return catalog_pb2.AddBookResponse(success=True, message="Book updated successfully")
        except psycopg2.Error as e:
            return catalog_pb2.AddBookResponse(success=False, message=str(e))

    def DeleteBook(self, request, context):
        try:
            cur = self.conn.cursor()
            cur.execute("DELETE FROM books WHERE isbn=%s", (request.isbn,))
            if cur.rowcount == 0:
                return catalog_pb2.AddBookResponse(success=False, message="Book not found")
            return catalog_pb2.AddBookResponse(success=True, message="Book deleted successfully")
        except psycopg2.Error as e:
            return catalog_pb2.AddBookResponse(success=False, message=str(e))


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    catalog_pb2_grpc.add_CatalogServiceServicer_to_server(CatalogServicer(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    print("Catalog gRPC server started on port 50051")
    server.wait_for_termination()


if __name__ == '__main__':
    serve()