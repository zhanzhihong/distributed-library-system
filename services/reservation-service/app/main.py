import grpc
from concurrent import futures
import psycopg2
import os
import time
import json
import threading
from kafka import KafkaConsumer

import reservation_pb2
import reservation_pb2_grpc

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "library")
DB_USER = os.getenv("DB_USER", "libuser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "libpass")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

RESERVATION_EXPIRE_DAYS = 7


class ReservationServicer(reservation_pb2_grpc.ReservationServiceServicer):
    def __init__(self):
        # 连接数据库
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

    def Reserve(self, request, context):
        cur = self.conn.cursor()
        # 检查图书是否存在，并且不处于维护等特殊状态（这里只排除 maintenance）
        cur.execute("SELECT status FROM books WHERE isbn=%s", (request.isbn,))
        row = cur.fetchone()
        if not row:
            return reservation_pb2.ReserveResponse(success=False, message="Book not found")
        if row[0] == 'maintenance':
            return reservation_pb2.ReserveResponse(success=False, message="Book is under maintenance, cannot reserve")

        # 检查同一用户是否已有等待中的预约
        cur.execute("SELECT id FROM reservations WHERE isbn=%s AND user_id=%s AND status='waiting'",
                    (request.isbn, request.user_id))
        if cur.fetchone():
            return reservation_pb2.ReserveResponse(success=False, message="Already reserved")

        # 创建预约
        cur.execute("INSERT INTO reservations (user_id, isbn) VALUES (%s, %s) RETURNING id",
                    (request.user_id, request.isbn))
        resid = cur.fetchone()[0]
        return reservation_pb2.ReserveResponse(success=True, message="Reservation created", reservation_id=str(resid))

    def CancelReservation(self, request, context):
        cur = self.conn.cursor()
        cur.execute("SELECT id FROM reservations WHERE id=%s AND user_id=%s AND status='waiting'",
                    (request.reservation_id, request.user_id))
        if not cur.fetchone():
            return reservation_pb2.CancelResponse(success=False, message="Reservation not found or not waiting")
        cur.execute("UPDATE reservations SET status='cancelled' WHERE id=%s", (request.reservation_id,))
        return reservation_pb2.CancelResponse(success=True, message="Reservation cancelled")

    def GetUserReservations(self, request, context):
        offset = (request.page - 1) * request.size if request.page > 0 else 0
        cur = self.conn.cursor()
        cur.execute(
            "SELECT id, user_id, isbn, status, created_at, fulfilled_at FROM reservations "
            "WHERE user_id=%s ORDER BY created_at DESC LIMIT %s OFFSET %s",
            (request.user_id, request.size, offset)
        )
        rows = cur.fetchall()
        records = []
        for r in rows:
            records.append(reservation_pb2.ReservationRecord(
                id=str(r[0]), user_id=str(r[1]), isbn=r[2], status=r[3],
                created_at=r[4].strftime("%Y-%m-%d %H:%M:%S") if r[4] else "",
                fulfilled_at=r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else ""
            ))
        cur.execute("SELECT COUNT(*) FROM reservations WHERE user_id=%s", (request.user_id,))
        total = cur.fetchone()[0]
        return reservation_pb2.UserReservationsResponse(reservations=records, total=total)

    def CheckAndNotify(self, request, context):
        """查询该ISBN最早的等待预约，标记为 fulfilled，打印通知"""
        cur = self.conn.cursor()
        cur.execute(
            "SELECT id, user_id FROM reservations WHERE isbn=%s AND status='waiting' ORDER BY created_at ASC LIMIT 1",
            (request.isbn,)
        )
        row = cur.fetchone()
        if row:
            resid, user_id = row
            cur.execute("UPDATE reservations SET status='fulfilled', fulfilled_at=NOW() WHERE id=%s", (resid,))
            print(f"通知用户 {user_id}：您预约的图书 {request.isbn} 已可借阅。")
            return reservation_pb2.CheckResponse(notified=True)
        return reservation_pb2.CheckResponse(notified=False)

    # ---------- 新增管理员方法 ----------
    def AdminGetReservations(self, request, context):
        """管理员获取所有预约，可按状态过滤"""
        query = "SELECT id, user_id, isbn, status, created_at, fulfilled_at FROM reservations"
        params = []
        if request.status:
            query += " WHERE status = %s"
            params.append(request.status)
        query += " ORDER BY created_at DESC"
        if request.page > 0 and request.size > 0:
            offset = (request.page - 1) * request.size
            query += " LIMIT %s OFFSET %s"
            params.extend([request.size, offset])

        cur = self.conn.cursor()
        cur.execute(query, params)
        rows = cur.fetchall()
        records = []
        for r in rows:
            records.append(reservation_pb2.ReservationRecord(
                id=str(r[0]), user_id=str(r[1]), isbn=r[2], status=r[3],
                created_at=r[4].strftime("%Y-%m-%d %H:%M:%S") if r[4] else "",
                fulfilled_at=r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else ""
            ))

        # 总数
        count_query = "SELECT COUNT(*) FROM reservations"
        if request.status:
            count_query += " WHERE status = %s"
            cur.execute(count_query, (request.status,))
        else:
            cur.execute(count_query)
        total = cur.fetchone()[0]

        return reservation_pb2.UserReservationsResponse(reservations=records, total=total)

    def FulfillReservation(self, request, context):
        """管理员标记指定预约为已完成"""
        cur = self.conn.cursor()
        cur.execute(
            "UPDATE reservations SET status='fulfilled', fulfilled_at=NOW() WHERE id=%s AND status='waiting'",
            (request.reservation_id,)
        )
        if cur.rowcount == 0:
            return reservation_pb2.FulfillResponse(success=False)
        return reservation_pb2.FulfillResponse(success=True)


def kafka_consumer_thread():
    """后台线程：消费还书事件，自动处理预约通知"""
    try:
        consumer = KafkaConsumer(
            'book-events',
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id='reservation-service',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
    except Exception as e:
        print(f"Warning: Kafka consumer failed: {e}. Reservation notifications disabled.")
        return

    servicer = ReservationServicer()
    for msg in consumer:
        event = msg.value
        if event.get('action') == 'book_returned':
            isbn = event.get('isbn')
            servicer.CheckAndNotify(reservation_pb2.CheckRequest(isbn=isbn), None)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    reservation_pb2_grpc.add_ReservationServiceServicer_to_server(
        ReservationServicer(), server
    )
    server.add_insecure_port('[::]:50055')
    server.start()
    print("Reservation gRPC server started on port 50055")

    # Kafka 消费者线程（不阻塞主线程）
    t = threading.Thread(target=kafka_consumer_thread, daemon=True)
    t.start()

    server.wait_for_termination()


if __name__ == '__main__':
    serve()