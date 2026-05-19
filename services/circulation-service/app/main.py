import grpc
from concurrent import futures
import psycopg2
import os
import time
import json
from datetime import datetime, timedelta
from kafka import KafkaProducer

import circulation_pb2
import circulation_pb2_grpc
import reservation_pb2
import reservation_pb2_grpc
import report_pb2
import report_pb2_grpc

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "library")
DB_USER = os.getenv("DB_USER", "libuser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "libpass")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

BORROW_LIMIT = 5
DUE_DAYS = 14
FINE_PER_DAY = 1.0

def beijing_now():
    return datetime.utcnow() + timedelta(hours=8)


class CirculationServicer(circulation_pb2_grpc.CirculationServiceServicer):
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

        self.producer = None
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print("Kafka producer connected")
        except Exception as e:
            print(f"Warning: Kafka not available, events will not be sent. Error: {e}")

    def _get_book_status(self, isbn):
        cur = self.conn.cursor()
        cur.execute("SELECT status FROM books WHERE isbn=%s", (isbn,))
        row = cur.fetchone()
        return row[0] if row else None

    def _get_user_borrow_count(self, user_id):
        cur = self.conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM borrowings WHERE user_id=%s AND status='borrowed'",
            (user_id,)
        )
        return cur.fetchone()[0]

    # ---------- 原有读者操作（保留，但前端不会直接调用） ----------
    def BorrowBook(self, request, context):
        if self._get_user_borrow_count(request.user_id) >= BORROW_LIMIT:
            return circulation_pb2.BorrowResponse(success=False, message="Borrow limit reached")
        status = self._get_book_status(request.isbn)
        if status is None:
            return circulation_pb2.BorrowResponse(success=False, message="Book not found")
        if status != 'available':
            return circulation_pb2.BorrowResponse(success=False, message="Book is not available")
        due_date = beijing_now() + timedelta(days=DUE_DAYS)
        cur = self.conn.cursor()
        cur.execute(
            "INSERT INTO borrowings (user_id, isbn, due_date) VALUES (%s, %s, %s)",
            (request.user_id, request.isbn, due_date)
        )
        cur.execute("UPDATE books SET status='borrowed' WHERE isbn=%s", (request.isbn,))
        return circulation_pb2.BorrowResponse(
            success=True, message="Book borrowed successfully",
            due_date=due_date.strftime("%Y-%m-%d %H:%M:%S")
        )

    def ReturnBook(self, request, context):
        cur = self.conn.cursor()
        cur.execute(
            "SELECT id, due_date FROM borrowings WHERE user_id=%s AND isbn=%s AND status='borrowed'",
            (request.user_id, request.isbn)
        )
        row = cur.fetchone()
        if not row:
            return circulation_pb2.ReturnResponse(success=False, message="No active borrowing found")
        borrow_id, due_date = row
        return_date = beijing_now()
        fine = 0.0
        if return_date > due_date:
            days_late = (return_date - due_date).days
            fine = round(days_late * FINE_PER_DAY, 2)
        cur.execute(
            "UPDATE borrowings SET return_date=%s, status='returned', fine=%s WHERE id=%s",
            (return_date, fine, borrow_id)
        )
        cur.execute("UPDATE books SET status='available' WHERE isbn=%s", (request.isbn,))

        if self.producer:
            event = {"action": "book_returned", "isbn": request.isbn, "user_id": request.user_id}
            try:
                self.producer.send('book-events', event)
                self.producer.flush()
            except Exception as e:
                print(f"Failed to send Kafka event: {e}")

        # 通知预约服务
        try:
            res_channel = grpc.insecure_channel('reservation-service:50055')
            res_stub = reservation_pb2_grpc.ReservationServiceStub(res_channel)
            check_resp = res_stub.CheckAndNotify(
                reservation_pb2.CheckRequest(isbn=request.isbn)
            )
        except Exception as e:
            print(f"Failed to call reservation-service: {e}")

        return circulation_pb2.ReturnResponse(
            success=True,
            message=f"Book returned. Fine: {fine}" if fine > 0 else "Book returned successfully",
            fine=fine
        )

    def RenewBook(self, request, context):
        cur = self.conn.cursor()
        cur.execute(
            "SELECT id, due_date FROM borrowings WHERE user_id=%s AND isbn=%s AND status='borrowed'",
            (request.user_id, request.isbn)
        )
        row = cur.fetchone()
        if not row:
            return circulation_pb2.RenewResponse(success=False, message="No active borrowing found")
        borrow_id, old_due = row
        new_due = beijing_now() + timedelta(days=DUE_DAYS)
        cur.execute("UPDATE borrowings SET due_date=%s WHERE id=%s", (new_due, borrow_id))
        return circulation_pb2.RenewResponse(
            success=True, message="Book renewed",
            new_due_date=new_due.strftime("%Y-%m-%d %H:%M:%S")
        )

    def GetBorrowingHistory(self, request, context):
        offset = (request.page - 1) * request.size if request.page > 0 else 0
        cur = self.conn.cursor()
        cur.execute(
            "SELECT id, user_id, isbn, borrow_date, due_date, return_date, status "
            "FROM borrowings WHERE user_id=%s ORDER BY borrow_date DESC LIMIT %s OFFSET %s",
            (request.user_id, request.size, offset)
        )
        rows = cur.fetchall()
        records = []
        for r in rows:
            records.append(circulation_pb2.BorrowRecord(
                id=str(r[0]), user_id=str(r[1]), isbn=r[2],
                borrow_date=r[3].strftime("%Y-%m-%d %H:%M:%S") if r[3] else "",
                due_date=r[4].strftime("%Y-%m-%d %H:%M:%S") if r[4] else "",
                return_date=r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else "",
                status=r[6]
            ))
        cur.execute("SELECT COUNT(*) FROM borrowings WHERE user_id=%s", (request.user_id,))
        total = cur.fetchone()[0]
        return circulation_pb2.HistoryResponse(records=records, total=total)

    # ---------- 新增管理员专用操作 ----------
    def AdminBorrowBook(self, request, context):
        """管理员发放图书：创建借阅记录，并直接标记关联预约已完成"""
        try:
            cur = self.conn.cursor()
            book_status = self._get_book_status(request.isbn)
            if book_status is None:
                return circulation_pb2.BorrowResponse(success=False, message="Book not found")
            if book_status != 'available':
                return circulation_pb2.BorrowResponse(success=False, message="Book is not available")

            user_borrow_count = self._get_user_borrow_count(request.user_id)
            if user_borrow_count >= BORROW_LIMIT:
                return circulation_pb2.BorrowResponse(success=False, message="Borrow limit reached")

            due_days = request.due_days if request.due_days > 0 else DUE_DAYS
            due_date = beijing_now() + timedelta(days=due_days)

            cur.execute(
                "INSERT INTO borrowings (user_id, isbn, due_date) VALUES (%s, %s, %s) RETURNING id",
                (request.user_id, request.isbn, due_date)
            )
            borrow_id = cur.fetchone()[0]
            cur.execute("UPDATE books SET status='borrowed' WHERE isbn=%s", (request.isbn,))

            # 直接通过数据库更新预约状态（不再依赖 reservation-service 的 gRPC）
            if request.reservation_id:
                cur.execute(
                    "UPDATE reservations SET status='fulfilled', fulfilled_at=NOW() WHERE id=%s AND status='waiting'",
                    (request.reservation_id,)
                )
                if cur.rowcount > 0:
                    print(f"Reservation {request.reservation_id} marked as fulfilled")
                else:
                    print(f"Reservation {request.reservation_id} not found or already processed")

            # 发送 Kafka 事件（可选）
            if self.producer:
                event = {"action": "book_issued", "isbn": request.isbn, "user_id": request.user_id}
                try:
                    self.producer.send('book-events', event)
                except Exception as e:
                    print(f"Failed to send Kafka event: {e}")

            return circulation_pb2.BorrowResponse(
                success=True,
                message="Book issued by admin",
                due_date=due_date.strftime("%Y-%m-%d %H:%M:%S")
            )
        except psycopg2.Error as e:
            return circulation_pb2.BorrowResponse(success=False, message=str(e))

    def AdminReturnBook(self, request, context):
        """管理员归还图书：指定读者ID和ISBN，归还对应的借阅记录"""
        try:
            cur = self.conn.cursor()
            cur.execute(
                "SELECT id, due_date FROM borrowings WHERE user_id=%s AND isbn=%s AND status='borrowed' ORDER BY borrow_date DESC LIMIT 1",
                (request.user_id, request.isbn)
            )
            row = cur.fetchone()
            if not row:
                return circulation_pb2.ReturnResponse(
                    success=False, message="No active borrowing found for this user and ISBN"
                )
            borrow_id, due_date = row
            return_date = beijing_now()
            fine = 0.0
            if return_date > due_date:
                days_late = (return_date - due_date).days
                fine = round(days_late * FINE_PER_DAY, 2)

            cur.execute(
                "UPDATE borrowings SET return_date=%s, status='returned', fine=%s WHERE id=%s",
                (return_date, fine, borrow_id)
            )
            cur.execute("UPDATE books SET status='available' WHERE isbn=%s", (request.isbn,))

            if self.producer:
                event = {"action": "book_returned", "isbn": request.isbn, "user_id": request.user_id}
                try:
                    self.producer.send('book-events', event)
                    self.producer.flush()
                except Exception as e:
                    print(f"Failed to send Kafka event: {e}")

            # 通知预约服务
            try:
                res_channel = grpc.insecure_channel('reservation-service:50055')
                res_stub = reservation_pb2_grpc.ReservationServiceStub(res_channel)
                check_resp = res_stub.CheckAndNotify(
                    reservation_pb2.CheckRequest(isbn=request.isbn)
                )
            except Exception as e:
                print(f"Failed to call reservation-service: {e}")

            return circulation_pb2.ReturnResponse(
                success=True,
                message=f"Book returned by admin. Fine: {fine}" if fine > 0 else "Book returned by admin",
                fine=fine
            )
        except psycopg2.Error as e:
            return circulation_pb2.ReturnResponse(success=False, message=str(e))

    def AdminGetBorrowingHistory(self, request, context):
        """管理员获取借阅历史（可指定用户或全部）"""
        offset = (request.page - 1) * request.size if request.page > 0 else 0
        cur = self.conn.cursor()
        if request.user_id:
            cur.execute(
                "SELECT id, user_id, isbn, borrow_date, due_date, return_date, status "
                "FROM borrowings WHERE user_id=%s ORDER BY borrow_date DESC LIMIT %s OFFSET %s",
                (request.user_id, request.size, offset)
            )
        else:
            cur.execute(
                "SELECT id, user_id, isbn, borrow_date, due_date, return_date, status "
                "FROM borrowings ORDER BY borrow_date DESC LIMIT %s OFFSET %s",
                (request.size, offset)
            )
        rows = cur.fetchall()
        records = [circulation_pb2.BorrowRecord(
            id=str(r[0]), user_id=str(r[1]), isbn=r[2],
            borrow_date=r[3].strftime("%Y-%m-%d %H:%M:%S") if r[3] else "",
            due_date=r[4].strftime("%Y-%m-%d %H:%M:%S") if r[4] else "",
            return_date=r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else "",
            status=r[6]
        ) for r in rows]

        if request.user_id:
            cur.execute("SELECT COUNT(*) FROM borrowings WHERE user_id=%s", (request.user_id,))
        else:
            cur.execute("SELECT COUNT(*) FROM borrowings")
        total = cur.fetchone()[0]
        return circulation_pb2.HistoryResponse(records=records, total=total)

    # ---------- 新增归还申请相关方法 ----------
    def RequestReturn(self, request, context):
        """读者申请归还图书"""
        cur = self.conn.cursor()
        # 查找该用户当前借阅且未申请过归还的记录
        cur.execute("""
            SELECT b.id FROM borrowings b
            LEFT JOIN return_requests rr ON b.id = rr.borrow_id AND rr.status = 'pending'
            WHERE b.user_id=%s AND b.isbn=%s AND b.status='borrowed' AND rr.id IS NULL
            ORDER BY b.borrow_date DESC LIMIT 1
        """, (request.user_id, request.isbn))
        row = cur.fetchone()
        if not row:
            return circulation_pb2.RequestReturnResponse(
                success=False, message="No eligible borrowing found or already requested"
            )
        borrow_id = row[0]
        cur.execute(
            "INSERT INTO return_requests (user_id, isbn, borrow_id) VALUES (%s,%s,%s) RETURNING id",
            (request.user_id, request.isbn, borrow_id)
        )
        req_id = cur.fetchone()[0]
        return circulation_pb2.RequestReturnResponse(
            success=True, message="Return request submitted", request_id=str(req_id)
        )

    def GetReturnRequests(self, request, context):
        """管理员获取归还请求列表"""
        offset = (request.page - 1) * request.size if request.page > 0 else 0
        cur = self.conn.cursor()
        query = "SELECT id, user_id, isbn, borrow_id, status, created_at FROM return_requests"
        params = []
        if request.status:
            query += " WHERE status = %s"
            params.append(request.status)
        query += " ORDER BY created_at DESC LIMIT %s OFFSET %s"
        params.extend([request.size, offset])
        cur.execute(query, params)
        rows = cur.fetchall()
        records = []
        for r in rows:
            records.append(circulation_pb2.ReturnRequestRecord(
                id=str(r[0]), user_id=str(r[1]), isbn=r[2], borrow_id=str(r[3]),
                status=r[4], created_at=r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else ""
            ))
        # 总数
        count_query = "SELECT COUNT(*) FROM return_requests"
        if request.status:
            count_query += " WHERE status = %s"
            cur.execute(count_query, (request.status,) if request.status else ())
        else:
            cur.execute(count_query)
        total = cur.fetchone()[0]
        return circulation_pb2.ReturnRequestsResponse(requests=records, total=total)

    def ApproveReturn(self, request, context):
        """管理员同意归还，执行实际归还操作并标记请求为approved"""
        try:
            cur = self.conn.cursor()
            # 查找请求
            cur.execute(
                "SELECT user_id, isbn, borrow_id FROM return_requests WHERE id=%s AND status='pending'",
                (request.request_id,)
            )
            req = cur.fetchone()
            if not req:
                return circulation_pb2.ApproveReturnResponse(
                    success=False, message="Request not found or already processed"
                )
            user_id, isbn, borrow_id = req[0], req[1], req[2]

            # 执行归还操作
            cur.execute("SELECT id, due_date FROM borrowings WHERE id=%s AND status='borrowed'", (borrow_id,))
            row = cur.fetchone()
            if not row:
                return circulation_pb2.ApproveReturnResponse(
                    success=False, message="Borrowing record not found or already returned"
                )
            bid, due_date = row
            return_date = beijing_now()
            fine = 0.0
            if return_date > due_date:
                days_late = (return_date - due_date).days
                fine = round(days_late * FINE_PER_DAY, 2)
            cur.execute(
                "UPDATE borrowings SET return_date=%s, status='returned', fine=%s WHERE id=%s",
                (return_date, fine, bid)
            )
            cur.execute("UPDATE books SET status='available' WHERE isbn=%s", (isbn,))

            # 更新请求状态
            cur.execute(
                "UPDATE return_requests SET status='approved', approved_at=NOW() WHERE id=%s",
                (request.request_id,)
            )

            # 可选：Kafka通知、预约通知等可在此添加

            return circulation_pb2.ApproveReturnResponse(
                success=True, message="Return approved", fine=fine
            )
        except psycopg2.Error as e:
            return circulation_pb2.ApproveReturnResponse(success=False, message=str(e))


class ReportServicer(report_pb2_grpc.ReportServiceServicer):
    def __init__(self, conn):
        self.conn = conn

    def GetFinesReport(self, request, context):
        cur = self.conn.cursor()
        cur.execute("""
            SELECT b.user_id, u.email, COALESCE(SUM(b.fine), 0) as total_fine
            FROM borrowings b
            JOIN users u ON b.user_id = u.id
            GROUP BY b.user_id, u.email
            ORDER BY total_fine DESC
        """)
        rows = cur.fetchall()
        records = [report_pb2.FinesRecord(user_id=str(r[0]), email=r[1], total_fine=r[2]) for r in rows]
        return report_pb2.FinesResponse(records=records)

    def RecordVisit(self, request, context):
        cur = self.conn.cursor()
        cur.execute("INSERT INTO visits (user_id) VALUES (%s)", (request.user_id,))
        return report_pb2.VisitResponse(success=True)

    def GetVisitReport(self, request, context):
        cur = self.conn.cursor()
        query = """
            SELECT visit_time::date as date, COUNT(*) as count
            FROM visits
            WHERE visit_time BETWEEN %s AND %s
            GROUP BY date ORDER BY date
        """
        start = request.start_date + ' 00:00:00'
        end = request.end_date + ' 23:59:59'
        cur.execute(query, (start, end))
        rows = cur.fetchall()
        records = [report_pb2.VisitRecord(date=str(r[0]), count=r[1]) for r in rows]
        return report_pb2.VisitReportResponse(daily_visits=records)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    circ_servicer = CirculationServicer()
    circulation_pb2_grpc.add_CirculationServiceServicer_to_server(circ_servicer, server)

    report_servicer = ReportServicer(circ_servicer.conn)
    report_pb2_grpc.add_ReportServiceServicer_to_server(report_servicer, server)

    server.add_insecure_port('[::]:50054')
    server.start()
    print("Circulation & Report gRPC server started on port 50054")
    server.wait_for_termination()


if __name__ == '__main__':
    serve()