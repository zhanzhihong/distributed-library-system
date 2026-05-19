import os
import uvicorn
from fastapi import FastAPI, HTTPException, Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.middleware.cors import CORSMiddleware
import grpc
import jwt

import catalog_pb2
import catalog_pb2_grpc
import search_pb2
import search_pb2_grpc
import auth_pb2
import auth_pb2_grpc
import circulation_pb2
import circulation_pb2_grpc
import reservation_pb2
import reservation_pb2_grpc
import report_pb2
import report_pb2_grpc

# ---------- 环境变量 ----------
AUTH_GRPC_ADDR = os.getenv("AUTH_GRPC_ADDR", "auth-service:50053")
JWT_SECRET = os.getenv("JWT_SECRET", "supersecret")
CATALOG_GRPC_ADDR = os.getenv("CATALOG_GRPC_ADDR", "catalog-service:50051")
SEARCH_GRPC_ADDR = os.getenv("SEARCH_GRPC_ADDR", "search-service:50052")
CIRCULATION_GRPC_ADDR = os.getenv("CIRCULATION_GRPC_ADDR", "circulation-service:50054")
RESERVATION_GRPC_ADDR = os.getenv("RESERVATION_GRPC_ADDR", "reservation-service:50055")
REPORT_GRPC_ADDR = os.getenv("REPORT_GRPC_ADDR", "circulation-service:50054")

# ---------- 认证 ----------
security = HTTPBearer()

def verify_token(credentials: HTTPAuthorizationCredentials = Depends(security)):
    token = credentials.credentials
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=["HS256"])
        return payload
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid token")

app = FastAPI(title="Library Gateway (Physical Circulation)")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------- gRPC 客户端构造 ----------
def get_catalog_stub():
    channel = grpc.insecure_channel(CATALOG_GRPC_ADDR)
    return catalog_pb2_grpc.CatalogServiceStub(channel)

def get_search_stub():
    channel = grpc.insecure_channel(SEARCH_GRPC_ADDR)
    return search_pb2_grpc.SearchServiceStub(channel)

def get_auth_stub():
    channel = grpc.insecure_channel(AUTH_GRPC_ADDR)
    return auth_pb2_grpc.AuthServiceStub(channel)

def get_circulation_stub():
    channel = grpc.insecure_channel(CIRCULATION_GRPC_ADDR)
    return circulation_pb2_grpc.CirculationServiceStub(channel)

def get_reservation_stub():
    channel = grpc.insecure_channel(RESERVATION_GRPC_ADDR)
    return reservation_pb2_grpc.ReservationServiceStub(channel)

def get_report_stub():
    channel = grpc.insecure_channel(REPORT_GRPC_ADDR)
    return report_pb2_grpc.ReportServiceStub(channel)

# ---------- 基础接口 ----------
@app.get("/")
def health():
    return {"status": "ok"}

@app.get("/me")
def get_current_user(user: dict = Depends(verify_token)):
    stub = get_auth_stub()
    resp = stub.GetUserInfo(auth_pb2.UserInfoRequest(user_id=user['user_id']))
    return {"user_id": resp.user_id, "role": resp.role, "card_number": resp.card_number}

# ---------- 图书管理 ----------
@app.post("/books")
def add_book(isbn: str, title: str, author: str = "", genre: str = "", year: int = 0, location: str = ""):
    stub = get_catalog_stub()
    try:
        response = stub.AddBook(catalog_pb2.Book(
            isbn=isbn, title=title, author=author, genre=genre, year=year, location=location
        ))
        if response.success:
            return {"message": response.message}
        else:
            raise HTTPException(status_code=400, detail=response.message)
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/books/{isbn}")
def get_book(isbn: str):
    stub = get_catalog_stub()
    try:
        book = stub.GetBook(catalog_pb2.BookRequest(isbn=isbn))
        if not book.isbn:
            raise HTTPException(status_code=404, detail="Book not found")
        return {
            "isbn": book.isbn,
            "title": book.title,
            "author": book.author,
            "genre": book.genre,
            "year": book.year,
            "status": book.status,
            "location": book.location
        }
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/books")
def list_books():
    stub = get_catalog_stub()
    try:
        response = stub.ListBooks(catalog_pb2.Empty())
        return [{
            "isbn": b.isbn,
            "title": b.title,
            "author": b.author,
            "genre": b.genre,
            "year": b.year,
            "status": b.status,
            "location": b.location
        } for b in response.books]
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.put("/books/{isbn}")
def update_book(
    isbn: str,
    title: str,
    author: str = "",
    genre: str = "",
    year: int = 0,
    status: str = "available",
    location: str = "",
    user: dict = Depends(verify_token)
):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Only librarians can update books")
    stub = get_catalog_stub()
    try:
        resp = stub.UpdateBook(catalog_pb2.Book(
            isbn=isbn, title=title, author=author, genre=genre,
            year=year, status=status, location=location
        ))
        if resp.success:
            return {"message": resp.message}
        else:
            raise HTTPException(status_code=400, detail=resp.message)
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/books/{isbn}")
def delete_book(isbn: str, user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Only librarians can delete books")
    stub = get_catalog_stub()
    try:
        resp = stub.DeleteBook(catalog_pb2.BookRequest(isbn=isbn))
        if resp.success:
            return {"message": resp.message}
        else:
            raise HTTPException(status_code=400, detail=resp.message)
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

# ---------- 搜索 ----------
@app.post("/search")
def search_books(query: str, page: int = 1, size: int = 10):
    stub = get_search_stub()
    try:
        resp = stub.SearchBooks(search_pb2.SearchRequest(query=query, page=page, size=size))
        results = [{
            "isbn": r.isbn,
            "title": r.title,
            "author": r.author,
            "genre": r.genre,
            "year": r.year
        } for r in resp.results]
        return {"total": resp.total, "results": results}
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

# ---------- 认证 ----------
@app.post("/auth/register")
def register(email: str, password: str, full_name: str = ""):
    stub = get_auth_stub()
    try:
        resp = stub.Register(auth_pb2.RegisterRequest(email=email, password=password, full_name=full_name))
        if resp.success:
            return {"access_token": resp.access_token, "message": resp.message}
        else:
            raise HTTPException(status_code=400, detail=resp.message)
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/auth/login")
def login(email: str, password: str):
    stub = get_auth_stub()
    try:
        resp = stub.Login(auth_pb2.LoginRequest(email=email, password=password))
        if resp.success:
            return {"access_token": resp.access_token, "message": resp.message}
        else:
            raise HTTPException(status_code=401, detail=resp.message)
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

# ---------- 读者预约 ----------
@app.post("/reserve")
def reserve_book(isbn: str, needed_date: str = "", user=Depends(verify_token)):
    stub = get_reservation_stub()
    try:
        resp = stub.Reserve(reservation_pb2.ReserveRequest(user_id=user['user_id'], isbn=isbn))
        if resp.success:
            return {"reservation_id": resp.reservation_id, "message": resp.message}
        else:
            raise HTTPException(status_code=400, detail=resp.message)
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/cancel-reservation")
def cancel_reservation(reservation_id: str, user=Depends(verify_token)):
    stub = get_reservation_stub()
    try:
        resp = stub.CancelReservation(reservation_pb2.CancelRequest(
            reservation_id=reservation_id, user_id=user['user_id']))
        if resp.success:
            return {"message": resp.message}
        else:
            raise HTTPException(status_code=400, detail=resp.message)
    except grpc.RpcError as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/reservations")
def get_reservations(page: int = 1, size: int = 10, user=Depends(verify_token)):
    stub = get_reservation_stub()
    resp = stub.GetUserReservations(reservation_pb2.UserReservationsRequest(
        user_id=user['user_id'], page=page, size=size))
    return {
        "total": resp.total,
        "reservations": [{
            "id": r.id,
            "isbn": r.isbn,
            "status": r.status,
            "created_at": r.created_at,
            "fulfilled_at": r.fulfilled_at
        } for r in resp.reservations]
    }

# ---------- 管理员流通操作 ----------
@app.get("/admin/reservations")
def get_admin_reservations(status: str = "waiting", page: int = 1, size: int = 50, user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_reservation_stub()
    resp = stub.AdminGetReservations(reservation_pb2.AdminReservationsRequest(
        status=status, page=page, size=size
    ))
    return {
        "total": resp.total,
        "reservations": [{
            "id": r.id,
            "user_id": r.user_id,
            "isbn": r.isbn,
            "status": r.status,
            "created_at": r.created_at,
            "fulfilled_at": r.fulfilled_at
        } for r in resp.reservations]
    }

@app.post("/admin/fulfill")
def admin_fulfill(reservation_id: str, user_id: str, isbn: str, due_days: int = 14, user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_circulation_stub()
    resp = stub.AdminBorrowBook(circulation_pb2.AdminBorrowRequest(
        user_id=user_id,
        isbn=isbn,
        due_days=due_days,
        reservation_id=reservation_id
    ))
    if resp.success:
        return {"message": "Book issued", "due_date": resp.due_date}
    else:
        raise HTTPException(status_code=400, detail=resp.message)

@app.post("/admin/return-book")
def admin_return_book(isbn: str, user_id: str, user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_circulation_stub()
    resp = stub.AdminReturnBook(circulation_pb2.AdminReturnRequest(user_id=user_id, isbn=isbn))
    return {"message": resp.message, "fine": resp.fine}

# ---------- 新增：管理员取消预约 ----------
@app.delete("/admin/cancel-reservation")
def admin_cancel_reservation(reservation_id: str, user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_reservation_stub()
    resp = stub.AdminGetReservations(reservation_pb2.AdminReservationsRequest(status="waiting"))
    target = None
    for r in resp.reservations:
        if r.id == reservation_id:
            target = r
            break
    if not target:
        raise HTTPException(status_code=404, detail="Reservation not found")
    cancel_resp = stub.CancelReservation(reservation_pb2.CancelRequest(
        reservation_id=reservation_id,
        user_id=target.user_id
    ))
    if cancel_resp.success:
        return {"message": "Reservation cancelled"}
    else:
        raise HTTPException(status_code=400, detail=cancel_resp.message)

# ---------- 新增：管理员查看全部借阅（用于查询特定ISBN的借阅者） ----------
@app.get("/admin/all-borrowings")
def get_all_borrowings(user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_circulation_stub()
    resp = stub.AdminGetBorrowingHistory(circulation_pb2.AdminHistoryRequest(
        user_id="", page=1, size=1000
    ))
    records = []
    for r in resp.records:
        records.append({
            "id": r.id,
            "user_id": r.user_id,
            "isbn": r.isbn,
            "borrow_date": r.borrow_date,
            "due_date": r.due_date,
            "return_date": r.return_date,
            "status": r.status
        })
    return {"records": records}

# ---------- 🆕 读者申请归还 ----------
@app.post("/request-return")
def request_return(isbn: str, user=Depends(verify_token)):
    """读者申请归还图书，生成一条待处理请求"""
    stub = get_circulation_stub()
    resp = stub.RequestReturn(circulation_pb2.RequestReturnRequest(
        user_id=user['user_id'],
        isbn=isbn
    ))
    if resp.success:
        return {"message": resp.message, "request_id": resp.request_id}
    else:
        raise HTTPException(status_code=400, detail=resp.message)

# ---------- 🆕 管理员查看归还请求列表 ----------
@app.get("/admin/return-requests")
def get_return_requests(status: str = "pending", page: int = 1, size: int = 50, user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_circulation_stub()
    resp = stub.GetReturnRequests(circulation_pb2.ReturnRequestsRequest(
        status=status, page=page, size=size
    ))
    records = [{
        "id": r.id,
        "user_id": r.user_id,
        "isbn": r.isbn,
        "borrow_id": r.borrow_id,
        "status": r.status,
        "created_at": r.created_at
    } for r in resp.requests]
    return {"total": resp.total, "requests": records}

# ---------- 🆕 管理员同意归还（执行实际归还操作） ----------
@app.post("/admin/approve-return")
def approve_return(request_id: str, user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_circulation_stub()
    resp = stub.ApproveReturn(circulation_pb2.ApproveReturnRequest(
        request_id=request_id
    ))
    if resp.success:
        return {"message": "Return approved", "fine": resp.fine}
    else:
        raise HTTPException(status_code=400, detail=resp.message)

# ---------- 借阅历史 ----------
@app.get("/borrow/history")
def borrow_history(page: int = 1, size: int = 10, user=Depends(verify_token)):
    stub = get_circulation_stub()
    resp = stub.GetBorrowingHistory(circulation_pb2.HistoryRequest(
        user_id=user['user_id'], page=page, size=size))
    return {"total": resp.total, "records": [{
        "id": r.id, "isbn": r.isbn, "borrow_date": r.borrow_date,
        "due_date": r.due_date, "return_date": r.return_date, "status": r.status
    } for r in resp.records]}

# ---------- 报告 ----------
@app.get("/reports/fines")
def get_fines_report(user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_report_stub()
    resp = stub.GetFinesReport(report_pb2.FinesRequest())
    return [{"user_id": r.user_id, "email": r.email, "total_fine": r.total_fine} for r in resp.records]

@app.post("/visit")
def record_visit(user: dict = Depends(verify_token)):
    stub = get_report_stub()
    resp = stub.RecordVisit(report_pb2.VisitRequest(user_id=user['user_id']))
    return {"message": "Visit recorded", "success": resp.success}

@app.get("/reports/visits")
def get_visit_report(start_date: str = "2024-01-01", end_date: str = "2026-12-31", user: dict = Depends(verify_token)):
    if user['role'] != 'librarian':
        raise HTTPException(status_code=403, detail="Access denied")
    stub = get_report_stub()
    resp = stub.GetVisitReport(report_pb2.VisitReportRequest(start_date=start_date, end_date=end_date))
    return [{"date": r.date, "count": r.count} for r in resp.daily_visits]

if __name__ == '__main__':
    uvicorn.run(app, host='0.0.0.0', port=8000)