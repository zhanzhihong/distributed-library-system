import grpc
from concurrent import futures
import psycopg2
import bcrypt
import jwt
import os
import time
import auth_pb2
import auth_pb2_grpc

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "library")
DB_USER = os.getenv("DB_USER", "libuser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "libpass")
JWT_SECRET = os.getenv("JWT_SECRET", "supersecret")
JWT_EXPIRATION = 3600 * 24  # 24 hours

class AuthServicer(auth_pb2_grpc.AuthServiceServicer):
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
        self._ensure_users_table()

    def _ensure_users_table(self):
        cur = self.conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                email VARCHAR(255) UNIQUE NOT NULL,
                password_hash VARCHAR(255) NOT NULL,
                full_name VARCHAR(255),
                role VARCHAR(50) DEFAULT 'reader',
                status VARCHAR(50) DEFAULT 'active',
                created_at TIMESTAMP DEFAULT NOW()
            )
        """)

    def Register(self, request, context):
        # 检查邮箱是否已存在
        cur = self.conn.cursor()
        cur.execute("SELECT id FROM users WHERE email=%s", (request.email,))
        if cur.fetchone():
            return auth_pb2.AuthResponse(success=False, message="Email already registered")

        hashed = bcrypt.hashpw(request.password.encode('utf-8'), bcrypt.gensalt())
        cur.execute(
            "INSERT INTO users (email, password_hash, full_name) VALUES (%s, %s, %s)",
            (request.email, hashed.decode('utf-8'), request.full_name)
        )
        # 生成 JWT
        cur.execute("SELECT id, role FROM users WHERE email=%s", (request.email,))
        user = cur.fetchone()
        token = jwt.encode(
            {"user_id": str(user[0]), "role": user[1], "exp": time.time() + JWT_EXPIRATION},
            JWT_SECRET, algorithm="HS256"
        )
        return auth_pb2.AuthResponse(success=True, access_token=token, message="Registration successful")

    def Login(self, request, context):
        cur = self.conn.cursor()
        cur.execute("SELECT id, password_hash, role, status FROM users WHERE email=%s", (request.email,))
        user = cur.fetchone()
        if not user:
            return auth_pb2.AuthResponse(success=False, message="Invalid credentials")
        if user[3] == 'blocked':
            return auth_pb2.AuthResponse(success=False, message="Account is blocked")
        if bcrypt.checkpw(request.password.encode('utf-8'), user[1].encode('utf-8')):
            token = jwt.encode(
                {"user_id": str(user[0]), "role": user[2], "exp": time.time() + JWT_EXPIRATION},
                JWT_SECRET, algorithm="HS256"
            )
            return auth_pb2.AuthResponse(success=True, access_token=token, message="Login successful")
        return auth_pb2.AuthResponse(success=False, message="Invalid credentials")

    def ValidateToken(self, request, context):
        try:
            payload = jwt.decode(request.token, JWT_SECRET, algorithms=["HS256"])
            cur = self.conn.cursor()
            cur.execute("SELECT status FROM users WHERE id=%s", (payload['user_id'],))
            user = cur.fetchone()
            if user and user[0] == 'active':
                return auth_pb2.TokenValidation(valid=True, user_id=payload['user_id'], role=payload['role'])
            else:
                return auth_pb2.TokenValidation(valid=False, user_id="", role="")
        except jwt.ExpiredSignatureError:
            return auth_pb2.TokenValidation(valid=False, user_id="", role="")
        except:
            return auth_pb2.TokenValidation(valid=False, user_id="", role="")

    def GetUserInfo(self, request, context):
        """根据 user_id 获取用户完整信息，包括读者证号"""
        cur = self.conn.cursor()
        cur.execute(
            "SELECT id, email, full_name, role, status, card_number FROM users WHERE id=%s",
            (request.user_id,)
        )
        user = cur.fetchone()
        if not user:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("User not found")
            return auth_pb2.UserInfoResponse()
        return auth_pb2.UserInfoResponse(
            user_id=str(user[0]),
            email=user[1] or "",
            full_name=user[2] or "",
            role=user[3] or "reader",
            status=user[4] or "active",
            card_number=user[5] or ""
        )

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    auth_pb2_grpc.add_AuthServiceServicer_to_server(AuthServicer(), server)
    server.add_insecure_port('[::]:50053')
    server.start()
    print("Auth gRPC server started on port 50053")
    server.wait_for_termination()

if __name__ == '__main__':
    serve()