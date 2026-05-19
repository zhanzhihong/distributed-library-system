FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# 删除旧文件，安装匹配的 grpcio 和 protobuf
RUN rm -rf /usr/local/lib/python3.11/site-packages/grpc* \
    && rm -rf /usr/local/lib/python3.11/site-packages/google \
    && rm -rf /usr/local/lib/python3.11/site-packages/protobuf*
RUN pip install --no-cache-dir grpcio==1.80.0 protobuf==4.25.2

COPY . .

CMD pip uninstall -y protobuf grpcio ; pip install --no-cache-dir grpcio==1.80.0 protobuf==4.25.2 ; python app/main.py