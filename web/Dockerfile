FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 构建上下文是 ./web：把包内容复制到 /app/web，使 CMD 的
# `uvicorn web.app:app` 与 app.py 内的相对导入（from .evaluation ...）成立
COPY . /app/web/

EXPOSE 8080
CMD ["uvicorn", "web.app:app", "--host", "0.0.0.0", "--port", "8080"]
