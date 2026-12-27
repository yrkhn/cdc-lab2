FROM python:3.12-slim
WORKDIR /app
COPY node.py .
CMD ["python", "-u", "node.py"]
