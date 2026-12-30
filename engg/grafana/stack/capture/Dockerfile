FROM python:3.13-alpine
COPY capture_proxy.py /app/capture_proxy.py
ENV PYTHONUNBUFFERED=1
EXPOSE 9200
CMD ["python3", "/app/capture_proxy.py"]
