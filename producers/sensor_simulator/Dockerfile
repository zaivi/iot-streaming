FROM python:3.13.18-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --only-binary=:all: -r requirements.txt
COPY simulate.py .
USER 65534:65534
ENTRYPOINT ["python", "-u", "simulate.py"]
