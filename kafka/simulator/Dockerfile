FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY shop.py simulator.py index.html ./
USER nobody
EXPOSE 8090
CMD ["python", "-u", "simulator.py"]
