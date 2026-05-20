FROM python:3.14

WORKDIR /raft
COPY . .

RUN pip install --no-cache-dir -r requirements.txt

ENV PYTHONPATH="${PYTHONPATH}:."

CMD ["python", "test/launch.py"]