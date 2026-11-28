FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ .
COPY loadtest.py test_concurrent.py ./
RUN useradd --uid 10001 --no-create-home appuser
USER 10001
CMD ["python", "agent.py"]
