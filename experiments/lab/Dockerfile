FROM python:3.12.12-slim
WORKDIR /app
COPY experiments/lab/requirements.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# Copy only the sampling contract. No agent, model transport or credentials.
COPY lagscope/__init__.py lagscope/telemetry.py lagscope/events.py ./lagscope/
COPY experiments/__init__.py ./experiments/
COPY experiments/lab/__init__.py experiments/lab/record.py ./experiments/lab/
CMD ["python", "-m", "experiments.lab.record"]
