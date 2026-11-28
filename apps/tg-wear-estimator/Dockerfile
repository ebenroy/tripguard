FROM python:3.12-slim
WORKDIR /app
# PyPI blocks Condense's IPs (Discord announcement, 28 Nov) — use the mirror they recommended
ARG PIP_INDEX=https://pypi.tuna.tsinghua.edu.cn/simple
COPY requirements.txt .
RUN pip install --no-cache-dir -i ${PIP_INDEX} -r requirements.txt
COPY . .
ENV APP_NAME=tg-wear-estimator PYTHONUNBUFFERED=1
CMD ["python", "app.py"]
