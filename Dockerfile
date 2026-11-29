# Same image as python-runner/Dockerfile, but buildable straight from a clone of this repo
# (Condense IDE: "Clone Git Repository" into the app workspace, then Publish).
# One image for all TripGuard Python transforms; APP_NAME picks the app:
# tg-signal-guard | tg-dtc-baseline | tg-wear-estimator | tg-trip-engine | tg-dispatcher | tg-dashboard
FROM python:3.12-slim
WORKDIR /app
# PyPI blocks Condense's IPs (Discord, 28 Nov): use the mirror the organisers recommended
ARG PIP_INDEX=https://pypi.tuna.tsinghua.edu.cn/simple
COPY python-runner/requirements.txt .
RUN pip install --no-cache-dir -i ${PIP_INDEX} -r requirements.txt
COPY apps ./apps
ENV PYTHONUNBUFFERED=1 APP_NAME=tg-signal-guard
CMD ["sh", "-c", "cd /app/apps/${APP_NAME} && exec python app.py"]
