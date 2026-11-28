# One image for all TripGuard Python transforms. Deploy it once per block in Condense and pick the
# app with the APP_NAME ENV: tg-signal-guard | tg-dtc-baseline | tg-wear-estimator | tg-trip-engine | tg-dispatcher | tg-dashboard
# (tg-dashboard serves HTTP on $portNumber: deploy that block with Expose HTTPs on)
FROM python:3.12-slim
WORKDIR /app
# PyPI blocks Condense's IPs (Discord, 28 Nov) — use the mirror the organizers recommended
ARG PIP_INDEX=https://pypi.tuna.tsinghua.edu.cn/simple
COPY requirements.txt .
RUN pip install --no-cache-dir -i ${PIP_INDEX} -r requirements.txt
COPY apps ./apps
ENV PYTHONUNBUFFERED=1 APP_NAME=tg-signal-guard
CMD ["sh", "-c", "cd /app/apps/${APP_NAME} && exec python app.py"]
