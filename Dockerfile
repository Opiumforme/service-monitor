# service-monitor — образ продукта
FROM python:3.11-slim

# BUILD_HASH прокидывается при сборке: BUILD_HASH=$(git rev-parse HEAD) docker compose build
ARG BUILD_HASH=""
ENV BUILD_HASH=${BUILD_HASH}
LABEL sm.build_hash=${BUILD_HASH}

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py db.py ./
COPY templates/ templates/
COPY static/ static/

# build_info.json — артефакт сборки: gitSha + md5 исходников (нога md5-гейта приёмки)
RUN python -c "import hashlib,json,os;from datetime import datetime,timezone;f=lambda n:hashlib.md5(open(n,'rb').read()).hexdigest();json.dump({'gitSha':os.environ.get('BUILD_HASH',''),'builtAt':datetime.now(timezone.utc).isoformat(timespec='seconds'),'codeMd5':{'main.py':f('main.py'),'db.py':f('db.py')}},open('build_info.json','w'))"

ENV PORT=8094
EXPOSE 8094

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:%s/health' % os.environ.get('PORT','8094'), timeout=4)"

CMD ["/bin/sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8094}"]
