
FROM python:3.12.10-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

ENV PIP_DEFAULT_TIMEOUT=300
ENV PIP_RETRIES=10

RUN python -m pip install --no-cache-dir --upgrade pip==25.2

COPY services/sumo_gateway/requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir --resume-retries 10 -r /tmp/requirements.txt

RUN ln -s "$(python -c 'import sumo; print(sumo.SUMO_HOME)')" /opt/sumo

ENV SUMO_HOME=/opt/sumo

# SUMO icin gerekli Linux kutuphaneleri
RUN apt-get update && apt-get install -y --no-install-recommends \
    libx11-6 \
    libxext6 \
    libxrender1 \
    libxi6 \
    libxrandr2 \
    libxcursor1 \
    libxfixes3 \
    libxft2 \
    libgl1 \
    libglu1-mesa \
    libfontconfig1 \
    libfreetype6 \
    libatomic1 \
    && rm -rf /var/lib/apt/lists/*

COPY services/sumo_gateway/ services/sumo_gateway/
COPY shared/ shared/
COPY simulation/ simulation/

RUN mkdir -p experiments/results

ENV PROJ_DATA=/opt/sumo/data/proj
ENV PROJ_LIB=/opt/sumo/data/proj
ENTRYPOINT ["python", "-m", "services.sumo_gateway.main"]

CMD ["--kafka-environment", "docker"]
