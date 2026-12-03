# 3.14 is the newest Python with a prebuilt hegeltest wheel.
FROM python:3.14-slim-trixie
# curl, jq and the mysql client are debug tools for `snouty runs exec`.
RUN apt-get update && apt-get install -y --no-install-recommends curl jq default-mysql-client \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir hegeltest==0.4.7 antithesis==0.4.1 PyMySQL==1.2.4
COPY driver/bank.py /driver/bank.py
# Antithesis catalogs the Python code here, so an assertion that never runs still shows up.
RUN mkdir -p /opt/antithesis && ln -s /driver /opt/antithesis/catalog \
    && python -m antithesis.catalog /driver -o /driver/catalog.json
COPY driver/first_start_workload /opt/antithesis/test/v1/main/
RUN chmod 755 /opt/antithesis/test/v1/main/first_start_workload
ENV PYTHONUNBUFFERED=1
CMD ["python", "/driver/bank.py"]
