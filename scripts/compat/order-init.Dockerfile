FROM python:3.12-alpine@sha256:4c47124a8391cb7a9f571164147d154777cf012a4ece5f86097130d7a4478111
WORKDIR /app
RUN mkdir /input /proof
COPY order_archive.py order_proof.py ./
RUN mkdir /order && chown 65534:65534 /order
USER 65534:65534
ENTRYPOINT ["python3", "-B", "order_proof.py"]
