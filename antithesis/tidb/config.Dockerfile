# The Antithesis config image: the compose file at the image root.
FROM scratch
COPY docker-compose.yaml /docker-compose.yaml
