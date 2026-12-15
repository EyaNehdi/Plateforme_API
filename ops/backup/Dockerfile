# pg_dump / pg_restore de la même version que le serveur, plus curl pour parler S3 à MinIO
FROM postgres:18-alpine
RUN apk add --no-cache curl
COPY backup.sh /usr/local/bin/backup.sh
USER postgres
ENTRYPOINT ["/bin/sh", "/usr/local/bin/backup.sh"]
CMD ["loop"]
