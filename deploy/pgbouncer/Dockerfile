FROM alpine:3.22

# Alpine 3.22 ships PgBouncer 1.24: transaction pooling with protocol-level prepared statements
# (max_prepared_statements), which asyncpg uses for every query.
RUN apk add --no-cache pgbouncer && adduser -D -H pgbouncer

COPY pgbouncer.ini userlist.txt /etc/pgbouncer/
USER pgbouncer
EXPOSE 6432
CMD ["pgbouncer", "/etc/pgbouncer/pgbouncer.ini"]
