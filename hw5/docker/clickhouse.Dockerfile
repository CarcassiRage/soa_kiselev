FROM clickhouse/clickhouse-server:25.8
COPY clickhouse/config.xml /etc/clickhouse-server/config.d/movie-events.xml
COPY --chown=clickhouse:clickhouse schemas/movie/v1/movie_event.proto /etc/clickhouse-server/format_schemas/movie_event.proto
COPY clickhouse/*.sql /docker-entrypoint-initdb.d/
