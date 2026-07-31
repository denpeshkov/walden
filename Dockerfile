FROM postgres:18

ENV POSTGRES_USER=walden
ENV POSTGRES_PASSWORD=walden
ENV POSTGRES_DB=walden

EXPOSE 5432

# Start PostgreSQL with logical replication enabled
CMD ["postgres", "-c", "wal_level=logical"]
