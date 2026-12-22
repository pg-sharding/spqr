FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends g++ libpq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY test/xproto/userver_compat/main.cpp .
RUN g++ -I/usr/include/postgresql -std=c++17 -Wall -Wextra -Werror main.cpp -lpq -o /usr/local/bin/userver-libpq-compat

ENTRYPOINT ["/usr/local/bin/userver-libpq-compat"]
