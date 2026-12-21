#include <cstdlib>
#include <iostream>
#include <memory>
#include <string_view>

#include <libpq-fe.h>

int main() {
  const char* dsn = std::getenv("PG_DSN");
  if (dsn == nullptr) {
    std::cerr << "PG_DSN is not set" << std::endl;
    return 1;
  }

  std::unique_ptr<PGconn, decltype(&PQfinish)> conn{PQconnectdb(dsn), &PQfinish};
  if (PQstatus(conn.get()) != CONNECTION_OK) {
    std::cerr << "Connection failed: " << PQerrorMessage(conn.get()) << std::endl;
    return 1;
  }

  constexpr std::string_view query =
      "SELECT pg_is_in_recovery()::bool, "
      "current_setting('transaction_read_only')::bool;";
  if (PQsendQueryParams(conn.get(), query.data(), 0, nullptr, nullptr, nullptr,
                        nullptr, 1) == 0) {
    std::cerr << "PQsendQueryParams failed: " << PQerrorMessage(conn.get())
              << std::endl;
    return 1;
  }

  std::unique_ptr<PGresult, decltype(&PQclear)> result{PQgetResult(conn.get()),
                                                       &PQclear};
  if (!result || PQresultStatus(result.get()) != PGRES_TUPLES_OK) {
    std::cerr << "Query failed: " << PQerrorMessage(conn.get()) << std::endl;
    return 1;
  }

  if (PQntuples(result.get()) != 1 || PQnfields(result.get()) != 2) {
    std::cerr << "Unexpected result shape: rows=" << PQntuples(result.get())
              << " columns=" << PQnfields(result.get()) << std::endl;
    return 1;
  }

  for (int column = 0; column < PQnfields(result.get()); ++column) {
    if (PQfformat(result.get(), column) != 1) {
      std::cerr << "Expected binary format for column " << column << ", got "
                << PQfformat(result.get(), column) << std::endl;
      return 1;
    }
    if (PQgetisnull(result.get(), 0, column) != 0 ||
        PQgetlength(result.get(), 0, column) != 1) {
      std::cerr << "Unexpected binary boolean value shape in column " << column
                << std::endl;
      return 1;
    }
  }

  if (PQgetvalue(result.get(), 0, 0)[0] != 0 ||
      PQgetvalue(result.get(), 0, 1)[0] != 0) {
    std::cerr << "Expected both read-only status values to be false" << std::endl;
    return 1;
  }

  if (PQgetResult(conn.get()) != nullptr) {
    std::cerr << "Unexpected extra result" << std::endl;
    return 1;
  }

  std::cout << "binary boolean results: 2 columns, format=1, value=false"
            << std::endl;
  return 0;
}
