#include "storage.h"

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <sqlite3.h>
#include <stdexcept>
#include <sys/stat.h>

namespace {
using Statement = std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)>;

void check(sqlite3 *db, int result){
	if(result != SQLITE_OK) throw std::runtime_error(sqlite3_errmsg(db));
}

Statement prepare(sqlite3 *db, const char *sql){
	sqlite3_stmt *stmt = nullptr;
	check(db, sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr));
	return Statement(stmt, sqlite3_finalize);
}
}

KeyStore::KeyStore(const std::string &host, int port) : db(nullptr, sqlite3_close){
	const char *configured = std::getenv("CHORD_DATA_DIR");
	std::string dir = configured ? configured : ".chord-data";
	if(mkdir(dir.c_str(), 0700) != 0 && errno != EEXIST){
		throw std::runtime_error(dir + ": " + std::strerror(errno));
	}
	if(host.empty() || host.find('/') != std::string::npos){
		throw std::runtime_error("invalid storage hostname");
	}
	const auto path = dir + "/" + host + "-" + std::to_string(port) + ".sqlite3";
	sqlite3 *handle = nullptr;
	int result = sqlite3_open(path.c_str(), &handle);
	db.reset(handle);
	check(handle, result);
	check(handle, sqlite3_exec(handle,
		"PRAGMA synchronous=FULL;"
		"CREATE TABLE IF NOT EXISTS keys (key TEXT PRIMARY KEY NOT NULL);",
		nullptr, nullptr, nullptr));
}

std::vector<std::string> KeyStore::load(){
	auto stmt = prepare(db.get(), "SELECT key FROM keys");
	std::vector<std::string> keys;
	int result;
	while((result = sqlite3_step(stmt.get())) == SQLITE_ROW){
		const auto *key = sqlite3_column_text(stmt.get(), 0);
		if(!key) throw std::runtime_error("cannot read stored key");
		keys.emplace_back(reinterpret_cast<const char *>(key), sqlite3_column_bytes(stmt.get(), 0));
	}
	if(result != SQLITE_DONE) throw std::runtime_error(sqlite3_errmsg(db.get()));
	return keys;
}

void KeyStore::update(const char *sql, const std::string &key){
	auto stmt = prepare(db.get(), sql);
	check(db.get(), sqlite3_bind_text(stmt.get(), 1, key.data(), key.size(), SQLITE_TRANSIENT));
	// A single statement commits before SQLITE_DONE in autocommit mode.
	if(sqlite3_step(stmt.get()) != SQLITE_DONE) throw std::runtime_error(sqlite3_errmsg(db.get()));
}

void KeyStore::put(const std::string &key){
	update("INSERT OR IGNORE INTO keys(key) VALUES (?)", key);
}

void KeyStore::erase(const std::string &key){
	update("DELETE FROM keys WHERE key = ?", key);
}
