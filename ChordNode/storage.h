#pragma once

#include <memory>
#include <string>
#include <vector>

struct sqlite3;

// Access is serialized by Node::stateMutex after startup. Ownership is
// determined by the current ring, so only the keys need to survive a restart.
class KeyStore {
public:
	KeyStore(const std::string &host, int port);
	std::vector<std::string> load();
	void put(const std::string &key);
	void erase(const std::string &key);

private:
	std::unique_ptr<sqlite3, int (*)(sqlite3 *)> db;
	void update(const char *sql, const std::string &key);
};
