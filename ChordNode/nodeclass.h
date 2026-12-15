#ifndef __nodeclass_H_INCLUDED__
#define __nodeclass_H_INCLUDED__

#include <iostream>
#include <string>
#include <utility>
#include <mutex>
#include "storage.h"
#include <unordered_map>
#include <vector>

using namespace std;

const int SUCCESSOR_LIST_SIZE = 3;
const int REPLICA_COUNT = 2;

using Peer = pair<long long, pair<string, long long>>;
using Entries = vector<pair<string, long long>>;

enum class Lookup { Found, Missing, Forward };

class Node{
private:
	mutex stateMutex;
	KeyStore storage;
	void setSuccessorLocked(const Peer &replacement);
	long long adoptOrphanedReplicasLocked();
	bool ownsLocked(long long id) const;

	string nodeip;
	long long int nodeportno;
	long long int nodeid;
	bool connectedtoring;
	// vector<pair<int,string>> fingertable;
	// successorlist[0] is the immediate successor; entries beyond it are fallbacks used for failover.
	// pair.first = hashvalue // pair.second.first = ip // pair.second.second = portno
	vector<pair<long long int, pair<string,long long int>>> successorlist;

	pair<long long int, pair<string,long long int>> predecessornode;

	unordered_map<string,long long int> data;
	unordered_map<string,long long int> replicadata; // keys this node holds on behalf of a nearby owner, not as the primary owner
	vector<pair<long long int, pair<string,long long int>>> finger;

public:
	Node(string ip,int portno);

	string getip();

	long long int getid();

	long long int getnodeportno();

	bool ringstatus();

	void setid(long long int id);

	void setringstatus();

	void setringstatusfalse();

	void successor(string ip,long long int portno,long long int id);

	void createSingleton();
	void predecessor(string ip,long long int portno,long long int id);

	Peer successorSnapshot();
	Peer predecessorSnapshot();
	void clearPredecessorIf(const Peer &expected);
	bool replaceSuccessorIf(const Peer &expected, const Peer &replacement);
	bool storeIfOwned(long long id, const string &key);
	bool acceptPredecessor(const Peer &candidate, long long &previous,
	                       long long &adopted, Entries &outgoing);

	void datadisplay();

	void deletedata(string s);

	vector<pair<string,long long int>> getdata();

	Lookup lookup(const string &key, long long id);

	vector<pair<long long int,pair<string,long long int>>> getsuccessorlist();

	void setsuccessorlist(vector<pair<long long int,pair<string,long long int>>> &list);

	void promotenextsuccessor(const Peer &expected);

	void successorlistdisplay();

	Entries primarySnapshot(Peer &predecessor);
	void reconcileReplicas(const Peer &expected, long long boundary, const Entries &copies);

	void storereplica(long long int id, string s);

	void deletereplica(string s);

	vector<pair<string,long long int>> getreplicadata();

	long long int replicadatacount();

	pair<string,long long int> successordetail();

	long long int successorid();

	long long int predecessorid();

	pair<string,long long int> predecessordetail();

	void nodedetails();

	void storeTransferred(long long id, const string &key);

	void updatefingertable(vector<pair<long long int, pair<string,long long int>>> &newfinger);

	void fingertableupdate();

	void fingerdisplay();

	long long int findsuccessor(long long int requestid, Peer &next);

	Peer nextHop(long long target, Peer &successor);
};

#endif