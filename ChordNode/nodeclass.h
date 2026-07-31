#ifndef __nodeclass_H_INCLUDED__
#define __nodeclass_H_INCLUDED__

#include <iostream>
#include <string>
#include <utility>
#include <pthread.h>
#include <unordered_map>
#include <vector>

using namespace std;

const int SUCCESSOR_LIST_SIZE = 3;

class Node{
private:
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

	void predecessor(string ip,long long int portno,long long int id);

	void fingersuccessor(string ip,long long int portno,long long int id);

	void datadisplay();

	void deletedata(string s);

	vector<pair<string,long long int>> getdata();

	bool search(string s);

	vector<pair<long long int,pair<string,long long int>>> getsuccessorlist();

	void setsuccessorlist(vector<pair<long long int,pair<string,long long int>>> &list);

	void promotenextsuccessor();

	void successorlistdisplay();

	void storereplica(long long int id, string s);

	void deletereplica(string s);

	vector<pair<string,long long int>> getreplicadata();

	long long int replicadatacount();

	long long int adoptorphanedreplicas();

	pair<string,long long int> successordetail();

	long long int successorid();

	long long int predecessorid();

	pair<string,long long int> predecessordetail();

	void nodedetails();

	void storedata(long long int id, string s);

	void updatefingertable(vector<pair<long long int, pair<string,long long int>>> &newfinger);

	void fingertableupdate();

	void fingerdisplay();

	long long int findsuccessor(long long int requestid);

	pair<long long int,pair<string,long long int>> findpred(long long int s);
};

#endif