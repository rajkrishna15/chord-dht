#include "nodeclass.h"
#include "util.h"

Node::Node(string ip,int portno) : storage(ip, portno){
	// Treat recovered keys as backups until the first predecessor notification
	// establishes the range this node owns in the new ring.
	for(const auto &key : storage.load()) replicadata[key] = gethash(key);
	this->nodeip = ip;
	this->nodeportno = portno;
	connectedtoring = false;
	successorlist.push_back(make_pair((long long int)0, make_pair(string(""), (long long int)0)));
}

string Node::getip(){
	return nodeip;
}

long long int Node::getid()
{
	lock_guard<mutex> guard(stateMutex);
	return this->nodeid;
}

long long int Node::getnodeportno(){
	return nodeportno;
}

bool Node::ringstatus(){
	lock_guard<mutex> guard(stateMutex);
	return connectedtoring;
}

void Node::setid(long long int id){
	lock_guard<mutex> guard(stateMutex);
	this->nodeid = id;
}

void Node::setringstatus()
{
	lock_guard<mutex> guard(stateMutex);
	this->connectedtoring = true;
}

void Node::setringstatusfalse()
{
	lock_guard<mutex> guard(stateMutex);
	this->connectedtoring = false;
}

void Node::successor(string ip,long long int portno,long long int id){
	lock_guard<mutex> guard(stateMutex);

	setSuccessorLocked({id, {ip, portno}});
}

void Node::setSuccessorLocked(const Peer &replacement){
	const auto old = successorlist.front();
	successorlist.front() = replacement;
	for(auto &entry : finger){
		if(entry == old) entry = successorlist.front();
	}

}

vector<pair<long long int,pair<string,long long int>>> Node::getsuccessorlist(){
	lock_guard<mutex> guard(stateMutex);
	return successorlist;
}

void Node::setsuccessorlist(vector<pair<long long int,pair<string,long long int>>> &list){
	lock_guard<mutex> guard(stateMutex);
	if(list.empty() || list.front() != successorlist.front()) return;
	successorlist = list;
}

void Node::promotenextsuccessor(const Peer &expected){
	lock_guard<mutex> guard(stateMutex);
	if(successorlist.front() != expected) return;
	if(successorlist.size() > 1){
		setSuccessorLocked(successorlist[1]);
		successorlist.erase(successorlist.begin() + 1);
	}
	else{
		// no known live successor left — fall back to self, same end state as a graceful leave down to one node
		setSuccessorLocked({nodeid, {nodeip, nodeportno}});
	}
}

void Node::successorlistdisplay(){
	lock_guard<mutex> guard(stateMutex);
	for(unsigned int i=0;i<successorlist.size();i++){
		cout << successorlist[i].first << " " << successorlist[i].second.first << " " << successorlist[i].second.second << endl;
	}
}

void Node::createSingleton(){
	lock_guard<mutex> guard(stateMutex);
	predecessornode = {nodeid, {nodeip, nodeportno}};
	adoptOrphanedReplicasLocked();
}

void Node::predecessor(string ip,long long int portno,long long int id){
	lock_guard<mutex> guard(stateMutex);

	predecessornode.first = id;
	predecessornode.second.first = ip;
	predecessornode.second.second = portno;
	// A departing predecessor transfers its keys before it sends changepred.
	if(id != -1) adoptOrphanedReplicasLocked();
}

Peer Node::successorSnapshot(){
	lock_guard<mutex> guard(stateMutex);
	return successorlist.front();
}

Peer Node::predecessorSnapshot(){
	lock_guard<mutex> guard(stateMutex);
	return predecessornode;
}

void Node::clearPredecessorIf(const Peer &expected){
	lock_guard<mutex> guard(stateMutex);
	if(predecessornode == expected) predecessornode = {-1, {"", -1}};
}

bool Node::replaceSuccessorIf(const Peer &expected, const Peer &replacement){
	lock_guard<mutex> guard(stateMutex);
	if(successorlist.front() != expected) return false;
	setSuccessorLocked(replacement);
	return true;
}

static bool inRange(long long id, long long start, long long end){
	return start < end ? start < id && id <= end : id > start || id <= end;
}

bool Node::ownsLocked(long long id) const{
	if(predecessornode.first == -1) return successorlist.front().first == nodeid;
	return inRange(id, predecessornode.first, nodeid);
}

bool Node::storeIfOwned(long long id, const string &key){
	lock_guard<mutex> guard(stateMutex);
	if(!ownsLocked(id)) return false;
	storage.put(key);
	replicadata.erase(key);
	data[key] = id;
	return true;
}

// Select keys under the same lock as ownership changes. The caller sends them afterwards.
bool Node::acceptPredecessor(const Peer &candidate, long long &previous,
                             long long &adopted, Entries &outgoing){
	lock_guard<mutex> guard(stateMutex);
	previous = predecessornode.first;
	const auto id = candidate.first;
	if(previous != -1 && (id == nodeid || !inRange(id, previous, nodeid))) return false;
	predecessornode = candidate;
	adopted = adoptOrphanedReplicasLocked();
	// Recheck the entire range even after a failed or unknown predecessor.
	for(auto it = data.begin(); it != data.end(); ){
		if(!ownsLocked(it->second)){
			outgoing.push_back(*it);
			// We are the new owner's successor. Retain its key as a replica.
			replicadata.insert(*it);
			it = data.erase(it);
		}else{
			++it;
		}
	}
	return true;
}

void Node::datadisplay(){
	lock_guard<mutex> guard(stateMutex);
	for(auto i = data.begin();i!=data.end();i++)
	{
		cout << i->first << " " << i->second << endl;
	}
	for(auto i = replicadata.begin();i!=replicadata.end();i++)
	{
		cout << i->first << " " << i->second << " (replica)" << endl;
	}
}

void Node::deletedata(string s){
	lock_guard<mutex> guard(stateMutex);
	// cout<<"deletedata called "<< s <<endl;
	if(data.count(s)) storage.erase(s);
	this->data.erase(s);
}

vector<pair<string,long long int>> Node::getdata(){
	lock_guard<mutex> guard(stateMutex);
	vector<pair<string,long long int>> result;
	for(auto i = data.begin();i!=data.end();i++)
	{
		result.push_back(make_pair(i->first,i->second));
	}
	return result;
}

Lookup Node::lookup(const string &key, long long id){
	lock_guard<mutex> guard(stateMutex);
	if(data.count(key) || replicadata.count(key)) return Lookup::Found;
	return ownsLocked(id) ? Lookup::Missing : Lookup::Forward;
}

Entries Node::primarySnapshot(Peer &predecessor){
	lock_guard<mutex> guard(stateMutex);
	predecessor = predecessornode;
	return Entries(data.begin(), data.end());
}

void Node::reconcileReplicas(const Peer &expected, long long boundary, const Entries &copies){
	lock_guard<mutex> guard(stateMutex);
	if(predecessornode != expected) return;

	// The two preceding owners cover (boundary, predecessor]. Prune by range
	// so uploads received while the snapshots were in flight are preserved.
	for(auto it = replicadata.begin(); it != replicadata.end(); ){
		if(!inRange(it->second, boundary, expected.first)){
			storage.erase(it->first);
			it = replicadata.erase(it);
		}else{
			++it;
		}
	}
	for(const auto &entry : copies){
		if(!data.count(entry.first) && !replicadata.count(entry.first)){
			storage.put(entry.first);
			replicadata.insert(entry);
		}
	}
}

void Node::storereplica(long long int id, string s){
	lock_guard<mutex> guard(stateMutex);
	if(data.count(s) || replicadata.count(s)) return;
	storage.put(s);
	replicadata[s] = id;
}

void Node::deletereplica(string s){
	lock_guard<mutex> guard(stateMutex);
	if(replicadata.count(s)) storage.erase(s);
	this->replicadata.erase(s);
}

vector<pair<string,long long int>> Node::getreplicadata(){
	lock_guard<mutex> guard(stateMutex);
	vector<pair<string,long long int>> result;
	for(auto i = replicadata.begin();i!=replicadata.end();i++)
	{
		result.push_back(make_pair(i->first,i->second));
	}
	return result;
}

long long int Node::replicadatacount(){
	lock_guard<mutex> guard(stateMutex);
	return replicadata.size();
}

long long Node::adoptOrphanedReplicasLocked(){
	long long adopted = 0;
	for(auto it = replicadata.begin(); it != replicadata.end(); ){
		if(inRange(it->second, predecessornode.first, nodeid)){
			data[it->first] = it->second;
			it = replicadata.erase(it);
			++adopted;
		}else{
			++it;
		}
	}
	return adopted;
}

pair<string,long long int> Node::successordetail(){
	lock_guard<mutex> guard(stateMutex);
	return make_pair(this->successorlist[0].second.first , this->successorlist[0].second.second);
}

long long int Node::successorid(){
	lock_guard<mutex> guard(stateMutex);
	return this->successorlist[0].first;
}

long long int Node::predecessorid(){
	lock_guard<mutex> guard(stateMutex);
	return this->predecessornode.first;
}

pair<string,long long int> Node::predecessordetail(){
	lock_guard<mutex> guard(stateMutex);
	return make_pair(this->predecessornode.second.first , this->predecessornode.second.second);	
}

void Node::nodedetails()
{
	lock_guard<mutex> guard(stateMutex);
	cout << "Node ip is " << this->nodeip << endl;
	cout << "Node portno is " << this->nodeportno << endl;
	cout << "Node nodeid is " << this->nodeid << endl;
	cout << "Node successornode id is " << this->successorlist[0].first << " ip and port is " << successorlist[0].second.first << " " << successorlist[0].second.second << endl;
	cout << "Node predecessornode id is " << this->predecessornode.first << " ip and port is " << predecessornode.second.first << " " << predecessornode.second.second << endl;
}

void Node::storeTransferred(long long id, const string &key){
	lock_guard<mutex> guard(stateMutex);
	storage.put(key);
	// The sender may have selected this key before another peer joined.
	// Keep it durable until our current range establishes ownership.
	if(ownsLocked(id)){
		replicadata.erase(key);
		data[key] = id;
	}else{
		data.erase(key);
		replicadata[key] = id;
	}
}

void Node::updatefingertable(vector<pair<long long int, pair<string,long long int>>> &newfinger){
	lock_guard<mutex> guard(stateMutex);
	// A refresh can take seconds. Never restore a successor replaced during the lookup.
	if(!newfinger.empty() && newfinger.front() == successorlist.front()) finger = newfinger;
}

void Node::fingertableupdate(){
	lock_guard<mutex> guard(stateMutex);

	long long int succ = this->successorlist[0].first;
	string ipp = this->successorlist[0].second.first;
	long long int portt = this->successorlist[0].second.second;

	for(int i=1;i<=4;i++){
		finger.push_back(make_pair(succ,make_pair(ipp,portt)));
	}
}

void Node::fingerdisplay()
{
	lock_guard<mutex> guard(stateMutex);
	for(int i=0;i<4;i++)
	{
		cout << finger[i].first << " " << finger[i].second.first << " " << finger[i].second.second << endl;
	}
}

long long int Node::findsuccessor(long long int requestid, Peer &next){
	lock_guard<mutex> guard(stateMutex);
	next = successorlist.front();
	long long int s = next.first;
	long long int n = this->nodeid;

	if(s == n){
		return n;
	}
	else if(n < s){
		if(n < requestid && requestid <= s){
			return s;
		}
		else{
			return -1;
		}
	}
	else{
		if(!(s < requestid && requestid <= n)){
			return s;
		}
		else{
			return -1;
		}
	}
}

Peer Node::nextHop(long long target, Peer &successor){
	lock_guard<mutex> guard(stateMutex);
	successor = successorlist.front();
	if(successor.first == nodeid || target == nodeid || inRange(target, nodeid, successor.first)){
		return successor;
	}

	// Fingers may be stale or out of order. Only take a shortcut that moves
	// farther clockwise than the current best hop without passing the key.
	Peer best = successor;
	for(const auto &entry : finger){
		if(best.first == target) break;
		if(inRange(entry.first, best.first, target)) best = entry;
	}
	return best;
}
