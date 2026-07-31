#include "nodeclass.h"

Node::Node(string ip,int portno){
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
	return this->nodeid;
}

long long int Node::getnodeportno(){
	return nodeportno;
}

bool Node::ringstatus(){
	return connectedtoring;
}

void Node::setid(long long int id){
	this->nodeid = id;
}

void Node::setringstatus()
{
	this->connectedtoring = true;
}

void Node::setringstatusfalse()
{
	this->connectedtoring = false;
}

void Node::successor(string ip,long long int portno,long long int id){

	// pthread_mutex_lock(&lock1);

	successorlist[0] = make_pair(id,make_pair(ip,portno));

	// pthread_mutex_unlock(&lock1);

}

vector<pair<long long int,pair<string,long long int>>> Node::getsuccessorlist(){
	return successorlist;
}

void Node::setsuccessorlist(vector<pair<long long int,pair<string,long long int>>> &list){
	if(list.empty()) return; // never leave this node with no successor at all
	successorlist = list;
}

void Node::promotenextsuccessor(){
	if(successorlist.size() > 1){
		successorlist.erase(successorlist.begin());
	}
	else{
		// no known live successor left — fall back to self, same end state as a graceful leave down to one node
		successorlist[0] = make_pair(nodeid,make_pair(nodeip,nodeportno));
	}
}

void Node::successorlistdisplay(){
	for(unsigned int i=0;i<successorlist.size();i++){
		cout << successorlist[i].first << " " << successorlist[i].second.first << " " << successorlist[i].second.second << endl;
	}
}

void Node::predecessor(string ip,long long int portno,long long int id){

	// pthread_mutex_lock(&lock0);

	predecessornode.first = id;
	predecessornode.second.first = ip;
	predecessornode.second.second = portno;

	// pthread_mutex_unlock(&lock0);
}

void Node::fingersuccessor(string ip,long long int portno,long long int id)
	{
		pair<long long int, pair<string,long long int>> temp = this->finger[0];
		for(int i=0;i<4;i++)
		{
			if(finger[i].first == temp.first){
				finger[i].first = id;
				finger[i].second.first = ip;
				finger[i].second.second = portno; 
			}
		}
	}

void Node::datadisplay(){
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
	// cout<<"deletedata called "<< s <<endl;
	this->data.erase(s);
}

vector<pair<string,long long int>> Node::getdata(){
	vector<pair<string,long long int>> result;
	for(auto i = data.begin();i!=data.end();i++)
	{
		result.push_back(make_pair(i->first,i->second));
	}
	return result;
}

bool Node::search(string s){
	if(this->data.find(s) != this->data.end()){
		return true;
	}
	if(this->replicadata.find(s) != this->replicadata.end()){
		return true;
	}
	return false;
}

void Node::storereplica(long long int id, string s){
	this->replicadata[s] = id;
}

void Node::deletereplica(string s){
	this->replicadata.erase(s);
}

vector<pair<string,long long int>> Node::getreplicadata(){
	vector<pair<string,long long int>> result;
	for(auto i = replicadata.begin();i!=replicadata.end();i++)
	{
		result.push_back(make_pair(i->first,i->second));
	}
	return result;
}

long long int Node::replicadatacount(){
	return replicadata.size();
}

long long int Node::adoptorphanedreplicas(){
	long long int newpredid = this->predecessornode.first;
	long long int myid = this->nodeid;
	long long int adopted = 0;

	vector<pair<string,long long int>> entries = getreplicadata();
	for(unsigned int i=0;i<entries.size();i++){
		string key = entries[i].first;
		long long int keyid = entries[i].second;
		bool inrange;
		if(newpredid < myid){
			inrange = (newpredid < keyid && keyid <= myid);
		}
		else{
			inrange = !(myid < keyid && keyid <= newpredid);
		}
		if(inrange){
			this->data[key] = keyid;
			this->replicadata.erase(key);
			adopted++;
		}
	}
	return adopted;
}

pair<string,long long int> Node::successordetail(){
	return make_pair(this->successorlist[0].second.first , this->successorlist[0].second.second);
}

long long int Node::successorid(){
	return this->successorlist[0].first;
}

long long int Node::predecessorid(){
	return this->predecessornode.first;
}

pair<string,long long int> Node::predecessordetail(){
	return make_pair(this->predecessornode.second.first , this->predecessornode.second.second);	
}

void Node::nodedetails()
{
	cout << "Node ip is " << this->nodeip << endl;
	cout << "Node portno is " << this->nodeportno << endl;
	cout << "Node nodeid is " << this->nodeid << endl;
	cout << "Node successornode id is " << this->successorlist[0].first << " ip and port is " << successorlist[0].second.first << " " << successorlist[0].second.second << endl;
	cout << "Node predecessornode id is " << this->predecessornode.first << " ip and port is " << predecessornode.second.first << " " << predecessornode.second.second << endl;
}

void Node::storedata(long long int id, string s){
	this->data[s] = id;
}

void Node::updatefingertable(vector<pair<long long int, pair<string,long long int>>> &newfinger){
	this->finger = newfinger;

	// update successor from first entry of finger table
	this->successorlist[0] = finger[0];

}

void Node::fingertableupdate(){

	long long int succ = this->successorlist[0].first;
	string ipp = this->successorlist[0].second.first;
	long long int portt = this->successorlist[0].second.second;

	for(int i=1;i<=4;i++){
		finger.push_back(make_pair(succ,make_pair(ipp,portt)));
	}
}

void Node::fingerdisplay()
{
	for(int i=0;i<4;i++)
	{
		cout << finger[i].first << " " << finger[i].second.first << " " << finger[i].second.second << endl;
	}
}

long long int Node::findsuccessor(long long int requestid){
	long long int s = this->successorlist[0].first;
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

pair<long long int,pair<string,long long int>> Node::findpred(long long int s){

	long long int n = this->getid();

	for(int i=3;i>=0;i--)
	{
		bool condition = false;
		long long int x = this->finger[i].first;
		pair<string, long long int> ipport = this->finger[i].second;

		if(n == s && x==n){
			condition = false;
		}
		else if(n < s){
			if(n < x && x < s){
				condition = true;
			}
			else{
				condition = false;
			}
		}
		else if(n > s){
			if(!(s <= x && x<=n)){
				condition = true;
			}
			else{
				condition = false;
			}
		}
		else{
			condition = true;
		}

		if(condition){
			return make_pair(x,make_pair(ipport.first,ipport.second));
		}

	}

	return make_pair(n,make_pair(this->getip(),this->getnodeportno()));
}