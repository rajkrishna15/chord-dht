#include <cerrno>
#include <memory>
#include "nodeserver.h"
#include "util.h"
#include "log.h"

pthread_mutex_t lock0;

void senddata(Node *args){
	vector<pair<string,long long int>> result = args->getdata();
	
	// long long int s = args->successorid();
	pair<string,long long int> ipport = args->successordetail();

	int sockfd = newconnection(ipport.first,to_string(ipport.second));
	if(sockfd == -1){
				 LOG_WARN("connection loss while sending data to successor " << ipport.first << ":" << ipport.second);
		return;
	}

	string start= "startdownload";
	send(sockfd,start.c_str(),start.size(),0);
	char buffer[100];
	memset(buffer,'\0',sizeof(buffer));
	recv(sockfd,buffer,sizeof(buffer),0);

	for(unsigned int i=0;i<result.size();i++)
	{
		char buffer[1000];
		memset(buffer,'\0',sizeof(buffer));

		string data = result[i].first;
		string requestid = to_string(result[i].second);
		string msg = data + " " + requestid;
		send(sockfd,msg.c_str(),msg.size(),0);
		recv(sockfd,buffer,sizeof(buffer),0);
	}
	string ack = "done";
	send(sockfd,ack.c_str(),ack.size(),0);
	close(sockfd);

}

void changesuccpred(Node *args){
	long long int predid = args->predecessorid();
	pair<string,long long int> predipport = args->predecessordetail();

	// long long int succid = args->successorid();
	pair<string,long long int> succipport = args->successordetail();


	int sockfd = newconnection(succipport.first,to_string(succipport.second));
	if(sockfd == -1){
		 LOG_WARN("connection loss while notifying successor " << succipport.first << ":" << succipport.second << " of predecessor change");
		return;
	}

	string msg= "changepred " + predipport.first + " " + to_string(predipport.second) + " " + to_string(predid);
	send(sockfd,msg.c_str(),msg.size(),0);
	shutdown(sockfd,0);
	close(sockfd);
}

void changepredsucc(Node *args){
	//long long int predid = args->predecessorid();
	pair<string,long long int> predipport = args->predecessordetail();

	long long int succid = args->successorid();
	pair<string,long long int> succipport = args->successordetail();


	int sockfd = newconnection(predipport.first,to_string(predipport.second));
	if(sockfd == -1){
				 LOG_WARN("connection loss while notifying predecessor " << predipport.first << ":" << predipport.second << " of successor change");
		return;
	}

	string msg= "changesucc " + succipport.first + " " + to_string(succipport.second) + " " + to_string(succid);
	send(sockfd,msg.c_str(),msg.size(),0);
	shutdown(sockfd,0);
	close(sockfd);
}

// copies a just-uploaded key to up to 2 nearby successors, so a search still resolves if the owner dies before
// the next stabilization cycle. Snapshot-based: doesn't re-replicate existing keys when ring membership changes later.
void replicatekey(Node *args, string key, long long int id){
	vector<pair<long long int,pair<string,long long int>>> succlist = args->getsuccessorlist();
	long long int myid = args->getid();
	int replicated = 0;

	for(unsigned int i=0;i<succlist.size() && replicated<2;i++){
		long long int succid = succlist[i].first;
		if(succid == myid) continue; // skip self-loops in small rings

		pair<string,long long int> ipport = succlist[i].second;
		int sockfd = newconnection(ipport.first,to_string(ipport.second));
		if(sockfd == -1){
			LOG_WARN("connection loss while replicating key to " << ipport.first << ":" << ipport.second);
			continue;
		}

		string msg = "replicate " + key + " " + to_string(id);
		char buffer[64];
		memset(buffer,'\0',sizeof(buffer));
		send(sockfd,msg.c_str(),msg.size(),0);
		recv(sockfd,buffer,sizeof(buffer),0); // wait for ack
		shutdown(sockfd,0);
		close(sockfd);
		replicated++;
	}
}

// Check replicas as well as primaries, but visit the ring at most once.
// A hop budget also bounds loops that bypass the origin during stabilization.
static string searchRing(Node *node, const vector<string> &command){
	const int maxNodes = 1 << 4; // 4-bit identifier space
	const bool forwarded = command[0] == "search_next";
	if(command.size() != (forwarded ? 4u : 2u)) return "INVALID_SEARCH";

	const string &key = command[1];
	if(node->search(key)){
		return node->getip() + " " + to_string(node->getnodeportno());
	}

	const string origin = forwarded ? command[2] :
		node->getip() + ":" + to_string(node->getnodeportno());
	int remaining = maxNodes;
	if(forwarded){
		istringstream budget(command[3]);
		if(!(budget >> remaining) || !budget.eof() || remaining < 1 || remaining >= maxNodes)
			return "INVALID_SEARCH";
	}

	auto next = node->successordetail();
	if(next.first + ":" + to_string(next.second) == origin) return "NOT_FOUND";
	if(remaining == 1) return "SEARCH_UNAVAILABLE";

	int fd = newconnection(next.first, to_string(next.second));
	if(fd < 0) return "SEARCH_UNAVAILABLE";

	string request = "search_next " + key + " " + origin + " " + to_string(remaining - 1);
	char reply[200];
	ssize_t count = -1;
	if(send(fd, request.data(), request.size(), 0) == static_cast<ssize_t>(request.size())){
		count = recv(fd, reply, sizeof(reply), 0);
	}
	close(fd);
	return count > 0 ? string(reply, count) : "SEARCH_UNAVAILABLE";
}

static void handleRequest(Node *args, int clientsockfd){
	char buffer[1024];
	ssize_t received = recv(clientsockfd, buffer, sizeof(buffer), 0);
	if(received <= 0) return;
	vector<string> command = splitcommand(string(buffer, received));
	if(command.empty()) return;

	if(command[0] == "findsuccessor"){
		long long int rid = atoi(command[1].c_str());
		if(rid == args->getid()){
			string reply = to_string(rid) + " " + args->getip() + " " + to_string(args->getnodeportno());
			send(clientsockfd, reply.data(), reply.size(), 0);
			return;
		}
		long long int result = args->findsuccessor(rid);
		if(result == -1){
			// During stabilization the fingers can still point back to this node.
			auto finger = args->findpred(rid);
			auto next = finger.first == args->getid() ? args->successordetail() : finger.second;
			int newsockfd = newconnection(next.first, to_string(next.second));
			if(newsockfd == -1) return;

			string commandtosend = "findsuccessor " + to_string(rid); // command to be send to listner "findsuccessor nodeid"
			char buffer[1024];
			memset(buffer,'\0',sizeof(buffer));
			send(newsockfd,commandtosend.c_str(),commandtosend.size(),0);
			recv(newsockfd,buffer,sizeof(buffer), 0);

			string msg = "";
			int j=0;
			while(buffer[j] != '\0'){
				msg = msg + buffer[j];
				j++;
			}
			shutdown(newsockfd,0);
			close(newsockfd);
			send(clientsockfd,msg.c_str(),msg.size(),0);
		}
		else{
					
			string r = to_string(result);
			pair<string,long long int> otherdetails = args->successordetail();
			r = r + " " + otherdetails.first + " " + to_string(otherdetails.second);
			send(clientsockfd,r.c_str(),r.size(),0);	
		}
				
	}

	else if(command[0] == "givepredecessor"){
		string msg="";
		
		pair<string,long long int> predetails = args->predecessordetail();
		long long int predid = args->predecessorid();
		
		msg = msg + to_string(predid) + " " + predetails.first + " " + to_string(predetails.second);
		send(clientsockfd,msg.c_str(),msg.size(),0);
	}

	else if(command[0] == "notify"){

		long long int n = args->getid();
		long long int n1 = atoi(command[3].c_str());

		long long int p = args->predecessorid(); 

		bool condition = false;
		if(p == -1){
			condition = true;
		}
		else{
			if(p == n && n1==p){
				condition = false;
			}
			else if(p < n){
				if(p < n1 && n1 < n){
					condition = true;
				}
				else{
					condition = false;
				}
			}
			else if(p > n){
				if(!(n <= n1 && n1<=p)){
					condition = true;
				}
				else{
					condition = false;
				}
			}
			else{
				 condition=true;
			}
		}

		if(condition){

			long long int prev = p;
			
			pthread_mutex_lock(&lock0);
			args->predecessor(command[1],atoi(command[2].c_str()),n1);
			pthread_mutex_unlock(&lock0);

			long long int newpred = args->predecessorid();
			pair<string,long long int> predipport = args->predecessordetail();

			long long int adopted = args->adoptorphanedreplicas();
			if(adopted > 0){
				LOG_INFO("adopted " << adopted << " orphaned replica(s) after predecessor change");
			}

			if(p != -1 && p != newpred){

				vector<pair<string,long long int>> result = args->getdata();
				vector<pair<string,long long int>> newresult;

				for(unsigned int i=0;i<result.size();i++)
				{
					long long int requestid = result[i].second;
					string data = result[i].first;
					bool condition = false;
					if(prev < newpred){
						if(prev < requestid && requestid <= newpred){
							condition = true;
						}
						else{
							condition = false;
						}
					}
					else{
						if(!(newpred < requestid && requestid <= prev)){
							condition = true;
						}
						else{
							condition = false;
						}
					}
					if(condition){
						args->deletedata(data);
						newresult.push_back(make_pair(data,requestid));
					}
				}

				LOG_INFO("predecessor changed from " << prev << " to " << newpred << ", migrating " << newresult.size() << " key(s)");

				if(newresult.size() > 0){
					int newsockfd = newconnection(predipport.first,to_string(predipport.second));
					if(newsockfd == -1){
				 		LOG_WARN("connection loss while migrating data to new predecessor " << predipport.first << ":" << predipport.second);
						return;
					}
					string startmsg = "startdownload";
					send(newsockfd,startmsg.c_str(),startmsg.size(),0); // start msg sended to newpredecessor
					string ack="done";
					char buffer[1024];
					memset(buffer,'\0',sizeof(buffer));
					recv(newsockfd,buffer,sizeof(buffer),0);
					for(unsigned int i=0;i<newresult.size();i++)
					{
						string msg = newresult[i].first + " " + to_string(newresult[i].second); // msg = "string id"
						char buf[1024];
						memset(buf,'\0',sizeof(buf));
						send(newsockfd,msg.c_str(),msg.size(),0);
						recv(newsockfd,buf,sizeof(buf),0);
					}
					send(newsockfd,ack.c_str(),ack.size(),0);
					close(newsockfd);
				}
			} 
		}
	}

	else if(command[0] == "upload"){
		string ack = "File Uploaded to Server";
		send(clientsockfd,ack.c_str(),ack.size(),0);
		
		long long int requestid = gethash(command[1]);
		long long int p = args->predecessorid();
		long long int n = args->getid();
		bool condition = false;
		if(n == p){
			condition = true;
		}
		else if(p < n){
			if(p < requestid && requestid <= n){
				condition = true;
			}
			else{
				condition = false;
			}
		}
		else{
			if(!(n < requestid && requestid <= p)){
				condition = true;
			}
			else{
				condition = false;
			}
		}

		if(condition){
			args->storedata(requestid,command[1]);
			replicatekey(args,command[1],requestid);
		}
		else{

			//send request to successor
			pair<string,long long int> ipport = args->successordetail();
			int newsockfd = newconnection(ipport.first,to_string(ipport.second));
			if(newsockfd == -1){
				 LOG_WARN("connection loss while forwarding upload to successor " << ipport.first << ":" << ipport.second);
				return;
			}
			string msg = "upload " + command[1];
			send(newsockfd,msg.c_str(),msg.size(),0);
			close(newsockfd);
		}	
	}

	else if(command[0] == "search" || command[0] == "search_next"){
		string reply = searchRing(args, command);
		send(clientsockfd, reply.data(), reply.size(), 0);
	}

	else if(command[0] == "startdownload"){

		string ok = "ok";
		send(clientsockfd,ok.c_str(),ok.size(),0);
		string ack = "done";
		while(true){

			char buffer[1024];
			ssize_t bytes = recv(clientsockfd, buffer, sizeof(buffer), 0);
			if(bytes <= 0) return;
			string msg(buffer, bytes);
			if(msg == "done") break;
			vector<string> c = splitcommand(msg); // msg will "string id"
			if(c.size() != 2) return;
			args->storedata(atoi(c[1].c_str()),c[0]); 
			send(clientsockfd,ack.c_str(),ack.size(),0);
		}
	}

	else if(command[0] == "changepred"){
		args->predecessor(command[1],atoi(command[2].c_str()),atoi(command[3].c_str()));
	}

	else if(command[0] == "changesucc"){
		LOG_INFO("successor changed to " << command[3] << " (" << command[1] << ":" << command[2] << ")");
		args->successor(command[1],atoi(command[2].c_str()),atoi(command[3].c_str()));
		args->fingersuccessor(command[1],atoi(command[2].c_str()),atoi(command[3].c_str())); //ip //port // id
		args->nodedetails();
		args->fingerdisplay();
	}

	else if(command[0] == "ping"){
		string msg = "pong";
		send(clientsockfd,msg.c_str(),msg.size(),0);
	}

	else if(command[0] == "getsuccessorlist"){
		vector<pair<long long int,pair<string,long long int>>> succlist = args->getsuccessorlist();
		string msg = "";
		for(unsigned int i=0;i<succlist.size();i++){
			if(i>0) msg += " ";
			msg += to_string(succlist[i].first) + " " + succlist[i].second.first + " " + to_string(succlist[i].second.second);
		}
		send(clientsockfd,msg.c_str(),msg.size(),0);
	}

	else if(command[0] == "replicate"){
		long long int id = atoi(command[2].c_str());
		args->storereplica(id,command[1]);
		string ack = "ack";
		send(clientsockfd,ack.c_str(),ack.size(),0);
	}

}

// Each worker owns one accepted connection, including on early returns.
void *event(void *fd){
	unique_ptr<threaddetails> request(static_cast<threaddetails *>(fd));
	handleRequest(request->currentnode, request->socketfd);
	close(request->socketfd);
	return NULL;
}

void *NodeServer(void *pointer){
	Node *args = static_cast<Node *>(pointer);
	int listener = socket(AF_INET, SOCK_STREAM, 0);
	if(listener < 0){
		LOG_WARN("failed to open listener");
		return NULL;
	}

	sockaddr_in address{};
	address.sin_family = AF_INET;
	address.sin_addr.s_addr = INADDR_ANY;
	address.sin_port = htons(args->getnodeportno());
	if(::bind(listener, reinterpret_cast<sockaddr *>(&address), sizeof(address)) < 0 ||
	   listen(listener, 32) < 0){
		LOG_WARN("failed to bind or listen on port " << args->getnodeportno());
		close(listener);
		return NULL;
	}

	while(true){
		int client = accept(listener, nullptr, nullptr);
		if(client < 0){
			if(errno == EINTR) continue;
			LOG_WARN("accept failed: " << strerror(errno));
			sleep(1);
			continue;
		}

		auto *request = new threaddetails{args, client};
		pthread_t worker;
		if(pthread_create(&worker, nullptr, event, request) != 0){
			close(client);
			delete request;
			LOG_WARN("failed to start request worker");
			continue;
		}
		pthread_detach(worker);
	}
}
