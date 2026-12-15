#include <cerrno>
#include <memory>
#include "nodeserver.h"
#include "util.h"
#include "log.h"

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
	auto pred = args->predecessorSnapshot();
	auto predid = pred.first;
	auto predipport = pred.second;

	auto succipport = args->successordetail();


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
	auto predipport = args->predecessordetail();

	auto succ = args->successorSnapshot();
	auto succid = succ.first;
	auto succipport = succ.second;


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
// the next stabilization cycle. Stabilization repairs copies after membership changes.
void replicatekey(Node *args, string key, long long int id){
	vector<pair<long long int,pair<string,long long int>>> succlist = args->getsuccessorlist();
	long long int myid = args->getid();
	int replicated = 0;

	for(unsigned int i=0;i<succlist.size() && replicated<REPLICA_COUNT;i++){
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

// Try the successor only when the shortcut cannot connect. Once a request
// has been sent, a failed reply does not tell us whether a write happened.
static int connectNextHop(Node *node, long long target){
	Peer successor;
	auto next = node->nextHop(target, successor);
	if(next.first == node->getid()) return -1;
	int fd = newconnection(next.second.first, to_string(next.second.second));
	if(fd < 0 && next != successor){
		fd = newconnection(successor.second.first, to_string(successor.second.second));
	}
	return fd;
}

static string searchRing(Node *node, const vector<string> &command){
	const int maxNodes = 1 << 4; // 4-bit identifier space
	const bool forwarded = command[0] == "search_next";
	if(command.size() != (forwarded ? 4u : 2u)) return "INVALID_SEARCH";

	const string &key = command[1];
	long long id = gethash(key);
	auto result = node->lookup(key, id);
	if(result == Lookup::Missing) return "NOT_FOUND";
	if(result == Lookup::Found){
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

	if(remaining == 1 || (forwarded && origin == node->getip() + ":" + to_string(node->getnodeportno())))
		return "SEARCH_UNAVAILABLE";

	int fd = connectNextHop(node, id);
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

static const string uploadAck = "File Uploaded to Server";

static bool forwardUpload(Node *node, const string &key, long long id, int remaining){
	if(remaining <= 1) return false;
	int fd = connectNextHop(node, id);
	if(fd < 0) return false;

	// Only a complete confirmation from the owner counts as success.
	timeval timeout{3, 0};
	setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
	string request = "upload_next " + to_string(remaining - 1) + " " + key;
	string reply(uploadAck.size(), '\0');
	bool confirmed = send(fd, request.data(), request.size(), 0) == static_cast<ssize_t>(request.size())
		&& recv(fd, &reply[0], reply.size(), MSG_WAITALL) == static_cast<ssize_t>(reply.size())
		&& reply == uploadAck;
	close(fd);
	return confirmed;
}

static void handleUpload(Node *node, int fd, const vector<string> &command){
	const int maxNodes = 1 << 4;
	const bool forwarded = command[0] == "upload_next";
	int remaining = maxNodes;
	bool valid = command.size() == (forwarded ? 3u : 2u);
	if(valid && forwarded){
		istringstream budget(command[1]);
		valid = (budget >> remaining) && budget.eof() && remaining > 0 && remaining < maxNodes;
	}
	const string &key = command.back();
	if(!valid || key.size() + sizeof("upload_next 15 ") > 1024){
		const string error = "INVALID_UPLOAD";
		send(fd, error.data(), error.size(), 0);
		return;
	}

	long long id = gethash(key);
	bool local = node->storeIfOwned(id, key);
	bool confirmed = local || forwardUpload(node, key, id, remaining);
	const string reply = confirmed ? uploadAck : "UPLOAD_UNCONFIRMED";
	send(fd, reply.data(), reply.size(), 0);
	shutdown(fd, SHUT_WR);

	// The acknowledgement covers the committed primary. Backups are best effort.
	if(local) replicatekey(node, key, id);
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
		Peer successor;
		long long int result = args->findsuccessor(rid, successor);
		if(result == -1){
			int newsockfd = connectNextHop(args, rid);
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
			pair<string,long long int> otherdetails = successor.second;
			r = r + " " + otherdetails.first + " " + to_string(otherdetails.second);
			send(clientsockfd,r.c_str(),r.size(),0);	
		}
				
	}

	else if(command[0] == "givepredecessor"){
		string msg="";
		
		auto pred = args->predecessorSnapshot();
		auto predetails = pred.second;
		auto predid = pred.first;
		
		msg = msg + to_string(predid) + " " + predetails.first + " " + to_string(predetails.second);
		send(clientsockfd,msg.c_str(),msg.size(),0);
	}

	else if(command[0] == "notify"){

		Peer candidate{atoi(command[3].c_str()), {command[1], atoi(command[2].c_str())}};
		long long prev, adopted;
		Entries newresult;
		if(!args->acceptPredecessor(candidate, prev, adopted, newresult)) return;
		if(adopted > 0){
			LOG_INFO("adopted " << adopted << " orphaned replica(s) after predecessor change");
		}
		auto newpred = candidate.first;
		auto predipport = candidate.second;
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

	else if(command[0] == "upload" || command[0] == "upload_next"){
		handleUpload(args, clientsockfd, command);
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
			args->storeTransferred(atoi(c[1].c_str()), c[0]);
			send(clientsockfd,ack.c_str(),ack.size(),0);
		}
	}

	else if(command[0] == "changepred"){
		args->predecessor(command[1],atoi(command[2].c_str()),atoi(command[3].c_str()));
	}

	else if(command[0] == "changesucc"){
		LOG_INFO("successor changed to " << command[3] << " (" << command[1] << ":" << command[2] << ")");
		args->successor(command[1],atoi(command[2].c_str()),atoi(command[3].c_str()));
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

	else if(command[0] == "primary_snapshot"){
		Peer pred;
		auto entries = args->primarySnapshot(pred);
		if(pred.first < 0) return;

		// A count lets the reader reject an incomplete reply on disconnect.
		ostringstream out;
		out << pred.first << ' ' << pred.second.first << ' ' << pred.second.second
		    << ' ' << entries.size() << '\n';
		for(const auto &entry : entries) out << entry.first << ' ' << entry.second << '\n';
		const string reply = out.str();
		size_t sent = 0;
		while(sent < reply.size()){
			ssize_t n = send(clientsockfd, reply.data() + sent, reply.size() - sent, 0);
			if(n <= 0) return;
			sent += n;
		}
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
	try{
		handleRequest(request->currentnode, request->socketfd);
	}catch(const std::runtime_error &error){
		// Close without acknowledging a write that failed to commit.
		LOG_ERROR("storage failure: " << error.what());
	}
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

	// Permit an immediate restart while earlier TCP connections are in TIME_WAIT.
	int reuse = 1;
	setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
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
