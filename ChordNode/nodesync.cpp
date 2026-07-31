#include "nodesync.h"
#include "util.h"
#include "log.h"

pthread_mutex_t lock1;
extern pthread_mutex_t lock0; // defined in nodeserver.cpp, guards predecessor updates

// sends a ping to ip:port and waits (with a timeout) for "pong". Used to tell a genuinely dead peer
// apart from one that's merely slow, before the stabilization loop acts on that peer's state.
static bool pingpeer(string ip, long long int port){
	int sockfd = newconnection(ip,to_string(port));
	if(sockfd == -1) return false;

	struct timeval tv;
	tv.tv_sec = 2;
	tv.tv_usec = 0;
	setsockopt(sockfd,SOL_SOCKET,SO_RCVTIMEO,(const char *)&tv,sizeof(tv));

	string msg = "ping";
	send(sockfd,msg.c_str(),msg.size(),0);

	char buffer[16];
	memset(buffer,'\0',sizeof(buffer));
	int n = recv(sockfd,buffer,sizeof(buffer)-1,0);
	shutdown(sockfd,0);
	close(sockfd);

	if(n <= 0) return false;
	return string(buffer) == "pong";
}

void fixfinger(void *fd){

	// while(1){
	Node *args = (Node *)fd;
	vector<pair<long long int, pair<string,long long int>>> newfinger;

	long long int n = args->getid();
	long long int mod = pow(2,4);

		for(long long int j=0;j<4;j++)
		{
			long long int requestid = (n +(long long int) pow(2,j)) % mod;
			long long int result = args->findsuccessor(requestid);

		if(result == -1){

			pair<string,long long int> ipport = args->successordetail();
			int newsockfd = newconnection(ipport.first,to_string(ipport.second));
			if(newsockfd == -1){
				 LOG_WARN("connection loss while resolving finger table entry via " << ipport.first << ":" << ipport.second);
				 // fall back to the successor itself as a safe placeholder for this finger slot — keeps the finger
				 // table at exactly 4 entries even when the peer we'd normally ask is unreachable
				 newfinger.push_back(make_pair(args->successorid(),ipport));
			}
			else{
				string commandtosend = "findsuccessor " + to_string(requestid); // command to be send to listner "findsuccessor nodeid"

				char buffer[255];
				memset(buffer,'\0',sizeof(buffer));
				send(newsockfd,commandtosend.c_str(),commandtosend.size(),0);
				recv(newsockfd,buffer,sizeof(buffer), 0);
				string msg = "";
				int kk=0;
				while(buffer[kk] != '\0'){
					msg = msg + buffer[kk];
					kk++;
				}
				// cout << "new connection msg " << msg << endl;
				// send is "nodeid ip port"
				vector<string> ss = splitcommand(msg);
				if(ss.size() >= 3){
					newfinger.push_back(make_pair(atoi(ss[0].c_str()),make_pair(ss[1],atoi(ss[2].c_str()))));
				}
				else{
					newfinger.push_back(make_pair(args->successorid(),ipport)); // malformed/empty reply — same safe fallback
				}
				shutdown(newsockfd,0);close(newsockfd);
			}

		}
		else{

			pair<string,long long int> ipport = args->successordetail();
			long long int succ = args->successorid();
			newfinger.push_back(make_pair(succ,make_pair(ipport.first,ipport.second)));

		}

		sleep(1);
	}

	args->updatefingertable(newfinger);

}

void *stable(void *fd){

	Node *args = (Node *)fd;
	long long int n = args->getid(); // myid

	while(closeall){

		// heartbeat: fail over to the next successor in the list if the current one is unreachable
		long long int succid = args->successorid();
		pair<string,long long int> succdetail = args->successordetail();
		if(succid != n && !pingpeer(succdetail.first,succdetail.second)){
			LOG_WARN("successor " << succid << " (" << succdetail.first << ":" << succdetail.second << ") unreachable, failing over");
			pthread_mutex_lock(&lock1);
			args->promotenextsuccessor();
			pthread_mutex_unlock(&lock1);
			continue; // retry immediately against the newly-promoted successor
		}

		// heartbeat: forget a predecessor that's gone unreachable, so the surviving neighbor's next
		// notify can re-establish it (the notify handler already accepts unconditionally when p==-1)
		long long int predid = args->predecessorid();
		if(predid != -1){
			pair<string,long long int> preddetail = args->predecessordetail();
			if(!pingpeer(preddetail.first,preddetail.second)){
				LOG_WARN("predecessor " << predid << " (" << preddetail.first << ":" << preddetail.second << ") unreachable, clearing");
				pthread_mutex_lock(&lock0);
				args->predecessor("",-1,-1);
				pthread_mutex_unlock(&lock0);
			}
		}

		// get successor details
		long long int x;
		long long int s = args->successorid();
		pair<string,long long int> neighbour = args->successordetail();

		// start connection with successor
		int sockfd = newconnection(neighbour.first , to_string(neighbour.second));
		if(sockfd == -1){
				 LOG_WARN("connection loss while stabilizing against successor " << neighbour.first << ":" << neighbour.second);
			}

		vector<string> pred;
		x = -1; // default: treat an unreachable/unresponsive successor as "no predecessor info available" this cycle

		if(sockfd != -1){
			string commandtosend = "givepredecessor"; // ask for predecessor
			char buffer[1024];
			memset(buffer,'\0',sizeof(buffer));

			// ask for predecessor
			send(sockfd,commandtosend.c_str(),commandtosend.size(),0);
			recv(sockfd,buffer,sizeof(buffer), 0);
			string msg="";
			int i=0;
			while(buffer[i] != '\0'){
				msg = msg + buffer[i];
				i++;
			}
			shutdown(sockfd,0);
			close(sockfd);
			pred = splitcommand(msg);
			if(pred.size() >= 3){
				x = atoi(pred[0].c_str()); // successor.predecessor stored in x
			}
		}
		bool condition = false;
		// check conditions
		if(x == -1){
			condition = false;
		}
		else if(n == s && x==n){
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
			LOG_INFO("stabilization: successor updated to id=" << x << " (" << pred[1] << ":" << pred[2] << ")");
			pthread_mutex_lock(&lock1);
			args->successor(pred[1],atoi(pred[2].c_str()),x);
			pthread_mutex_unlock(&lock1);
		}

		// new successor if above were true
		pair<string,long long int> newneighbour = args->successordetail();
		int newsockfd = newconnection(newneighbour.first , to_string(newneighbour.second));
		if(newsockfd == -1){
				 LOG_WARN("connection loss while notifying successor " << newneighbour.first << ":" << newneighbour.second);
			}

		string notify = "notify " + args->getip() + " " + to_string(args->getnodeportno()) + " " + to_string(n);
		send(newsockfd,notify.c_str(),notify.size(),0);
		shutdown(newsockfd,0);
		close(newsockfd);

		// pull-and-extend: ask the (possibly just-updated) successor for its own successor list, so ours
		// refills back up to SUCCESSOR_LIST_SIZE after a failover
		long long int mysuccid = args->successorid();
		if(mysuccid != n){
			int listsockfd = newconnection(newneighbour.first,to_string(newneighbour.second));
			if(listsockfd == -1){
				LOG_WARN("connection loss while fetching successor list from " << newneighbour.first << ":" << newneighbour.second);
			}
			else{
				string listcmd = "getsuccessorlist";
				send(listsockfd,listcmd.c_str(),listcmd.size(),0);
				char listbuffer[1024];
				memset(listbuffer,'\0',sizeof(listbuffer));
				recv(listsockfd,listbuffer,sizeof(listbuffer)-1,0);
				shutdown(listsockfd,0);
				close(listsockfd);

				vector<string> parts = splitcommand(string(listbuffer));
				vector<pair<long long int,pair<string,long long int>>> newlist;
				newlist.push_back(make_pair(mysuccid,newneighbour));

				for(unsigned int p=0; p+2<parts.size() && (int)newlist.size()<SUCCESSOR_LIST_SIZE; p+=3){
					long long int entryid = atoi(parts[p].c_str());
					if(entryid == n) break; // wrapped back to ourselves — stop extending
					string entryip = parts[p+1];
					long long int entryport = atoi(parts[p+2].c_str());
					newlist.push_back(make_pair(entryid,make_pair(entryip,entryport)));
				}

				pthread_mutex_lock(&lock1);
				args->setsuccessorlist(newlist);
				pthread_mutex_unlock(&lock1);
			}
		}

		fixfinger(fd);
		sleep(5);
	}

	return NULL;
}
