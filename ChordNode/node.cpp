#include <csignal>
#include <iostream>
#include <vector>
#include <cstdlib>
#include <cstring>
#include<math.h>
#include <openssl/sha.h>
#include <pthread.h>

#include "nodeclass.h"
#include "util.h"
#include "nodeserver.h"
#include "nodesync.h"
#include "log.h"

using namespace std;

atomic<bool> closeall{true};

static void docreatering(Node &currentnode){
	if(currentnode.ringstatus() == true){
		cout << "Node is already part of ring" << endl;
		return;
	}

	string myip = currentnode.getip();
	long long int portno = currentnode.getnodeportno();
	string key = myip +":"+ to_string(portno);	// node id = sha("ip:port")
	long long int id = gethash(key);			// currentnode nodeid, given by sha1 (key = ip+port)
	currentnode.setid(id);						// set all node values
	log_set_nodeid(id);
	currentnode.setringstatus();
	currentnode.successor(myip,portno,id);
	currentnode.createSingleton();

	currentnode.fingertableupdate();

	// launch thread to start listening for other nodes to join chord ring
	pthread_t l;
	pthread_create(&l,NULL,NodeServer,(void *)&currentnode);
	pthread_detach(l);

	// launch thread for stabalization
	pthread_t s;
	pthread_create(&s,NULL,stable,(void *)&currentnode);
	pthread_detach(s);

	LOG_INFO("created new ring");
}

static void dojoin(Node &currentnode, string iptojoin, string porttojoin){
	if(currentnode.ringstatus() == true){
		cout << "Node is already part of ring" << endl;
		return;
	}

	const long long id = currentnode.getid();
	log_set_nodeid(id);

	// retry the initial dial — under Docker Compose the target node's listener may not be bound yet even though its container has started
	int sockfd = connectwithretry(iptojoin,porttojoin);
	if(sockfd == -1){
		LOG_WARN("connection loss while joining via " << iptojoin << ":" << porttojoin);
		return;
	}

	string request = "findsuccessor " + to_string(id);
	char buffer[1024];
	ssize_t received = -1;
	if(send(sockfd, request.data(), request.size(), 0) == static_cast<ssize_t>(request.size())){
		received = recv(sockfd, buffer, sizeof(buffer), 0);
	}
	close(sockfd);

	istringstream reply(received > 0 ? string(buffer, received) : "");
	long long successorId;
	string successorHost;
	int successorPort;
	if(!(reply >> successorId >> successorHost >> successorPort)){
		LOG_WARN("invalid successor reply while joining");
		return;
	}

	// An exact successor match means this position is already occupied.
	if(successorId == id){
		LOG_WARN("node ID " << id << " already in use by " << successorHost << ":"
		         << successorPort << ". Restart with a different port.");
		return;
	}

	currentnode.successor(successorHost, successorPort, successorId);
	currentnode.predecessor("",-1,-1);
	currentnode.setringstatus();
	currentnode.nodedetails();
	currentnode.fingertableupdate();

	pthread_t ll;
	pthread_create(&ll,NULL,NodeServer,(void *)&currentnode);
	pthread_detach(ll);

	// release thread -> stabalization
	pthread_t s;
	pthread_create(&s,NULL,stable,(void *)&currentnode);
	pthread_detach(s);

	LOG_INFO("joined ring via " << iptojoin << ":" << porttojoin);
}

int main(int argc, char *argv[]) try
{
	std::signal(SIGPIPE, SIG_IGN); // A disconnected peer must not terminate the process.
	// non-interactive startup for container use: no TTY to type "Enter Node IP" prompts into
	//   ./node <ip> <port> create_ring
	//   ./node <ip> <port> join <joinip> <joinport>
	if(argc >= 4){
		string myip = argv[1];
		int portno = atoi(argv[2]);
		string mode = argv[3];

		log_init(myip,portno);

		Node currentnode(myip,portno);
		long long int idd = gethash(myip+":"+to_string(portno));
		currentnode.setid(idd);

		if(mode == "create_ring"){
			docreatering(currentnode);
		}
		else if(mode == "join" && argc >= 6){
			dojoin(currentnode,argv[4],argv[5]);
			if(!currentnode.ringstatus()) return EXIT_FAILURE;
		}
		else{
			cout << "Usage: " << argv[0] << " <ip> <port> create_ring" << endl;
			cout << "   or: " << argv[0] << " <ip> <port> join <joinip> <joinport>" << endl;
			exit(1);
		}

		// stay alive as a long-running daemon so the detached NodeServer/stable threads keep serving —
		// there's no interactive command loop to block on stdin here (a container's stdin is closed/empty)
		while(closeall){
			sleep(3600);
		}
		exit(0); // avoid destroying the stack-allocated currentnode while detached threads still hold a pointer to it
	}

	string inputcommand;
	string myip;
	int portno;
	cout << "Enter Node IP" << endl;
	cin >> myip;
	cout << "Enter Node Portno" << endl;
	cin >> portno;

	string temp;// junk enter char
	getline(cin,temp);//ignore

	log_init(myip,portno);

	Node currentnode(myip,portno);
	long long int idd = gethash(myip+":"+to_string(portno));
	currentnode.setid(idd);

	while(true){
		printprompt();
		getline(cin,inputcommand);

		if(!cin){ // stdin closed without an explicit exit/leave command
			break;
		}

		if(inputcommand == ""){ // if no command is been entered
			continue;
		}

		vector<string> command;
		command = splitcommand(inputcommand);

		if(command[0] == "create_ring"){ // createring
			docreatering(currentnode);
		}

		else if(currentnode.ringstatus() == true && command[0] == "display"){
			currentnode.nodedetails();
			}

		else if(currentnode.ringstatus() == false && command[0] == "join"){
			dojoin(currentnode,command[1],command[2]);
			}

		else if(currentnode.ringstatus() == true && command[0] == "temp"){

			string ppp = command[2];
			string idpp = command[3];
			currentnode.successor(command[1],atoi(ppp.c_str()),atoi(idpp.c_str()));
		}

		else if(currentnode.ringstatus() == true && command[0] == "data_display"){
			currentnode.datadisplay();
		}

		else if(currentnode.ringstatus() == true && command[0] == "leave"){
			currentnode.nodedetails();
			currentnode.fingerdisplay();
			LOG_INFO("leaving ring");
			closeall = false;
			senddata(&currentnode);
			if(currentnode.predecessorid() != -1){ // nothing real to report if we never got a predecessor (e.g. a lone node, or not yet stabilized)
				changesuccpred(&currentnode);
			}
			changepredsucc(&currentnode);
			// sleep(5);
			long long int ll=0;
			while(ll != 2233720){
				ll++;
			}
			exit(0); // avoid destroying the stack-allocated currentnode while detached threads still hold a pointer to it

		}

		else if(currentnode.ringstatus() == true && command[0] == "fingertable"){
			currentnode.fingerdisplay();
		}

		else if(currentnode.ringstatus() == true && command[0] == "successorlist"){
			currentnode.successorlistdisplay();
		}

		else{
			cout << "Wrong Command input" << endl;
		}
	}


	exit(0); // avoid destroying the stack-allocated currentnode while detached threads still hold a pointer to it


}catch(const std::runtime_error &error){
	LOG_ERROR("cannot open node storage: " << error.what());
	return EXIT_FAILURE;
}
