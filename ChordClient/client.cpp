#include <csignal>
#include <iostream>
#include <string>
#include <vector>
#include <math.h>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netdb.h>

#include "clientutil.h"

using namespace std;

int main(){
	std::signal(SIGPIPE, SIG_IGN); // A disconnected peer must not terminate the process.

	string msg;
	string ip;
	string port;
	cout << "Enter IP to connect" << endl;
	getline(cin,ip);

	cout << "Enter Port no" << endl;
	getline(cin,port);

	while(true){

		prompt();
		getline(cin,msg);
		if(!cin){ // stdin closed without an explicit exit command
			break;
		}
		if(msg == ""){
			continue;
		}
		if(msg == "exit"){
			return 0;
		}
		auto command = splitcommand(msg);
		bool upload = !command.empty() && command[0] == "upload";
		int sockfd = newconnection(ip,port);
		if(sockfd < 0){
			if(upload) cout << "UPLOAD_UNCONFIRMED" << endl;
			continue;
		}
		if(upload){
			timeval timeout{5, 0};
			setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
		}
		char buffer[200];
		ssize_t received = -1;
		if(send(sockfd,msg.data(),msg.size(),0) == static_cast<ssize_t>(msg.size())){
			received = recv(sockfd,buffer,sizeof(buffer),upload ? MSG_WAITALL : 0);
		}
		if(upload){
			string reply = received > 0 ? string(buffer, received) : "";
			if(reply != "File Uploaded to Server" && reply != "INVALID_UPLOAD") reply = "UPLOAD_UNCONFIRMED";
			cout << reply << endl;
		}else if(received > 0){
			cout << string(buffer, strnlen(buffer, received)) << endl;
		}
		close(sockfd);

	}
	return 0;	
}