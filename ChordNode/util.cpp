#include "util.h"

long long int gethash(string key){
    unsigned char obuf[41];
    char finalHash[41];
    string keyHash = "";
    unsigned int i;
    long long int mod = pow(2,4); /// here m value is equal to 11 so total 0 to 2^11 -1 position available for nodes
 
    unsigned char unsigned_key[key.length()+1];
    for(i=0;i<key.length();i++){
        unsigned_key[i] = key[i];
    }
    unsigned_key[i] = '\0';


    SHA1(unsigned_key,sizeof(unsigned_key),obuf);
    for (i = 0; i < 11/8; i++) {
        sprintf(finalHash,"%d",obuf[i]);
        keyHash += finalHash;
    }

    long long int hash = stoll(keyHash) % mod;

    return hash;
}

void printprompt(){
	cout << "$ ";
}

vector<string> splitcommand(string input){ /// splits command via space and returns vector of string
	stringstream ss(input);
	vector<string> result;
	string temp;
	while(ss >> temp){
		result.push_back(temp);
	}
	return result;
}

int newconnection(string ip, string portno){
    
    // gethostbyname can return shared storage overwritten by another worker.
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo *address = nullptr;
    if(getaddrinfo(ip.c_str(), portno.c_str(), &hints, &address) != 0) return -1;
    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if(sockfd < 0){
        freeaddrinfo(address);
        return -1;
    }
    int result = connect(sockfd, address->ai_addr, address->ai_addrlen);
    freeaddrinfo(address);
    if(result < 0){
        close(sockfd);
        return -1;
    }
    return sockfd;
}

int connectwithretry(string ip, string portno, int attempts, int delayseconds){
    for(int i=0;i<attempts;i++){
        int sockfd = newconnection(ip,portno);
        if(sockfd != -1){
            return sockfd;
        }
        sleep(delayseconds);
    }
    return -1;
}