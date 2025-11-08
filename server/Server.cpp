#include "Server.h"
#include <iostream>
#include <sys/socket.h> // socket api
#include <arpa/inet.h> // chuyen doi ip/port
#include <unistd.h> // read/write/close
#include <cstring>
#include <sstream>
#include <thread> // ho tro da luong
#include <algorithm> // ho tro std::find

using namespace std;

Server::Server(int port) : serverPort(port) {}

void Server::start() {
    serverSocket = socket(AF_INET, SOCK_STREAM, 0);  // tao tcp tren ipv4
    if(serverSocket < 0) {
        perror("Socket creation failed");
        return;
    }

    // tuy chon: cho phep tai su dung dia chi/port ngay lap tuc sau khi server sap
    int opt = 1;
    if (setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))) {
        perror("setsockopt");
        return;
    }

    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_addr.s_addr = INADDR_ANY;
    serverAddr.sin_port = htons(serverPort);

    if(::bind(serverSocket, (struct sockaddr*)&serverAddr, sizeof(serverAddr)) < 0) {
        perror("Bind failed");
        return;
    }

    if(listen(serverSocket, 10) < 0) { // tang buffer len 10
        perror("Listen failed");
        return;
    }

    cout << "Server listening on port " << serverPort << "...\n";

    while(true) { // lap de luon doi client
        sockaddr_in clientAddr{};
        socklen_t addrLen = sizeof(clientAddr);
        int clientSock = accept(serverSocket, (struct sockaddr*)&clientAddr, &addrLen); 
        if(clientSock < 0) {
            perror("Accept failed");
            continue;
        }

        cout << "Client connected (Socket: " << clientSock << ").\n";
        
        // khoi tao mot luong moi de xu ly client nay lien tuc
        // su dung std::thread va chuyen tham so
        std::thread clientThread(&Server::handleClientContinuous, this, clientSock);
        clientThread.detach(); // tach luong de no tu quan ly sau khi ket thuc
    }
}

// xu ly client lien tuc trong luong rieng
void Server::handleClientContinuous(int clientSocket) {
    char buffer[1024] = {0};
    int val;

    // vong lap de doc cac tin nhan lien tuc tu cung mot ket noi
    // doc cho den khi client dong ket noi (val=0) hoac co loi (val<0)
    while((val = read(clientSocket, buffer, sizeof(buffer) - 1)) > 0) {
        // dam bao tin nhan duoc ket thuc bang null
        buffer[val] = '\0'; 
        string msg(buffer, val);
        
        cout << "Received on socket " << clientSocket << ": " << msg << "\n";
        
        processMessage(clientSocket, msg);
        memset(buffer, 0, sizeof(buffer)); // xoa bo dem
    }

    // don dep tai nguyen khi client ngat ket noi
    cleanupClient(clientSocket);
}

void Server::cleanupClient(int clientSocket) {
    std::lock_guard<std::mutex> lock(clients_mutex); // khoa mutex khi truy cap du lieu chung
    
    // tim hostname tuong ung voi socket
    auto it_socket = socketToHostname.find(clientSocket);
    
    if (it_socket != socketToHostname.end()) {
        string hostname = it_socket->second;
        
        // xoa thong tin client khoi ca hai map
        clients.erase(hostname);
        socketToHostname.erase(it_socket);
        
        cout << "Client " << hostname << " (Socket: " << clientSocket << ") cleaned up and removed.\n";
    } else {
        cout << "Client (Socket: " << clientSocket << ") disconnected, but was not registered.\n";
    }

    close(clientSocket);
}

void Server::processMessage(int clientSocket, const std::string &msg) {
    std::lock_guard<std::mutex> lock(clients_mutex); // khoa mutex khi truy cap du lieu chung

    if(msg.find("REGISTER") == 0) {
        // register <hostname> <p2pport>
        std::istringstream iss(msg);
        std::string command, hostname;
        int p2pPort; // doi ten bien thanh p2pport (port peer-to-peer)
        iss >> command >> hostname >> p2pPort;

        if(hostname.empty() || p2pPort <= 0) {
            const char* reply = "ERROR: Invalid REGISTER command (Usage: REGISTER <hostname> <p2pPort>)\n";
            send(clientSocket, reply, strlen(reply), 0);
            return;
        }

        // 1. luu thong tin client
        ClientInfo ci;
        ci.hostname = hostname;
        ci.p2pPort = p2pPort;
        clients[hostname] = ci; // neu hostname da ton tai, se duoc cap nhat

        // 2. lien ket socket voi hostname
        socketToHostname[clientSocket] = hostname;

        const char* reply = "REGISTERED\n";
        send(clientSocket, reply, strlen(reply), 0);
    }
    else if(msg.find("PING") == 0) {
        // ping cua client gui len server de bao con song
        const char* reply = "ALIVE\n";
        send(clientSocket, reply, strlen(reply), 0);
    }
    else if(msg.find("PUBLISH") == 0) {
        // publish <localfile> <repofile>
        std::istringstream iss(msg);
        std::string command, localFile, repoFile;
        iss >> command >> localFile >> repoFile;

        // lay hostname tu map lien ket socket voi hostname
        auto it_socket = socketToHostname.find(clientSocket);
        if(it_socket == socketToHostname.end()) {
            const char* reply = "ERROR: Client not registered\n";
            send(clientSocket, reply, strlen(reply), 0);
            return;
        }
        std::string hostname = it_socket->second;

        // them repofile vao filelist cua client
        auto &fileList = clients[hostname].fileList;
        // kiem tra xem file da duoc publish chua
        if(std::find(fileList.begin(), fileList.end(), repoFile) == fileList.end()) {
            fileList.push_back(repoFile);
            cout << hostname << " published: " << repoFile << "\n";
            const char* reply = "PUBLISHED\n";
            send(clientSocket, reply, strlen(reply), 0);
        } else {
            const char* reply = "ALREADY PUBLISHED\n";
            send(clientSocket, reply, strlen(reply), 0);
        }
    }
    else if(msg.find("DISCOVER") == 0) {
        // lenh discover cua server shell: discover hostname
        std::istringstream iss(msg);
        std::string command, targetHost;
        iss >> command >> targetHost;

        auto it = clients.find(targetHost);
        if(it != clients.end()) {
            std::string fileList = "Files of " + targetHost + ": ";
            for(const auto &f : it->second.fileList) {
                fileList += f + ",";
            }
            if(fileList.back() == ',') fileList.pop_back(); // remove last comma
            fileList += "\n";
            send(clientSocket, fileList.c_str(), fileList.size(), 0);
        } else {
            const char* reply = "ERROR: Host not found\n";
            send(clientSocket, reply, strlen(reply), 0);
        }
    }
    else if(msg.find("LOOKUP") == 0) {
        // lenh moi: client gui lookup <fname> de tim nguon (thay cho fetch gui len server)
        // server tra ve danh sach cac nguon: <hostname1>:<p2pport1>,<hostname2>:<p2pport2>
        std::istringstream iss(msg);
        std::string command, repoFile;
        iss >> command >> repoFile;

        if(repoFile.empty()) {
            const char* reply = "ERROR: Invalid LOOKUP command (Usage: LOOKUP <fname>)\n";
            send(clientSocket, reply, strlen(reply), 0);
            return;
        }

        std::string sources = "SOURCES ";
        int count = 0;
        // duyet qua tat ca client de tim client co file
        for(const auto &pair : clients) {
            const ClientInfo &ci = pair.second;
            // kiem tra xem repofile co trong filelist cua client khong
            if(std::find(ci.fileList.begin(), ci.fileList.end(), repoFile) != ci.fileList.end()) {
                // dinh dang phan hoi: <hostname>:<p2pport>
                sources += ci.hostname + ":" + std::to_string(ci.p2pPort) + ",";
                count++;
            }
        }

        if(count > 0) {
            sources.pop_back(); // xoa dau phay cuoi cung
            sources += "\n";
            send(clientSocket, sources.c_str(), sources.size(), 0); // tra ve danh sach nguon
        } else {
            const char* reply = "NOT FOUND\n";
            send(clientSocket, reply, strlen(reply), 0);
        }
    }
    else {
        const char* reply = "UNKNOWN COMMAND\n";
        send(clientSocket, reply, strlen(reply), 0);
    }
}