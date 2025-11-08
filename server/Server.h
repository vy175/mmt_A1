#ifndef SERVER_H
#define SERVER_H

#include <string>
#include <vector>
#include <map>
#include <mutex> // de bao ve du lieu chung khi dung da luong

using namespace std;

struct ClientInfo {
    string hostname;
    int p2pPort; // port ma client lang nghe de chia se file
    vector<string> fileList; // danh sach file co the share
};

class Server {
public:
    Server(int port);
    void start();
private:
    int serverPort;
    int serverSocket;

    mutex clients_mutex; // mutex bao ve du lieu chung khi nhieu luong truy cap
    
    map<string, ClientInfo> clients; // luu client, key la hostname, value la info
    map<int, string> socketToHostname; // map lien ket socket voi hostname de de dang quan ly (tim kiem/xoa) khi ngat ket noi

    void handleClientContinuous(int clientSocket); // ham xu ly ket noi lien tuc trong mot luong rieng
    void processMessage(int clientSocket, const string &msg); // ham xu ly tin nhan
    void cleanupClient(int clientSocket); // ham xu ly khi client ngat ket noi
};

#endif