#include <iostream>
#include <thread>
#include <memory>
#include <unordered_map>
#include <mutex>
#include <winsock2.h>
#include <ws2tcpip.h>

#pragma comment(lib, "ws2_32.lib")

#include "BasicMsg.pb.h"

// 用户信息结构
struct UserInfo {
    int user_id;
    SOCKET socket;
    time_t last_active;
};

// 服务器类
class GameServer {
private:
    SOCKET server_socket;
    std::unordered_map<int, UserInfo> users;  // 用户id -> 用户信息
    std::unordered_map<SOCKET, int> socket_to_user;  // Socket -> 用户id
    std::mutex users_mutex;
    bool running;
    int next_user_id = 1000;

public:
    GameServer() : server_socket(INVALID_SOCKET), running(false) {}

    ~GameServer() {
        Stop();
    }

    // 初始化服务器
    bool Initialize(int port = 8888) {
        // 初始化Winsock
        WSADATA wsaData;
        if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
            std::cerr << "WSAStartup failed" << std::endl;
            return false;
        }

        // 创建Socket
        server_socket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        if (server_socket == INVALID_SOCKET) {
            std::cerr << "Socket creation failed: " << WSAGetLastError() << std::endl;
            WSACleanup();
            return false;
        }

        // 设置Socket选项
        int opt = 1;
        setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, (char*)&opt, sizeof(opt));

        // 绑定地址和端口
        sockaddr_in server_addr{};
        server_addr.sin_family = AF_INET;
        server_addr.sin_addr.s_addr = INADDR_ANY;
        server_addr.sin_port = htons(port);

        if (bind(server_socket, (sockaddr*)&server_addr, sizeof(server_addr)) == SOCKET_ERROR) {
            std::cerr << "Bind failed: " << WSAGetLastError() << std::endl;
            closesocket(server_socket);
            WSACleanup();
            return false;
        }

        // 开始监听
        if (listen(server_socket, SOMAXCONN) == SOCKET_ERROR) {
            std::cerr << "Listen failed: " << WSAGetLastError() << std::endl;
            closesocket(server_socket);
            WSACleanup();
            return false;
        }

        std::cout << "Server started on port " << port << std::endl;
        return true;
    }

    // 启动服务器
    void Start() {
        running = true;

        // 接受客户端连接的线程
        std::thread accept_thread(&GameServer::AcceptClients, this);

        // 主循环
        while (running) {
            std::this_thread::sleep_for(std::chrono::seconds(1));

            // 可以在这里添加定期任务，比如清理超时用户
            CleanupInactiveUsers();
        }

        accept_thread.join();
    }

    // 停止服务器
    void Stop() {
        running = false;

        if (server_socket != INVALID_SOCKET) {
            closesocket(server_socket);
            server_socket = INVALID_SOCKET;
        }

        // 清理所有客户端连接
        std::lock_guard<std::mutex> lock(users_mutex);
        for (auto& pair : users) {
            closesocket(pair.second.socket);
        }
        users.clear();
        socket_to_user.clear();

        WSACleanup();
    }

private:
    // 接受客户端连接
    void AcceptClients() {
        while (running) {
            sockaddr_in client_addr{};
            int addr_len = sizeof(client_addr);

            SOCKET client_socket = accept(server_socket, (sockaddr*)&client_addr, &addr_len);
            if (client_socket == INVALID_SOCKET) {
                if (running) {
                    std::cerr << "Accept failed: " << WSAGetLastError() << std::endl;
                }
                continue;
            }

            char client_ip[INET_ADDRSTRLEN];
            inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, INET_ADDRSTRLEN);
            std::cout << "New client connected: " << client_ip << ":" << ntohs(client_addr.sin_port) << std::endl;

            // 为每个客户端创建处理线程
            std::thread client_thread(&GameServer::HandleClient, this, client_socket);
            client_thread.detach();
        }
    }

    // 处理客户端连接
    void HandleClient(SOCKET client_socket) {
        char buffer[4096];

        while (running) {
            // 先接收消息长度（4字节）
            int message_length = 0;
            int bytes_received = recv(client_socket, (char*)&message_length, 4, 0);

            if (bytes_received <= 0) {
                if (bytes_received == 0) {
                    std::cout << "Client disconnected" << std::endl;
                }
                else {
                    std::cerr << "Receive error: " << WSAGetLastError() << std::endl;
                }
                break;
            }

            // 确保我们收到的是正确的长度
            if (bytes_received != 4) {
                std::cerr << "Invalid message length header" << std::endl;
                break;
            }

            // 接收消息体
            int total_received = 0;
            while (total_received < message_length) {
                bytes_received = recv(client_socket, buffer + total_received,
                    message_length - total_received, 0);
                if (bytes_received <= 0) {
                    break;
                }
                total_received += bytes_received;
            }

            if (total_received != message_length) {
                std::cerr << "Incomplete message received" << std::endl;
                break;
            }

            // 解析Protobuf消息
            NetworkMessages::ClientMessage client_msg;
            if (!client_msg.ParseFromArray(buffer, message_length)) {
                std::cerr << "Failed to parse message" << std::endl;
                continue;
            }

            // 处理消息
            ProcessMessage(client_socket, client_msg);
        }

        // 客户端断开连接，清理用户
        ClientDisconnected(client_socket);
        closesocket(client_socket);
    }

    // 处理收到的消息
    void ProcessMessage(SOCKET client_socket, const NetworkMessages::ClientMessage& msg) {
        int userId = -1;

        // 查找此socket对应的用户名
        {
            std::lock_guard<std::mutex> lock(users_mutex);
            auto it = socket_to_user.find(client_socket);
            if (it != socket_to_user.end()) {
                userId = it->second;
            }
        }

        // 根据消息类型处理
        switch (msg.msg_case()) {
        case NetworkMessages::ClientMessage::MsgCase::kC2SLogin: {
            const auto& login = msg.c2s_login();
            HandleLogin(client_socket, login.playerid());
            break;
        }
        case NetworkMessages::ClientMessage::MsgCase::kC2SLogout: {
            const auto& logout = msg.c2s_logout();
            HandleLogout(logout.playerid(), client_socket);
            break;
        }
        case NetworkMessages::ClientMessage::MsgCase::kC2SPing: {
            if (userId > 0) {
                const auto& ping = msg.c2s_ping();
                HandlePing(client_socket, userId, ping.timestamp());
            }
            else {
                std::cout << "Received ping from unregistered user" << std::endl;
            }
            break;
        }
        default:
            std::cout << "Received unknown message type" << std::endl;
            break;
        }
    }

    // 处理登录
    void HandleLogin(SOCKET client_socket, const int& playerId) {
        std::lock_guard<std::mutex> lock(users_mutex);

        NetworkMessages::ServerMessage response;
        NetworkMessages::S2C_LoginRet* login_result = response.mutable_s2c_login_result();

        // 检查用户是否已登录
        if (users.find(playerId) != users.end()) {
            login_result->set_playerid(playerId);
            std::cout << "Login failed: User " << playerId << " already logged in" << std::endl;
        }
        else {
            // todo:验证登录
            if (true) {
                // 注册用户
                UserInfo user;
                user.user_id = playerId;
                user.socket = client_socket;
                user.last_active = time(nullptr);

                users[playerId] = user;
                socket_to_user[client_socket] = playerId;

                login_result->set_playerid(playerId);

                std::cout << "User " << playerId << " logged in successfully" << std::endl;
            }
            else {
                //todo:验证失败
            }
        }

        SendMessage(client_socket, response);
    }

    // 处理登出
    void HandleLogout(const int& playerId, SOCKET client_socket) {
        std::lock_guard<std::mutex> lock(users_mutex);

        auto it = users.find(playerId);
        if (it != users.end() && it->second.socket == client_socket) {
            // 移除用户
            socket_to_user.erase(client_socket);
            users.erase(it);
            std::cout << "User " << playerId << " logged out" << std::endl;
        }
    }

    // 处理Ping
    void HandlePing(SOCKET client_socket, const int& userId, int64_t sendTimestamp) {
        std::lock_guard<std::mutex> lock(users_mutex);

        // 更新用户最后活跃时间
        auto it = users.find(userId);
        if (it != users.end()) {
            it->second.last_active = time(nullptr);
        }

        // 发送Pong响应
        NetworkMessages::ServerMessage response;
        NetworkMessages::S2C_Pong* pong = response.mutable_s2c_pong();
        pong->set_sendtimestamp(sendTimestamp);
        pong->set_receivetimestamp(time(nullptr));

        SendMessage(client_socket, response);

        std::cout << "Responded to ping from user " << userId << std::endl;
    }

    // 客户端断开连接
    void ClientDisconnected(SOCKET client_socket) {
        std::lock_guard<std::mutex> lock(users_mutex);

        auto it = socket_to_user.find(client_socket);
        if (it != socket_to_user.end()) {
            int64_t userId = it->second;
            users.erase(userId);
            socket_to_user.erase(it);
            std::cout << "User " << userId << " disconnected" << std::endl;
        }
    }

    // 清理不活跃用户
    void CleanupInactiveUsers() {
        std::lock_guard<std::mutex> lock(users_mutex);
        time_t now = time(nullptr);

        for (auto it = users.begin(); it != users.end(); ) {
            if (now - it->second.last_active > 300) {  // 5分钟无活动
                std::cout << "Cleaning up inactive user: " << it->first << std::endl;
                socket_to_user.erase(it->second.socket);
                closesocket(it->second.socket);
                it = users.erase(it);
            }
            else {
                ++it;
            }
        }
    }

    // 发送消息到客户端
    bool SendMessage(SOCKET client_socket, const NetworkMessages::ServerMessage& msg) {
        // 序列化消息
        std::string serialized_msg = msg.SerializeAsString();
        int message_length = serialized_msg.size();

        // 先发送消息长度
        if (send(client_socket, (char*)&message_length, 4, 0) != 4) {
            return false;
        }

        // 发送消息体
        if (send(client_socket, serialized_msg.c_str(), message_length, 0) != message_length) {
            return false;
        }

        return true;
    }
};

// 主函数
int main() {
    GameServer server;

    if (!server.Initialize(8888)) {
        std::cerr << "Failed to initialize server" << std::endl;
        return 1;
    }

    std::cout << "Game Server Started. Press Ctrl+C to stop." << std::endl;

    server.Start();

    return 0;
}