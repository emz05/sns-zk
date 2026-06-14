// NOTE: This starter code contains a primitive implementation using the default RabbitMQ protocol.
// You are recommended to look into how to make the communication more efficient,
// for example, modifying the type of exchange that publishes to one or more queues, or
// throttling how often a process consumes messages from a queue so other consumers are not starved for messages
// All the functions in this implementation are just suggestions and you can make reasonable changes as long as
// you continue to use the communication methods that the assignment requires between different processes

#include "ini.h"
#include <bits/fs_fwd.h>
#include <ctime>
#include <google/protobuf/timestamp.pb.h>
#include <google/protobuf/duration.pb.h>
#include <chrono>
#include <semaphore.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unordered_map>
#include <vector>
#include <unordered_set>
#include <filesystem>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <mutex>
#include <stdlib.h>
#include <stdio.h>
#include <cstdlib>
#include <unistd.h>
#include <algorithm>
#include <google/protobuf/util/time_util.h>
#include <grpc++/grpc++.h>
#include <glog/logging.h>
#include "sns.grpc.pb.h"
#include "sns.pb.h"
#include "coordinator.grpc.pb.h"
#include "coordinator.pb.h"

#include <amqp.h>
#include <amqp_tcp_socket.h>
#include <jsoncpp/json/json.h>
#define THREADED
#include <zookeeper/zookeeper.h>


#define log(severity, msg) \
    LOG(severity) << msg;  \
    google::FlushLogFiles(google::severity);

namespace fs = std::filesystem;

using csce438::AllUsers;
using csce438::SynchronizerListReply;
using csce438::SynchService;
using google::protobuf::Duration;
using google::protobuf::Timestamp;
using grpc::ClientContext;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReader;
using grpc::ServerReaderWriter;
using grpc::ServerWriter;
using grpc::Status;
// tl = timeline, fl = follow list
using csce438::TLFL;

int synchID = 1;
int clusterID = 1;
bool isMaster = false;
int total_number_of_registered_synchronizers = 6;
std::string clusterSubdirectory;
std::vector<std::string> otherHosts;
std::unordered_map<std::string, int> timelineLengths;
zhandle_t *handler = nullptr;

std::vector<std::string> get_lines_from_file(std::string);
std::vector<std::string> get_all_users_func(int);
std::vector<std::string> get_tl_or_fl(int, int, bool);
std::vector<std::string> getFollowersOfUser(int);
std::vector<std::string> getFollowingOfUser(int);
bool file_contains_user(std::string filename, std::string user);

int localServerID(){
    return (synchID <= 3) ? 1 : 2;
}

std::string clusterMasterPath(){
    return "/clusters/cluster" + std::to_string(clusterID) + "/master";
}

int parseMasterServerId(const std::string& data){
    std::size_t delim = data.find('|');
    std::string prefix = (delim == std::string::npos) ? data : data.substr(0, delim);
    try{
        return std::stoi(prefix);
    } catch(...){
        return -1;
    }
}

void watcher(zhandle_t* zk, int type, int state, const char* path, void* context){
    (void)zk;
    (void)type;
    (void)state;
    (void)path;
    (void)context;
}

void initZookeeper(const std::string& host){
    if(handler){
        zookeeper_close(handler);
        handler = nullptr;
    }
    handler = zookeeper_init(host.c_str(), watcher, 10000, nullptr, nullptr, 0);
    if(!handler){
        log(ERROR, "failed to initialize ZooKeeper");
    }
    sleep(1);
}

void refreshSynchronizerRole(){
    if(!handler){
        isMaster = false;
        return;
    }

    char buf[256];
    int len = sizeof(buf);
    int rc = zoo_get(handler, clusterMasterPath().c_str(), 0, buf, &len, nullptr);
    if(rc != ZOK){
        isMaster = false;
        return;
    }

    std::string masterInfo(buf, len);
    isMaster = (parseMasterServerId(masterInfo) == localServerID());
}

class SynchronizerRabbitMQ
{
private:
    amqp_connection_state_t usersConn;
    amqp_connection_state_t relationsConn;
    amqp_connection_state_t timelinesConn;
    std::string hostname;
    int port;
    int synchID;
    std::unordered_set<std::string> activeConsumers;
    std::mutex amqpMutex;

    amqp_channel_t channelForQueue(const std::string &queueName) const
    {
        (void)queueName;
        return 1;
    }

    amqp_connection_state_t& connectionForQueue(const std::string &queueName)
    {
        if (queueName.find("_users_queue") != std::string::npos) return usersConn;
        if (queueName.find("_clients_relations_queue") != std::string::npos) return relationsConn;
        return timelinesConn;
    }

    void setupConnection(amqp_connection_state_t &conn)
    {
        conn = amqp_new_connection();
        amqp_socket_t *socket = amqp_tcp_socket_new(conn);
        amqp_socket_open(socket, hostname.c_str(), port);
        amqp_login(conn, "/", 0, 131072, 0, AMQP_SASL_METHOD_PLAIN, "guest", "guest");
        amqp_channel_open(conn, 1);
    }

    void setupRabbitMQ()
    {
        setupConnection(usersConn);
        setupConnection(relationsConn);
        setupConnection(timelinesConn);
    }

    void declareQueue(const std::string &queueName)
    {
        amqp_connection_state_t &conn = connectionForQueue(queueName);
        amqp_channel_t channel = channelForQueue(queueName);
        std::lock_guard<std::mutex> lock(amqpMutex);
        amqp_queue_declare(conn, channel, amqp_cstring_bytes(queueName.c_str()),
                           0, 0, 0, 0, amqp_empty_table);
    }

    void publishMessage(const std::string &queueName, const std::string &message)
    {
        amqp_connection_state_t &conn = connectionForQueue(queueName);
        amqp_channel_t channel = channelForQueue(queueName);
        std::lock_guard<std::mutex> lock(amqpMutex);
        amqp_basic_publish(conn, channel, amqp_empty_bytes, amqp_cstring_bytes(queueName.c_str()),
                           0, 0, NULL, amqp_cstring_bytes(message.c_str()));
    }

    std::string consumeMessage(const std::string &queueName, int timeout_ms = 5000)
    {
        amqp_connection_state_t &conn = connectionForQueue(queueName);
        amqp_channel_t channel = channelForQueue(queueName);
        std::lock_guard<std::mutex> lock(amqpMutex);
        if (!activeConsumers.count(queueName))
        {
            amqp_basic_consume(conn, channel, amqp_cstring_bytes(queueName.c_str()),
                               amqp_empty_bytes, 0, 1, 0, amqp_empty_table);
            activeConsumers.insert(queueName);
        }

        amqp_envelope_t envelope;
        amqp_maybe_release_buffers(conn);

        struct timeval timeout;
        timeout.tv_sec = timeout_ms / 1000;
        timeout.tv_usec = (timeout_ms % 1000) * 1000;

        amqp_rpc_reply_t res = amqp_consume_message(conn, &envelope, &timeout, 0);

        if (res.reply_type != AMQP_RESPONSE_NORMAL)
        {
            return "";
        }

        std::string message(static_cast<char *>(envelope.message.body.bytes), envelope.message.body.len);
        amqp_destroy_envelope(&envelope);
        return message;
    }

public:
    SynchronizerRabbitMQ(const std::string &host, int p, int id) : hostname(host), port(p), synchID(id)
    {
        setupRabbitMQ();
        declareQueue("synch" + std::to_string(synchID) + "_users_queue");
        declareQueue("synch" + std::to_string(synchID) + "_clients_relations_queue");
        declareQueue("synch" + std::to_string(synchID) + "_timeline_queue");
    }

    void publishUserList()
    {
        std::vector<std::string> users = get_all_users_func(synchID);
        std::sort(users.begin(), users.end());
        Json::Value userList;
        for (const auto &user : users)
        {
            userList["users"].append(user);
        }
        Json::FastWriter writer;
        std::string message = writer.write(userList);
        for (int i = 1; i <= total_number_of_registered_synchronizers; ++i)
        {
            if (i == synchID) continue;
            publishMessage("synch" + std::to_string(i) + "_users_queue", message);
        }
    }

    void consumeUserLists()
    {
        std::vector<std::string> allUsers;
        while (true)
        {
            std::string queueName = "synch" + std::to_string(synchID) + "_users_queue";
            std::string message = consumeMessage(queueName, 500);
            if (message.empty()) break;

            Json::Value root;
            Json::Reader reader;
            if (!reader.parse(message, root)) continue;

            for (const auto &user : root["users"])
            {
                allUsers.push_back(user.asString());
            }
        }
        updateAllUsersFile(allUsers);
    }

    void publishClientRelations()
    {
        std::unordered_map<std::string, std::unordered_set<std::string>> relationMap;
        std::vector<std::string> users = get_all_users_func(synchID);

        for (const auto &client : users)
        {
            int clientId = std::stoi(client);
            std::vector<std::string> followers = getFollowersOfUser(clientId);
            for (const auto &follower : followers)
            {
                relationMap[client].insert(follower);
            }

            std::vector<std::string> following = getFollowingOfUser(clientId);
            for (const auto &followedUser : following)
            {
                relationMap[followedUser].insert(client);
            }
        }

        Json::Value relations;
        for (const auto &[followedUser, followers] : relationMap)
        {
            for (const auto &follower : followers)
            {
                relations[followedUser].append(follower);
            }
        }

        Json::FastWriter writer;
        std::string message = writer.write(relations);
        for (int i = 1; i <= total_number_of_registered_synchronizers; ++i)
        {
            if (i == synchID) continue;
            publishMessage("synch" + std::to_string(i) + "_clients_relations_queue", message);
        }
    }

    void consumeClientRelations()
    {
        std::vector<std::string> allUsers = get_all_users_func(synchID);
        std::string queueName = "synch" + std::to_string(synchID) + "_clients_relations_queue";

        while (true)
        {
            std::string message = consumeMessage(queueName, 500);
            if (message.empty()) break;

            Json::Value root;
            Json::Reader reader;
            if (!reader.parse(message, root)) continue;

            for (const auto &client : allUsers)
            {
                std::string followerFile = "./cluster_" + std::to_string(clusterID) + "/" + clusterSubdirectory + "/" + client + "_followers.txt";
                std::string semName = "/" + std::to_string(clusterID) + "_" + clusterSubdirectory + "_" + client + "_followers.txt";
                sem_t *fileSem = sem_open(semName.c_str(), O_CREAT, 0644, 1);
                sem_wait(fileSem);

                std::ofstream followerStream(followerFile, std::ios::app);
                if (root.isMember(client))
                {
                    for (const auto &follower : root[client])
                    {
                        if (!file_contains_user(followerFile, follower.asString()))
                        {
                            followerStream << follower.asString() << std::endl;
                        }
                    }
                }
                sem_post(fileSem);
                sem_close(fileSem);
            }
        }
    }

    // for every client in your cluster, update all their followers' timeline files
    // by publishing your user's timeline file (or just the new updates in them)
    //  periodically to the message queue of the synchronizer responsible for that client
    void publishTimelines()
    {
        // Only master synchronizers publish (slave ones just consume)
        if(!isMaster) return;

        std::vector<std::string> users = get_all_users_func(synchID);

        for (const auto &client : users)
        {
            int clientId = std::stoi(client);
            int client_cluster = ((clientId - 1) % 3) + 1;
            if (client_cluster != clusterID) continue;

            // Read the raw timeline file 
            std::string tlFile = "./cluster_" + std::to_string(clusterID) + "/" +
                                  clusterSubdirectory + "/" + client + "_timeline.txt";
            std::vector<std::string> timeline = get_lines_from_file(tlFile);

            // Only publish new entries since last check, tracked by line count
            int prevLen = timelineLengths.count(client) ? timelineLengths[client] : 0;
            if((int)timeline.size() <= prevLen) continue;

            std::vector<std::string> newLines(timeline.begin() + prevLen, timeline.end());

            std::vector<std::string> followers = getFollowersOfUser(clientId);
            if(followers.empty()) continue;

            for (const auto &follower : followers)
            {
                int followerId = std::stoi(follower);
                int followerCluster = ((followerId - 1) % 3) + 1;
                if (followerCluster == clusterID) continue;

                Json::Value msg;
                msg["from_user"] = client;
                msg["to_user"]   = follower;
                Json::Value entries(Json::arrayValue);
                for(const auto& line : newLines) entries.append(line);
                msg["timeline_entries"] = entries;

                Json::FastWriter writer;
                std::string payload = writer.write(msg);

                // Send to both master and slave synchronizer of follower's cluster
                // Master synch ID = followerCluster, Slave synch ID = followerCluster + 3
                publishMessage("synch" + std::to_string(followerCluster) + "_timeline_queue", payload);
                publishMessage("synch" + std::to_string(followerCluster + 3) + "_timeline_queue", payload);
            }

            timelineLengths[client] = (int)timeline.size();
        }
    }

    // For each client in your cluster, consume messages from your timeline queue and modify your client's timeline files based on what the users they follow posted to their timeline
    void consumeTimelines()
    {
        std::string queueName = "synch" + std::to_string(synchID) + "_timeline_queue";

        // for all available messages 
        while(true)
        {
            std::string message = consumeMessage(queueName, 500);
            if(message.empty()) break;

            Json::Value root;
            Json::Reader reader;
            if(!reader.parse(message, root)) continue;
            
            std::string toUser = root["to_user"].asString();
            if (toUser.empty()) {continue;}
            if (!root.isMember("timeline_entries") || root["timeline_entries"].empty()) { continue; }


            // Write to this user's following feed 
            std::string feedFile = "./cluster_" + std::to_string(clusterID) + "/" +
                                    clusterSubdirectory + "/" + toUser + "_following.txt";
            std::string semName  = "/synch_" + std::to_string(clusterID) + "_" +
                                    clusterSubdirectory + "_" + toUser + "_ff";
            sem_t* sem = sem_open(semName.c_str(), O_CREAT, 0644, 1);
            sem_wait(sem);

            std::ofstream feed(feedFile, std::ios::app);
            // build up message
            int lineCount = 0;
            for(const auto& entry : root["timeline_entries"]){
                feed << entry.asString() << "\n";
                lineCount++;
                if(lineCount % 3 == 0) feed << "\n"; // blank line between posts
            }

            sem_post(sem);
            sem_close(sem);

        }
    }

private:
    void updateAllUsersFile(const std::vector<std::string> &users)
    {

        std::string usersFile = "./cluster_" + std::to_string(clusterID) + "/" + clusterSubdirectory + "/all_users.txt";
        std::string semName = "/" + std::to_string(clusterID) + "_" + clusterSubdirectory + "_all_users.txt";
        sem_t *fileSem = sem_open(semName.c_str(), O_CREAT, 0644, 1);
        sem_wait(fileSem);

        std::ofstream userStream(usersFile, std::ios::app);
        for (std::string user : users)
        {
            if (!file_contains_user(usersFile, user))
            {
                userStream << user << std::endl;
            }
        }
        sem_post(fileSem);
        sem_close(fileSem);
    }
};

void run_synchronizer(SynchronizerRabbitMQ &rabbitMQ);

class SynchServiceImpl final : public SynchService::Service
{
    // You do not need to modify this in any way
};

void RunServer(std::string port_no, int synchID)
{
    // localhost = 127.0.0.1
    std::string server_address("127.0.0.1:" + port_no);
    log(INFO, "Starting synchronizer server at " + server_address);
    SynchServiceImpl service;
    // grpc::EnableDefaultHealthCheckService(true);
    // grpc::reflection::InitProtoReflectionServerBuilderPlugin();
    ServerBuilder builder;
    // Listen on the given address without any authentication mechanism.
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    // Register "service" as the instance through which we'll communicate with
    // clients. In this case it corresponds to an *synchronous* service.
    builder.RegisterService(&service);
    // Finally assemble the server.
    std::unique_ptr<Server> server(builder.BuildAndStart());
    std::cout << "Server listening on " << server_address << std::endl;

    // Initialize RabbitMQ connection
    const char *rabbitHost = std::getenv("RABBITMQ_HOST");
    std::string rabbitmqHost = rabbitHost ? rabbitHost : "localhost";
    SynchronizerRabbitMQ rabbitMQ(rabbitmqHost, 5672, synchID);

    std::thread t1(run_synchronizer, std::ref(rabbitMQ));

    // Create a consumer thread
    std::thread consumerThread([&rabbitMQ]()
                               {
        while (true) {
            rabbitMQ.consumeUserLists();
            rabbitMQ.consumeClientRelations();
            rabbitMQ.consumeTimelines();
            std::this_thread::sleep_for(std::chrono::seconds(5));
            // you can modify this sleep period as per your choice
        } });

    server->Wait();

    //   t1.join();
    //   consumerThread.join();
}

int main(int argc, char **argv)
{
    std::string zkIP      = "127.0.0.1";
    std::string zkPort    = "2181";
    std::string port      = "3029";

    if(argc >= 2 && std::string(argv[1]).find(".ini") != std::string::npos){
        mINI::INIFile file(argv[1]);
        mINI::INIStructure ini;
        file.read(ini);
        synchID   = std::stoi(ini["Server"]["SYNCH_ID"]);
        port      = ini["Server"]["SYNCH_PORT"];
        zkIP      = ini["Server"]["COORDINATOR_IP"];
        zkPort    = ini["Server"]["COORDINATOR_PORT"];
    } else {
        int opt = 0;
        while ((opt = getopt(argc, argv, "h:k:p:i:")) != -1){
            switch (opt){
            case 'h': zkIP      = optarg; break;
            case 'k': zkPort    = optarg; break;
            case 'p': port      = optarg; break;
            case 'i': synchID   = std::stoi(optarg); break;
            default:  std::cerr << "Invalid Command Line Argument\n";
            }
        }
    }

    clusterID = ((synchID - 1) % 3) + 1;
    clusterSubdirectory = (localServerID() == 1) ? "1" : "2";

    std::string clusterDir = "./cluster_" + std::to_string(clusterID) + "/" + clusterSubdirectory;
    fs::create_directories(clusterDir);

    FLAGS_logbuflevel = -1;
    FLAGS_timestamp_in_logfile_name = 0;
    FLAGS_minloglevel = 0;
    FLAGS_log_dir = ".";
    std::string log_file_name = "synchronizer-" + std::to_string(synchID);
    google::InitGoogleLogging(log_file_name.c_str());

    initZookeeper(zkIP + ":" + zkPort);
    refreshSynchronizerRole();
    log(INFO, "Synchronizer " + std::to_string(synchID) + " watching cluster " +
              std::to_string(clusterID) + " directory " + clusterSubdirectory +
              " as " + (isMaster ? "publisher" : "consumer-only"));

    RunServer(port, synchID);
    return 0;
}

void run_synchronizer(SynchronizerRabbitMQ &rabbitMQ)
{
    while (true)
    {
        refreshSynchronizerRole();
        sleep(5);
        if(!isMaster) continue;

        rabbitMQ.publishUserList();

        rabbitMQ.publishClientRelations();

        rabbitMQ.publishTimelines();
    }
    return;
}

std::vector<std::string> get_lines_from_file(std::string filename)
{
    std::vector<std::string> users;
    std::string user;
    std::ifstream file;
    std::string semName = "/" + std::to_string(clusterID) + "_" + clusterSubdirectory + "_" + filename;
    sem_t *fileSem = sem_open(semName.c_str(), O_CREAT, 0644, 1);
    file.open(filename);
    if (file.peek() == std::ifstream::traits_type::eof())
    {
        // return empty vector if empty file
        // std::cout<<"returned empty vector bc empty file"<<std::endl;
        file.close();
        sem_close(fileSem);
        return users;
    }
    while (file)
    {
        getline(file, user);

        if (!user.empty())
            users.push_back(user);
    }

    file.close();
    sem_close(fileSem);

    return users;
}

bool file_contains_user(std::string filename, std::string user)
{
    std::vector<std::string> users;
    // check username is valid
    std::string semName = "/" + std::to_string(clusterID) + "_" + clusterSubdirectory + "_" + filename;
    sem_t *fileSem = sem_open(semName.c_str(), O_CREAT, 0644, 1);
    users = get_lines_from_file(filename);
    for (int i = 0; i < users.size(); i++)
    {
        // std::cout<<"Checking if "<<user<<" = "<<users[i]<<std::endl;
        if (user == users[i])
        {
            // std::cout<<"found"<<std::endl;
            sem_close(fileSem);
            return true;
        }
    }
    // std::cout<<"not found"<<std::endl;
    sem_close(fileSem);
    return false;
}

std::vector<std::string> get_all_users_func(int synchID)
{
    // read all_users file master and client for correct serverID
    // std::string master_users_file = "./master"+std::to_string(synchID)+"/all_users";
    // std::string slave_users_file = "./slave"+std::to_string(synchID)+"/all_users";
    std::string clusterID = std::to_string(((synchID - 1) % 3) + 1);
    std::string master_users_file = "./cluster_" + clusterID + "/1/all_users.txt";
    std::string slave_users_file = "./cluster_" + clusterID + "/2/all_users.txt";
    // take longest list and package into AllUsers message
    std::vector<std::string> master_user_list = get_lines_from_file(master_users_file);
    std::vector<std::string> slave_user_list = get_lines_from_file(slave_users_file);

    if (master_user_list.size() >= slave_user_list.size())
        return master_user_list;
    else
        return slave_user_list;
}

std::vector<std::string> get_tl_or_fl(int synchID, int clientID, bool tl)
{
    // std::string master_fn = "./master"+std::to_string(synchID)+"/"+std::to_string(clientID);
    // std::string slave_fn = "./slave"+std::to_string(synchID)+"/" + std::to_string(clientID);
    std::string master_fn = "cluster_" + std::to_string(clusterID) + "/1/" + std::to_string(clientID);
    std::string slave_fn = "cluster_" + std::to_string(clusterID) + "/2/" + std::to_string(clientID);
    if (tl)
    {
        master_fn.append("_timeline.txt");
        slave_fn.append("_timeline.txt");
    }
    else
    {
        master_fn.append("_followers.txt");
        slave_fn.append("_followers.txt");
    }

    std::vector<std::string> m = get_lines_from_file(master_fn);
    std::vector<std::string> s = get_lines_from_file(slave_fn);

    if (m.size() >= s.size())
    {
        return m;
    }
    else
    {
        return s;
    }
}

 std::vector<std::string> getFollowersOfUser(int ID)
  {
      std::string followerFile = "cluster_" + std::to_string(clusterID) + "/" +
                                 clusterSubdirectory + "/" +
                                 std::to_string(ID) + "_followers.txt";
      std::vector<std::string> followers = get_lines_from_file(followerFile);
      return followers;
  }

std::vector<std::string> getFollowingOfUser(int ID)
{
    std::string followingFile = "cluster_" + std::to_string(clusterID) + "/" +
                                clusterSubdirectory + "/" +
                                std::to_string(ID) + "_follow_list.txt";
    return get_lines_from_file(followingFile);
}
