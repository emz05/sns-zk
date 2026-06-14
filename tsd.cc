// -*- coding: utf-8 -*-
// Copyright (C) <2026> <Texas A&M University>
//
// This program is free software: you can redistribute it and/or modify it
// under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful, but
// WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
// Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.
//
// For AGPL-specific network service requirements, see the full license.
//


#include <ctime>

#include <google/protobuf/timestamp.pb.h>
#include <google/protobuf/duration.pb.h>

#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <stdlib.h>
#include <unistd.h>
#include <google/protobuf/util/time_util.h>
#include <grpc++/grpc++.h>
#include <glog/logging.h>
#define log(severity, msg) LOG(severity) << msg; google::FlushLogFiles(google::severity); 

#include "sns.grpc.pb.h"
#include "ini.h"

#include <sstream>
#include <algorithm>
#include <atomic>
#include <thread>
#include <fstream>
#include <mutex>
#include <semaphore.h>
#include <fcntl.h>
#include <sys/stat.h>

#define THREADED
#include <zookeeper/zookeeper.h>

using google::protobuf::Timestamp;
using google::protobuf::Duration;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReader;
using grpc::ServerReaderWriter;
using grpc::ServerWriter;
using grpc::Status;
using csce_dsc::Message;
using csce_dsc::ListReply;
using csce_dsc::Request;
using csce_dsc::Reply;
using csce_dsc::SNSService;

// zookeeper
zhandle_t * handler = nullptr;
std::string zoo_path = "/nodes";

bool    g_isMaster        = false;
int     g_clusterID       = 1;
int     g_serverID        = 1;
std::string g_clusterDir  = "./cluster_1/1/";  
std::unique_ptr<csce_dsc::SNSService::Stub>  slave_stub_;

// Returns path inside this server's cluster directory
std::string clusterPath(const std::string& filename){
    return g_clusterDir + filename;
}

sem_t* semOpen(const std::string& name){
    return sem_open(name.c_str(), O_CREAT, 0644, 1);
}
void semClose(sem_t* s){ if(s && s != SEM_FAILED){ sem_close(s); } }

void watcher(zhandle_t* handler, int type, int state, const char* path, void* context){
  if(type == ZOO_SESSION_EVENT){
    if(state == ZOO_CONNECTED_STATE){
      // connected
      log(INFO, "Connected to Zookeeper");
    }
    else if(state == ZOO_EXPIRED_SESSION_STATE){
      // expired
      log(INFO, "Zookeeper session expired");
    }
  } else if( type == ZOO_CHILD_EVENT){
    // change in server list
    log(INFO, "Updating server list");
  }
  (void)path;
}

std::string serverZnodePath(int cluster, int server){
  return zoo_path + "/cluster" + std::to_string(cluster) + "_server" + std::to_string(server);
}

std::string clusterRootPath(int cluster){
  return "/clusters/cluster" + std::to_string(cluster);
}

std::string clusterMasterPath(int cluster){
  return clusterRootPath(cluster) + "/master";
}

std::string makeMasterData(const std::string& hostname, const std::string& port){
  return std::to_string(g_serverID) + "|" + hostname + ":" + port;
}

std::string parseAddrFromMasterData(const std::string& data){
  std::size_t delim = data.find('|');
  if(delim == std::string::npos){ return data; }
  return data.substr(delim + 1);
}

int parseServerIdFromMasterData(const std::string& data){
  std::size_t delim = data.find('|');
  std::string prefix = (delim == std::string::npos) ? data : data.substr(0, delim);
  try{
    return std::stoi(prefix);
  } catch(...){
    return -1;
  }
}

void ensurePersistentPath(const std::string& path){
  int rc = zoo_create(handler, path.c_str(), "", 0, &ZOO_OPEN_ACL_UNSAFE, 0, nullptr, 0);
  if(rc != ZOK && rc != ZNODEEXISTS){
    log(ERROR, "failed to create znode path " + path);
  }
}

void registerNode(const std::string& host, int cluster, int server,
                  const std::string& hostname, const std::string& port){

  // zhandle_t *zookeeper_init(const char *host, watcher_fn watcher, int recv_timeout, const clientid_t *clientid, void *context, int flags)
  handler = zookeeper_init(host.c_str(), watcher, 10000, nullptr, nullptr, 0);
  if (!handler){ log(ERROR, "zoo init failed"); }
  sleep(1);

  ensurePersistentPath(zoo_path);
  ensurePersistentPath("/clusters");
  ensurePersistentPath(clusterRootPath(cluster));

  std::string znode_path = serverZnodePath(cluster, server);
  std::string znode_data = hostname + ":" + port;

  char buf[512];

  int rc = zoo_create(handler, znode_path.c_str(), znode_data.c_str(), (int)znode_data.size(), &ZOO_OPEN_ACL_UNSAFE, ZOO_EPHEMERAL, buf, sizeof(buf));

  if(rc == ZOK){ 
    log(INFO, "server registered at " + znode_path); 
  }
  else if(rc == ZNODEEXISTS){
    log(INFO, "node expiring, reattempting");
    sleep(12);
    rc = zoo_create(handler, znode_path.c_str(), znode_data.c_str(), (int)znode_data.size(), &ZOO_OPEN_ACL_UNSAFE, ZOO_EPHEMERAL, buf, sizeof(buf));
    if(rc == ZOK){ 
      log(INFO, "server registered at " + znode_path); 
    }
    else{ log(ERROR, "failed server registration reattempt"); }
  } else{ log(ERROR, "failed server registration"); }
}

bool tryBecomeMaster(const std::string& hostname, const std::string& port){
  std::string masterPath = clusterMasterPath(g_clusterID);
  std::string data = makeMasterData(hostname, port);
  int rc = zoo_create(handler, masterPath.c_str(), data.c_str(), (int)data.size(),
                      &ZOO_OPEN_ACL_UNSAFE, ZOO_EPHEMERAL, nullptr, 0);
  if(rc == ZOK){
    bool wasMaster = g_isMaster;
    g_isMaster = true;
    slave_stub_.reset();
    if(!wasMaster){
      log(INFO, "Promoted to master for cluster " + std::to_string(g_clusterID));
    }
    return true;
  }
  if(rc != ZNODEEXISTS){
    log(WARNING, "master election failed with rc=" + std::to_string(rc));
  }
  g_isMaster = false;
  return false;
}

void monitorMasterRole(const std::string& hostname, const std::string& port){
  std::string masterPath = clusterMasterPath(g_clusterID);
  while(true){
    sleep(1);
    if(g_isMaster){ continue; }

    struct Stat stat;
    int rc = zoo_exists(handler, masterPath.c_str(), 0, &stat);
    if(rc == ZNONODE){
      tryBecomeMaster(hostname, port);
    } else if(rc != ZOK){
      log(WARNING, "failed to check master znode for cluster " +
                   std::to_string(g_clusterID));
    }
  }
}


// file reader for bonus
static std::string readCert(const std::string& path){
    std::ifstream cert(path);
    std::stringstream buffer;
    buffer << cert.rdbuf();
    return buffer.str();
}

struct Client {
  std::string username;
  bool connected = false;
  int following_file_size = 0;
  std::vector<Client*> client_followers;
  std::vector<Client*> client_following;
  std::mutex m;
  ServerReaderWriter<Message, Message>* stream = 0;
  bool operator==(const Client& c1) const{
    return (username == c1.username); }
  time_t last_heartbeat = 0;
};

//Vector that stores every client that has been created
std::vector<Client*> client_db;


class SNSServiceImpl final : public SNSService::Service {

  //helper struct
  struct Parsed{
    google::protobuf::Timestamp ts;
    std::string username;
    std::string msg;
  };

  //helper functions
  void load_all_users() {
    std::ifstream in(clusterPath("all_users.txt"));
    std::string username;
    while (std::getline(in, username)) {
      if (username.empty()) continue;
      if (getClient(username) < 0) {
        Client* c = new Client();
        c->username = username;
        client_db.push_back(c);
      }
    }
  }


  // find location in list of all users matching username
  int getClient(std::string username){
    for(int i = 0; i < client_db.size(); i++){
      if(username == client_db[i]->username){ return i; }
    }
    return -1;
  }
  
  // timeline post format
  std::string format_file_output(Message m){
    std::string time =  "T " + google::protobuf::util::TimeUtil::ToString(m.timestamp()) + "\n";
    std::string link =  "U http://twitter.com/" + m.username() + "\n";
    std::string msg =  "W " + m.msg();
    return time + link + msg + "\n";
  }

  // parse post for vars in Parsed struct
  Parsed parse_post(std::string post){
    Parsed parsed_post;
    std::istringstream iss(post);
    std::string curr;

    while(std::getline(iss, curr)){

      if(!curr.empty()){
        char type = curr.front();
      
        switch(type){
          case 'T': {
            std::string t = curr.substr(2);
            google::protobuf::util::TimeUtil::FromString(t, &parsed_post.ts);
            break; }
          case 'U':
            parsed_post.username = curr.substr(2);
            break;
          case 'W':
            parsed_post.msg = curr.substr(2);
            break;
          default:
            break;
        }
      }
    }
    return parsed_post;
  }

  // create message object
  Message create_message(std::string post){
    Parsed parsed_post = parse_post(post);
    Message msg;
    msg.set_username(parsed_post.username);
    msg.set_msg(parsed_post.msg);
    *msg.mutable_timestamp() = parsed_post.ts;
    return msg;
  }

  std::vector<std::string> read_posts_from_feed(const std::string& following_feed){
    std::vector<std::string> posts;
    std::ifstream feed(following_feed);
    std::string post, line;

    while(std::getline(feed, line)){
      if(line.empty()){
        if(!post.empty()){
          posts.push_back(post);
          post.clear();
        }
      } else {
        post += line + "\n";
      }
    }

    if(!post.empty()){
      posts.push_back(post);
    }

    return posts;
  }

  // create following list (persistency)
 void save_following(Client* user){
    std::string fname   = clusterPath(user->username + "_follow_list.txt");
    std::string semName = "/tsd_" + std::to_string(g_clusterID) + "_" +
                          std::to_string(g_serverID) + "_" + user->username + "_follow";
    sem_t* sem = semOpen(semName);
    sem_wait(sem);
    std::ofstream fl(fname, std::ios::trunc);
    for(Client* f : user->client_following){ fl << f->username << "\n"; }
    sem_post(sem);
    semClose(sem);
  }

  // create follower list (persistency)
  void save_followers(Client* user){
    std::string fname   = clusterPath(user->username + "_followers.txt");
    std::string semName = "/tsd_" + std::to_string(g_clusterID) + "_" +
                          std::to_string(g_serverID) + "_" + user->username + "_followers";
    sem_t* sem = semOpen(semName);
    sem_wait(sem);
    std::ofstream fl(fname, std::ios::trunc);
    for(Client* f : user->client_followers){ fl << f->username << "\n"; }
    sem_post(sem);
    semClose(sem);
  }

  // update client struct after connection (persistency)
  void load_following(Client* user){
    std::string fname = clusterPath(user->username + "_follow_list.txt");
    std::ifstream fl(fname);

    std::string following_username;
    while(std::getline(fl, following_username)){
      if(following_username.empty()) { continue; }

      int index = getClient(following_username);

      if(index < 0){ 
        Client* c = new Client();
        c->username = following_username;
        client_db.push_back(c); 
        index = getClient(following_username);
      }

      Client* followed = client_db[index];

      auto it1 = std::find(user->client_following.begin(), user->client_following.end(), followed);
      auto it2 = std::find(followed->client_followers.begin(), followed->client_followers.end(), user);
      if(it1 == user->client_following.end()){ user->client_following.push_back(followed); }
      if(it2 == followed->client_followers.end() ){ followed->client_followers.push_back(user); }
      
    }
  }

  // update client struct after connection (persistency)
  void load_followers(Client* user){
    std::string fname = clusterPath(user->username + "_followers.txt");
    std::ifstream fl(fname);

    std::string follower_username;
    while(std::getline(fl, follower_username)){
      if(follower_username.empty()) { continue; }

      int index = getClient(follower_username);

      if(index < 0){ 
        Client* c = new Client();
        c->username = follower_username;
        client_db.push_back(c); 
        index = getClient(follower_username);
      }

      Client* follower = client_db[index];

      auto it1 = std::find(user->client_followers.begin(), user->client_followers.end(), follower);
      auto it2 = std::find(follower->client_following.begin(), follower->client_following.end(), user);
      if(it1 == user->client_followers.end()){ user->client_followers.push_back(follower); }
      if(it2 == follower->client_following.end() ){ follower->client_following.push_back(user); }
      
    }
  }

  Status List(ServerContext* context, const Request* request, ListReply* list_reply) override {
    /*********
    YOUR CODE HERE
    c = client_db[request->username];
    add users in client_db to list_reply;
    add (followers of c) to list_reply;
    return Status::OK;
    **********/
    load_all_users();
    log(INFO, "list request from " + request->username());

    int index = getClient(request->username());
    if(index < 0 ){ 
      return Status(grpc::StatusCode::INVALID_ARGUMENT, "user not found");
    }

    Client* client = client_db[index];
    load_followers(client);
   
    for(Client* c : client_db){ list_reply->add_all_users(c->username); }

    for(Client* f : client->client_followers){ list_reply->add_followers(f->username); }
    
    return Status::OK;
  }

  Status Follow(ServerContext* context, const Request* request, Reply* reply) override {

    /*********
    YOUR CODE HERE
    u1, u2 = request.username, request.args[0]
    c1, c2 = getClient(u1), getClient(u2)
    c1.client_following.push_back(c2);
    c2.client_followers.push_back(c1);
    return Status::OK;
    **********/
    load_all_users();
    log(INFO, "initiating follow request");
    std::string u1 = request->username();
    std::string u2 = request->arguments(0);
    int c1 = getClient(u1);
    int c2 = getClient(u2);

    if(c1 < 0 || c2 < 0 ){ 
      return Status(grpc::StatusCode::INVALID_ARGUMENT, "user not found");
    }

    Client* request_user = client_db[c1];
    Client* receive_user = client_db[c2];

    if(u1 == u2){
      reply->set_msg("user cannot follow themselves");
      return Status::OK;
    }

    if(std::find(request_user->client_following.begin(), request_user->client_following.end(), receive_user) != request_user->client_following.end()){
      reply->set_msg("already following user");
      return Status::OK;
    }
    
    reply->set_msg("follow successful");
    log(INFO, u1 + " successfully followed " + u2);
    request_user->client_following.push_back(receive_user);
    receive_user->client_followers.push_back(request_user);
    
    save_following(request_user);
    save_followers(receive_user);

    if(g_isMaster && slave_stub_){
      grpc::ClientContext ctx;
      Reply slaveReply;
      slave_stub_->Follow(&ctx, *request, &slaveReply);
    }

    return Status::OK;
  }

  Status UnFollow(ServerContext* context, const Request* request, Reply* reply) override {

    /*********
    YOUR CODE HERE
    u1, u2 = request.username, request.args[0]
    c1, c2 = getClient(u1), getClient(u2)
    c1.client_following.erase(u2);
    c2.client_followers.erase(u1);
    return Status::OK;
    **********/
    load_all_users();
    log(INFO, "initiating unfollow request");
    std::string u1 = request->username();
    std::string u2 = request->arguments(0);
    int c1 = getClient(u1);
    int c2 = getClient(u2);

    if(c1 < 0 || c2 < 0 ){ 
      return Status(grpc::StatusCode::INVALID_ARGUMENT, "user not found");
    }

    Client* request_user = client_db[c1];
    Client* receive_user = client_db[c2];

    if(u1 == u2){
      reply->set_msg("user cannot unfollow themselves");
      return Status::OK;
    }

    auto it1 = std::find(request_user->client_following.begin(), request_user->client_following.end(), receive_user);
    auto it2 = std::find(receive_user->client_followers.begin(), receive_user->client_followers.end(), request_user);
    
    // iterated through requester's following, receiver DNE 
    if(it1 == request_user->client_following.end()){
      reply->set_msg("already unfollowed user");
      return Status::OK;
    }

    // iterated through receiver's followers, request user DNE
    if(it2 == receive_user->client_followers.end()){
      reply->set_msg("not following");
      return Status::OK;
    }

    request_user->client_following.erase(it1);
    receive_user->client_followers.erase(it2);
    reply->set_msg("unfollowed successfully");
    log(INFO, u1 + " successfully unfollowed " + u2);

    save_following(request_user);
    save_followers(receive_user);

    if(g_isMaster && slave_stub_){
      grpc::ClientContext ctx;
      Reply slaveReply;
      slave_stub_->UnFollow(&ctx, *request, &slaveReply);
    }

    return Status::OK;
  }

  // RPC Connect
  // single client connection, 1/username, load data to server
  Status Connect(ServerContext* context, const Request* request, Reply* reply) override {

    /*********
    YOUR CODE HERE
    ic = getClient(request.username)
    if (c.connected){
       connection failed
    }else{
       connection succeeded
    }
    return Status::OK;
    **********/
    Client* client;
    std::string username = request->username();
    int index = getClient(username);

    if(index >= 0){
      client = client_db[index];
      if(client->connected){
        log(WARNING, username + " is already connected");
        reply->set_msg("you are already connected");
        return Status(grpc::StatusCode::ALREADY_EXISTS, "already connected");
      }
    }
    else{
      // successful connection
      log(INFO, "successfully connected " + username);
      client = new Client();
      client->username = username;
      client_db.push_back(client);
    }

    load_following(client);
    load_followers(client);
    client->connected = true;
    client->last_heartbeat = time(NULL);


    std::string usersFile = clusterPath("all_users.txt");
    std::string semName   = "/tsd_" + std::to_string(g_clusterID) + "_" +
                            std::to_string(g_serverID) + "_all_users";
    sem_t* sem = semOpen(semName);
    sem_wait(sem);
    {
      std::ifstream check(usersFile);
      bool found = false; std::string line;
      while(std::getline(check, line)){ if(line == username){ found = true; break; } }
      if(!found){
        std::ofstream uf(usersFile, std::ios::app);
        uf << username << "\n";
      }
    }
    sem_post(sem);
    semClose(sem);

    if(g_isMaster && slave_stub_){
      grpc::ClientContext ctx;
      Reply slaveReply;
      slave_stub_->Connect(&ctx, *request, &slaveReply);
    }
    load_all_users();

    return Status::OK;
  }

  Status Timeline(ServerContext* context, 
		ServerReaderWriter<Message, Message>* stream) override {

    /*********
    YOUR CODE HERE
    Message m;
    while(stream.read(&m)){
       string u = m.username
       Client c = getClient(u)
       ffo = format_file_output(timestamp, request.username, m)
       if(!first_timeline_stream()){
          append ffo to file u.txt
       }else{
          lat20 = read 20 latest massages from file u_following.txt;
        stream->write(lat20);
       }
       for f in c.followers:
          f->stream->write(ffo)
          append ffo to the file f_following.txt        
    }
    **********/
    Message m;
    Client* c = nullptr;
    std::shared_ptr<std::atomic<bool>> watcher_running = std::make_shared<std::atomic<bool>>(false);
    std::unique_ptr<std::thread> feed_watcher;
    
    while(stream->Read(&m)){
      std::string username = m.username();
      int index = getClient(username);
      
      if(index < 0 ){ 
      return Status(grpc::StatusCode::INVALID_ARGUMENT, "user not found");
      }

      c = client_db[index];

      // c->stream = stream;
      // c->last_heartbeat = time(NULL);
      // c->connected = true;

      std::string user_posts    = clusterPath(username + "_timeline.txt");
      std::string following_feed = clusterPath(username + "_following.txt");
      std::string ffo = format_file_output(m);
      
      // user enters timeline mode: set stream under curr username & load in last 20 posts
      if(m.msg() == "timeline started"){
        log(INFO, username + " entered timeline mode");
        if(g_isMaster){
          {
            std::lock_guard<std::mutex> lock(c->m);
            c->stream = stream;
            c->connected = true;
          }

          std::vector<std::string> lat20 = read_posts_from_feed(following_feed);
          int access = std::max(0, (int)lat20.size() - 20);
          for(int i = access; i < (int)lat20.size(); ++i){
            stream->Write(create_message(lat20[i]));
          }

          auto delivered_count = std::make_shared<size_t>(lat20.size());
          watcher_running->store(true);
          feed_watcher = std::make_unique<std::thread>(
            [this, context, stream, following_feed, delivered_count, watcher_running](){
              while(watcher_running->load() && !context->IsCancelled()){
                sleep(1);
                std::vector<std::string> posts = read_posts_from_feed(following_feed);
                while(*delivered_count < posts.size()){
                  if(!stream->Write(create_message(posts[*delivered_count]))){
                    watcher_running->store(false);
                    break;
                  }
                  (*delivered_count)++;
                }
              }
            }
          );
        }
        continue;
      }
      // curr msg is post: write post onto user's page & broadcast it to it's followers
      else{
        {
          std::string tlSem = "/tsd_" + std::to_string(g_clusterID) + "_" +
                               std::to_string(g_serverID) + "_" + username + "_tl";
          sem_t* sem = semOpen(tlSem);
          sem_wait(sem);
          std::ofstream up(user_posts, std::ios::app);
          up << ffo;
          sem_post(sem);
          semClose(sem);
        }
       // forward post to slave
        if(g_isMaster && slave_stub_){
          grpc::ClientContext ctx;
          auto slaveStream = slave_stub_->Timeline(&ctx);
          Message initMsg;
          initMsg.set_username(username);
          initMsg.set_msg("timeline started");
          *initMsg.mutable_timestamp() = m.timestamp();
          slaveStream->Write(initMsg);
          slaveStream->Write(m);
          slaveStream->WritesDone();
          Message tmp; while(slaveStream->Read(&tmp)){}
          slaveStream->Finish();
        }
      }

      // broadcasting: every follower of user should have the curr post in their following feed
      for(Client* f : c->client_followers){
        std::string follower   = clusterPath(f->username + "_following.txt");
        std::string ffSemName  = "/tsd_" + std::to_string(g_clusterID) + "_" +
                                  std::to_string(g_serverID) + "_" + f->username + "_ff";
        sem_t* ffSem = semOpen(ffSemName);
        sem_wait(ffSem);
        std::ofstream ff2(follower, std::ios::app);
        ff2 << ffo;
        sem_post(ffSem);
        semClose(ffSem);
      }
    }

    watcher_running->store(false);
    if(feed_watcher && feed_watcher->joinable()){
      feed_watcher->join();
    }

    if(c){
      std::lock_guard<std::mutex> lock(c->m);
      // c->connected = false;
      c->stream = nullptr;
    }

    return Status::OK;
  }

  // RPC Heartbeat
  Status Heartbeat(ServerContext* context, const google::protobuf::Empty* request, 
		  google::protobuf::Empty* reply) override {

      /******
       YOUR CODE HERE
       *****/
      const std::multimap<grpc::string_ref, grpc::string_ref>& info = context->client_metadata();
      auto it = info.find("username");

      if(it == info.end()){ return Status(grpc::StatusCode::INVALID_ARGUMENT, "missing username"); }

      std::string username(it->second.data(), it->second.length());
      int index = getClient(username);
      
      if(index < 0) { return Status(grpc::StatusCode::NOT_FOUND, "user not found"); }

      Client* c = client_db[index];
      std::lock_guard<std::mutex> lock(c->m);
      c->last_heartbeat = time(NULL);
    
     return Status::OK;
  }
};

// keep track of how long user is inactive for
void monitor_heartbeat(){
  while(1){
    sleep(1);
    time_t curr_time = time(NULL);
    for(Client* c : client_db){
      std::lock_guard<std::mutex> lock(c->m);
      if(c->connected && c->last_heartbeat > 0){
        time_t allotted_inactivity = curr_time - c->last_heartbeat;
        if(allotted_inactivity >= 3){
          c->connected = false;
          c->stream = nullptr;
        }
      }
    }
  }
}
 
void RunServer(std::string port_no) {
  std::string server_address = "0.0.0.0:"+port_no;
  SNSServiceImpl service;

  ServerBuilder builder;

  // uncomment for secure
  // grpc::SslServerCredentialsOptions::PemKeyCertPair pkcp;
  // pkcp.private_key = readCert("certs/server.key");
  // pkcp.cert_chain = readCert("certs/server.crt");

  // grpc::SslServerCredentialsOptions opts;
  // opts.pem_key_cert_pairs.push_back(pkcp);

  // builder.AddListeningPort(server_address, grpc::SslServerCredentials(opts));

  // uncomment for insecure
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  
  builder.RegisterService(&service);
  std::unique_ptr<Server> server(builder.BuildAndStart());
  log(INFO, "Server listening on: "+server_address);

  std::thread monitor(monitor_heartbeat);
  monitor.detach();

  server->Wait();
}

void initSlaveStub(){
  sleep(3);
  int peerServerID = (g_serverID == 1) ? 2 : 1;
  std::string slaveZnode = serverZnodePath(g_clusterID, peerServerID);
  for(int attempt = 0; attempt < 10; attempt++){
    char buf[256]; int len = sizeof(buf);
    int rc = zoo_get(handler, slaveZnode.c_str(), 0, buf, &len, nullptr);
    if(rc == ZOK && len > 0){
      std::string addr(buf, len);  // "localhost:10001"
      slave_stub_ = csce_dsc::SNSService::NewStub(
          grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
      log(INFO, "Master connected to slave at " + addr);
      return;
    }
    sleep(2);
  }
  log(WARNING, "Could not find slave in Zookeeper");
}

int main(int argc, char** argv) {
  if(argc < 2){
    std::cerr << "Usage: ./tsd <config.ini>\n";
    exit(1);
  }

  mINI::INIFile file(argv[1]);
  mINI::INIStructure ini;
  file.read(ini);

  std::string zkIP      = ini["Server"]["COORDINATOR_IP"];
  std::string zkPort    = ini["Server"]["COORDINATOR_PORT"];
  std::string port      = ini["Server"]["SERVER_PORT"];
  g_clusterID           = std::stoi(ini["Server"]["CLUSTER_ID"]);
  g_serverID            = std::stoi(ini["Server"]["SERVER_ID"]);
  std::string hostname  = "localhost";
  g_clusterDir = "./cluster_" + std::to_string(g_clusterID) + "/" +
                 std::to_string(g_serverID) + "/";

  // Create cluster directory if it doesn't exist
  std::string mkdirCmd = "mkdir -p " + g_clusterDir;
  system(mkdirCmd.c_str());

  FLAGS_logbuflevel = -1;
  FLAGS_timestamp_in_logfile_name = 0;
  FLAGS_minloglevel = 0;
  FLAGS_log_dir = ".";
  std::string log_file_name = "server-" + port;
  google::InitGoogleLogging(log_file_name.c_str());
  log(INFO, "Logging Initialized. Server starting ...");

  // Start gRPC server
  std::thread grpc_thread([&port](){ RunServer(port); });
  sleep(1);

  // Register with ZooKeeper and elect a master for this cluster.
  std::string zooHost = zkIP + ":" + zkPort;
  registerNode(zooHost, g_clusterID, g_serverID, hostname, port);
  tryBecomeMaster(hostname, port);
  log(INFO, std::string("Role: ") + (g_isMaster ? "MASTER" : "SLAVE"));

  // If master, spin up a thread to grab the peer stub for mirroring.
  if(g_isMaster){
    std::thread slaveThread(initSlaveStub);
    slaveThread.detach();
  }

  std::thread roleThread(monitorMasterRole, hostname, port);
  roleThread.detach();

  grpc_thread.join();
  return 0;
}
