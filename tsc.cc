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


#include <iostream>
#include <memory>
#include <thread>
#include <vector>
#include <string>
#include <unistd.h>
#include <csignal>
#include <grpc++/grpc++.h>
#include "client.h"

#include "sns.grpc.pb.h"

#include <sstream>
#include <unordered_map>
#include <fstream>
#include <cctype>

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::ClientReaderWriter;
using grpc::ClientWriter;
using grpc::Status;
using csce_dsc::Message;
using csce_dsc::ListReply;
using csce_dsc::Request;
using csce_dsc::Reply;
using csce_dsc::SNSService;

#define THREADED
#include <functional>
#include <glog/logging.h>
#include <zookeeper/zookeeper.h>
#define log(severity, msg) LOG(severity) << msg; google::FlushLogFiles(google::severity); 

// zookeeper
zhandle_t * handler = nullptr;
std:: string zoo_path = "/nodes";

int parseClientId(const std::string& username){
  std::string digits;
  for(char ch : username){
    if(std::isdigit(static_cast<unsigned char>(ch))){
      digits.push_back(ch);
    }
  }
  if(digits.empty()){
    return -1;
  }
  return std::stoi(digits);
}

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
}

std::string getServer(std::string& host, std::string& username){

  if (handler) {
    zookeeper_close(handler);
    handler = nullptr;
  }

  // zhandle_t *zookeeper_init(const char *host, watcher_fn watcher, int recv_timeout, const clientid_t *clientid, void *context, int flags)
  handler = zookeeper_init(host.c_str(), watcher, 10000, nullptr, nullptr, 0);
  if (!handler){ log(ERROR, "zoo init failed"); }
  sleep(1);

  int clientId = parseClientId(username);
  if(clientId <= 0){
    log(ERROR, "username must contain a numeric client id");
    return "";
  }

  int clusterId = ((clientId - 1) % 3) + 1;
  std::string selectedNode = "/clusters/cluster" + std::to_string(clusterId) + "/master";

  char buf[256];
  int len = sizeof(buf);
  int rc = zoo_get(handler, selectedNode.c_str(), 1, buf, &len, nullptr);
  if(rc != ZOK){ 
    log(ERROR, "no reported master for cluster " + std::to_string(clusterId));
    return ""; 
  }

  std::string server_info(buf, len);
  std::size_t delim = server_info.find('|');
  std::string address = (delim == std::string::npos) ? server_info : server_info.substr(delim + 1);
  log(INFO, "client " + username + " routed to " + address);
  return address;

}

// file read for bonus
static std::string readCert(const std::string& path){
    std::ifstream cert(path);
    std::stringstream buffer;
    buffer << cert.rdbuf();
    return buffer.str();
}

void sig_ignore(int sig) {
  std::cout << "Signal caught " << sig;
}

Message MakeMessage(const std::string& username, const std::string& msg) {
    Message m;
    m.set_username(username);
    m.set_msg(msg);
    google::protobuf::Timestamp* timestamp = new google::protobuf::Timestamp();
    timestamp->set_seconds(time(NULL));
    timestamp->set_nanos(0);
    m.set_allocated_timestamp(timestamp);
    return m;
}


class Client : public IClient
{
public:
//   Client(const std::string& hname,
// 	 const std::string& uname,
// 	 const std::string& p)
//     :hostname(hname), username(uname), port(p) {}
Client(const std::string& hname,
	 const std::string& uname,
	 const std::string& p)
    :hostname(hname), username(uname){}

  
protected:
  virtual int    connectTo();
  virtual IReply processCommand(std::string& input);
  virtual void   processTimeline();

private:
  std::string hostname;
  std::string username;
  std::string port;
  std::thread heartbeat_thread;
  bool active_heartbeat = false;
  
  // You can have an instance of the client stub
  // as a member variable.
  std::unique_ptr<SNSService::Stub> stub_;
  
  IReply Connect();
  IReply List();
  IReply Follow(const std::string &username);
  IReply UnFollow(const std::string &username);
  void   Timeline(const std::string &username);
};


///////////////////////////////////////////////////////////
//
//////////////////////////////////////////////////////////
int Client::connectTo()
{
  // ------------------------------------------------------------
  // In this function, you are supposed to create a stub so that
  // you call service methods in the processCommand/porcessTimeline
  // functions. That is, the stub should be accessible when you want
  // to call any service methods in those functions.
  // Please refer to gRpc tutorial how to create a stub.
  // ------------------------------------------------------------
    
  ///////////////////////////////////////////////////////////
  // YOUR CODE HERE
  // login_info = hostname + ":" + port
  // stub_ = new SNSService::Stub(…, login_info, ...)
  // reply = login()
  // if (!reply.status.ok()) {
  //    return –1;
  // }
  //////////////////////////////////////////////////////////
    // std::string login_info = hostname + ":" + port;
    std::string login_info = getServer(hostname, username);
    if (login_info.empty()){ 
        log(ERROR, "Failed to get server for " + username);
        return -1; 
    }

    log(INFO, "Connecting to server " + login_info);

    // uncomment for secure
    // grpc::SslCredentialsOptions opts;
    // opts.pem_root_certs = readCert("certs/ca.crt");
    // stub_ = SNSService::NewStub(grpc::CreateChannel(login_info, grpc::SslCredentials(opts)));

    // uncomment for insecure
    stub_ = SNSService::NewStub(grpc::CreateChannel(login_info, grpc::InsecureChannelCredentials()));

    IReply ire = Connect();

    if(!ire.grpc_status.ok()){
        log(ERROR, "Failed to get server because " + ire.grpc_status.error_message());
        return -1;
    }

    log(INFO, "Connected as " + username);

    // avoid duplicate heartbeat threads 
    if(active_heartbeat){
        return 1;
    }

    active_heartbeat = true;
    heartbeat_thread = std::thread([this](){
        while(active_heartbeat){
            ClientContext context;
            context.AddMetadata("username", username);
            google::protobuf::Empty req, rep;
            stub_->Heartbeat(&context, req, &rep);
            sleep(1);
        }
    });
    heartbeat_thread.detach();

    return 1;
}

IReply Client::processCommand(std::string& input)
{
  // ------------------------------------------------------------
  // GUIDE 1:
  // In this function, you are supposed to parse the given input
  // command and create your own message so that you call an 
  // appropriate service method. The input command will be one
  // of the followings:
  //
  // FOLLOW <username>
  // UNFOLLOW <username>
  // LIST
  // TIMELINE
  // ------------------------------------------------------------
  
  // ------------------------------------------------------------
  // GUIDE 2:
  // Then, you should create a variable of IReply structure
  // provided by the client.h and initialize it according to
  // the result. Finally you can finish this function by returning
  // the IReply.
  // ------------------------------------------------------------
  
  
  /** ------------------------------------------------------------
   HINT: How to set the IReply?
   Suppose you have "FOLLOW" service method for FOLLOW command,
   IReply can be set as follow:
   
       IReply ire;
       grpc::Status status = stub_->FOLLOW(&context, ... some parameters ... );
       ire.grpc_status = status;
       if (status.ok()) {
           ire.comm_status = SUCCESS;
       } else {
           ire.comm_status = FAILURE_NOT_EXISTS;
       }
        
        return ire;
   
   IMPORTANT: 
   For the command "LIST", you should set both "all_users" and 
   "following_users" member variable of IReply.
   ------------------------------------------------------------
   */

    IReply ire;
    
    /*********
    YOUR CODE HERE
    cmd, arg = split(input)

    if("follow" == cmd){
        Follow(arg)
    }else if("unfollow" == cmd){
        UnFollow(arg)
    }else if("list" == cmd){
        LIST()
    }else if("timeline" == cmd){
        TIMELINE()
    }
    **********/

    std::istringstream iss(input);
    std::string cmd, arg;

    iss >> cmd >> arg;

    // for(char& c : cmd){ c = toLower(c); }

    std::unordered_map<std::string, int> dict = {{"FOLLOW", 1}, {"UNFOLLOW", 2}, {"LIST", 3}, {"TIMELINE", 4}};
    
    switch(dict[cmd]){
        case 1:
            return Follow(arg);
        case 2:
            return UnFollow(arg);
        case 3:
            return List();
        case 4:{
            IReply rep = List();
            if(rep.comm_status != SUCCESS){
                ire.comm_status = FAILURE_UNKNOWN;
                return ire;
            }
            ire.comm_status = SUCCESS;
            return ire;
        }
        default:
            break;
    }

    ire.comm_status = FAILURE_INVALID;
    return ire;
}


void Client::processTimeline() { 
    Timeline(username);
}

// List Command
IReply Client::List() {

    IReply ire;
    ClientContext context;
    Request request;
    ListReply list_reply;

    /*********
    YOUR CODE HERE
    Status status = stub_->List(..., request, &list_reply);
    if(status.ok()){
       for u in (all users of list_reply):  
          add u to (ire users)
       for f in (all followers of list_reply):  
          add f to (ire followers)
    **********/

    request.set_username(username);
    Status status = stub_->List(&context, request, &list_reply);
    ire.grpc_status = status;

    if(status.ok()){
        ire.comm_status = SUCCESS;
        for(std::string u : list_reply.all_users()){ ire.all_users.push_back(u); }
        for(std::string f : list_reply.followers()){ ire.followers.push_back(f); }
    }
    else{
        ire.comm_status = FAILURE_UNKNOWN;
    }

    return ire;
}

// Follow Command        
IReply Client::Follow(const std::string& username2) {

    IReply ire; 
    Request request;
    Reply reply;
    ClientContext context;
    
    /***
    YOUR CODE HERE
    Status status = stub_->Follow(..., request, &list_reply);
    if(reply.msg() == "you have already joined"){
        Follow failed
    else if(reply.msg() == "Follow Successful"):
        Follow succeeded
    ***/

    request.set_username(username);
    request.add_arguments(username2);
    Status status = stub_->Follow(&context, request, &reply);
    ire.grpc_status = status;

    if(reply.msg() == "already following user"){
        ire.comm_status = FAILURE_ALREADY_EXISTS;
    }
    else if(reply.msg() == "user cannot follow themselves"){
        ire.comm_status = FAILURE_INVALID_USERNAME;
    }
    else if(reply.msg() == "follow successful") {
        ire.comm_status = SUCCESS;
    }
    else{
        ire.comm_status = FAILURE_UNKNOWN;
    }

    return ire;
}

// UNFollow Command  
IReply Client::UnFollow(const std::string& username2) {

    IReply ire;
    Request request;
    Reply reply;
    ClientContext context;

    /***
    YOUR CODE HERE
    Status status = stub_->UnFollow(..., request, &list_reply);
    if(reply.msg() == "You are not a follower"){
       UnFollow failed
    else if(reply.msg() == "UnFollow Successful"):
       UnFollow succeeded
    ***/
    
    request.set_username(username);
    request.add_arguments(username2);
    Status status = stub_->UnFollow(&context, request, &reply);
    ire.grpc_status = status;

    if(reply.msg() == "user cannot unfollow themselves"){
        ire.comm_status = FAILURE_INVALID_USERNAME;
    }
    else if(reply.msg() == "already unfollowed user" || reply.msg() == "not following"){
        ire.comm_status = FAILURE_NOT_A_FOLLOWER;
    }
    else if(reply.msg() == "unfollowed successfully"){
        ire.comm_status = SUCCESS;
    }
    else{
        ire.comm_status = FAILURE_UNKNOWN;
    }

    return ire;
}

// Register function  
IReply Client::Connect() {

    IReply ire;
    ClientContext context;
    Request request;
    Reply reply;

    /***
     YOUR CODE HERE
     Status status = stub_->Login(..., request, &reply);
     if (reply.msg() == "you are already connected") {
         Connection failed;
     } else {
        Connection succeeded;
     }
    ***/

    request.set_username(username);
    Status status = stub_->Connect(&context, request, &reply);
    ire.grpc_status = status;

    if(reply.msg() == "you are already connected"){
        ire.comm_status = FAILURE_ALREADY_EXISTS;
        return ire;
    }

    ire.comm_status = SUCCESS;
    return ire;
}


// Timeline Command
void Client::Timeline(const std::string& username) {

    // ------------------------------------------------------------
    // In this function, you are supposed to get into timeline mode.
    // You may need to call a service method to communicate with
    // the server. Use getPostMessage/displayPostMessage functions 
    // in client.cc file for both getting and displaying messages 
    // in timeline mode.
    // ------------------------------------------------------------

  
    /***
    YOUR CODE HERE
    gRPC_RW_Steam stream(stub_->Timeline(...));

    writer_thread([...](){
       while(1){
           stream->writeMessageToStream(terminal_message);
       }
    });

    reader_thread([...](){
       while(stream.read(Message m)){
           displayPostMessage(…, m, timestamp);
       }
    });

    threads_join()
    ***/

    ClientContext context;
    auto stream = stub_->Timeline(&context);
    
    std::thread writer([username, &stream](){
        std::string input = "timeline started";
        if (!input.empty() && input.back() == '\n') input.pop_back();
        Message m = MakeMessage(username, input);
        stream->Write(m);

        while(1){
            input = getPostMessage();
            m = MakeMessage(username, input);
            stream->Write(m);
        }
    });

    
    std::thread reader([username, &stream](){
        Message m;
        while(stream->Read(&m)){
            google::protobuf::Timestamp t = m.timestamp();
            std::time_t time = t.seconds();
            displayPostMessage(m.username(), m.msg(), time);
        }
    });

    writer.join();
    reader.join();
}



//////////////////////////////////////////////
// Main Function
/////////////////////////////////////////////
int main(int argc, char** argv) {

  std::string hostname = "localhost";
  std::string username = "default";
//   std::string port = "3010";
  std::string port = "3010";
  std::string zoo_port = "2181";
    
  int opt = 0;
  while ((opt = getopt(argc, argv, "h:u:p:k:")) != -1){
    switch(opt) {
    case 'h':
      hostname = optarg;break;
    case 'u':
      username = optarg;break;
    case 'p':
      port = optarg;break;
    case 'k':
      zoo_port = optarg;break;
    default:
    //   std::cout << "Invalid Command Line Argument\n";
    log(ERROR, "Invalid Command Line Argument");
    }
  }
      
  std::cout << "Logging Initialized. Client starting...";

  std::string zookeepername = hostname + ":" + zoo_port;

  FLAGS_logbuflevel = -1;
  FLAGS_timestamp_in_logfile_name = 0;
  FLAGS_minloglevel = 0;
  FLAGS_log_dir = ".";
  
  std::string log_file_name = std::string("client-") + username;
  google::InitGoogleLogging(log_file_name.c_str());
  log(INFO, "Logging Initialized. Client starting ...");
  log(INFO, "Connecting to Zookeeper at " + zookeepername);
  
  
//   Client myc(hostname, username, port);
  Client myc(zookeepername, username, port);
  
  myc.run();
  
  return 0;
}
