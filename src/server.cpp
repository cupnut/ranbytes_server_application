#include "server.h"
#include <algorithm>

tcpserver_t::tcpserver_t(int port) :
  port_(port)
{}

tcpserver_t::~tcpserver_t() {
  Stop();
}

void tcpserver_t::Start() {
  #ifdef _WIN32
  // Initialize Winsock library (version 2.2)
    WSADATA wsadata;
    if(WSAStartup(MAKEWORD(2, 2), &wsadata) != 0) {
      // Error
      // TODO
      return;
    }
    wsaIntitialized_ = true;
  #endif

  #ifdef _WIN32
    // Windows returns INVALID_SOCKET on error, which when cast to int equals -1
    serverfd_ = (int)socket(AF_INET, SOCK_STREAM, 0);
  #else
    serverfd_ = socket(AF_INET, SOCK_STREAM, 0);
  #endif
    if(serverfd_ == INVALID_SOCKET_VALUE) {
      // TODO
      Stop();
      return;
    }
    
  // Set server socket to non-block
  #ifdef _WIN32
    u_long mode = 1;
    ioctlsocket((SOCKET)serverfd_, FIONBIO, &mode);
  #else
    fcntl(serverfd_, F_SETFL, O_NONBLOCK);
  #endif

  sockaddr_in addr = {0};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(port_);

  if(bind(serverfd_, (sockaddr*)&addr, sizeof(addr)) < 0) {
    // TODO
    Stop();
    return;
  }

  if(listen(serverfd_, 5) < 0) {
    // TODO
    Stop();
    return;
  }

  // Register server accept socket and listen to POLLIN events
  pollfds_.emplace_back((SOCKET)serverfd_, POLLIN, 0);
  // Ignored for server, but has to be here for index synchonosity
  iostagings_.emplace_back();

  running_ = true;
  // Start io thread
  iothread_ = std::thread(&tcpserver_t::StartPolling, this);
}

void tcpserver_t::Stop() {
  running_ = false;

  if(iothread_.joinable()) iothread_.join();

  for(auto& pfd : pollfds_) {
    if(pfd.fd != INVALID_SOCKET_VALUE) close(pfd.fd);
  }

  serverfd_ = INVALID_SOCKET_VALUE;

  pollfds_.clear();
  iostagings_.clear();

  #ifdef _WIN32
    if(wsaIntitialized_) {
      WSACleanup(); // Cleanup windows networking dll
      wsaIntitialized_ = false;
    }
  #endif
}

bool tcpserver_t::IsRunning() {
  return running_;
}

void tcpserver_t::SwapBuffers() {
  std::lock_guard<std::mutex> lock(inboundMutex_);
  // Since when this was called, all messages have been processed,
  // we can clear the vector and reset it for new incoming messages
  inboundMessages_[!activeInbound_].clear();
  activeInbound_ = !activeInbound_;
}

std::span<message_t> tcpserver_t::Messages() {
  return std::span<message_t>{
    inboundMessages_[!activeInbound_].data(),
    inboundMessages_[!activeInbound_].size()
  };
}

void tcpserver_t::Enqueue(message_t message) {
  if(message.mem.len <= 0 || message.fd == INVALID_SOCKET_VALUE) return;

  std::lock_guard<std::mutex> lock(outboundMutex_);
  outboundMessages_[activeOutbound_].push_back(message);
}

void tcpserver_t::StartPolling() {
  while(running_) {

    // If the queue of outgoing messages is not empty,
    // swap the buffers and move the messages to the respective client's stagings
    // This way each client can have their own speed
    if(!outboundMessages_[activeOutbound_].empty()) {
      {
        std::lock_guard<std::mutex> lock(outboundMutex_);
        activeOutbound_ = !activeOutbound_;
      }

      for(auto& m : outboundMessages_[!activeOutbound_]) {
        size_t index = fdToIndex_[m.fd];
        auto& staging = iostagings_[index];
        auto& pfd = pollfds_[index];
        // Register the POLLOUT event for this connection
        if(!(pfd.events & POLLOUT))
          pfd.events |= POLLOUT;

        staging.outboundMQ.emplace_back(std::move(m.mem));
      }
      outboundMessages_[!activeOutbound_].clear();
    }

    // Block and get number of events (count of sockets with an event)
    // TODO set correct timeout based on server's tick rate
    int num_sockets_with_event = poll(pollfds_.data(), pollfds_.size(), POLL_TIMEOUT_MS);
    if(num_sockets_with_event < 0) {
      // Error
      // TODO
      continue;
    }
    else if(num_sockets_with_event == 0) { // Timeout
      continue;
    }

    if(pollfds_[0].revents & POLLIN) {
      // Client trying to connect
      AcceptConnection(); 
      --num_sockets_with_event;
    }

    HandleIOEvents(num_sockets_with_event); // Handle IO events of existing connections
  }
}

void tcpserver_t::HandleIOEvents(int num_sockets_with_event) {
  static std::vector<size_t> toremove {};

  // Reverse order loop so that indices to remove land in <toremove> in descending order. 
  // Skip first one since its the acceptor
  for(size_t i = pollfds_.size() - 1; i > 0 && num_sockets_with_event; --i) {
    auto& pfd = pollfds_[i];
    if(!pfd.revents) continue; // No events on this socket

    --num_sockets_with_event;

    if(pfd.revents & (POLLHUP | POLLERR)) { // Closed Connection | Error
      close(pfd.fd);
      toremove.push_back(i);
      continue;
    }

    if(pfd.revents & POLLIN) { // Something to read
      auto result = ReadFromClient(i);
      if(result == iostatus_e::ERR) {
        // TODO
        close(pfd.fd);
        toremove.push_back(i);
        continue;
      }
    }

    if(pfd.revents & POLLOUT) {
      printf("Got Write Event for %i\n", pfd.fd);
      // Peer has ACK a message sent by us. The socket buffer has room for more data
      auto result = WriteToClient(i);
      if(result == iostatus_e::ERR) {
        // TODO
        close(pfd.fd);
        toremove.push_back(i);
      }
    }
  }

  if(toremove.empty()) return;

  // Remove connections
  for(size_t index_to_remove : toremove) {
    SwapRemove(index_to_remove);
  }
  toremove.clear();
}

void tcpserver_t::AcceptConnection() {
  sockaddr_in addr = {0};
  socklen_t len = sizeof(addr);
  int fd = accept(serverfd_, (sockaddr*)&addr, &len);
  if(fd != INVALID_SOCKET_VALUE) {
    // Set to non-block.
    // Meaning, recv() and send() return EAGAIN if nothing to be done
    #ifdef _WIN32
      u_long mode = 1;
      ioctlsocket((SOCKET)fd, FIONBIO, &mode);
    #else
      fcntl(fd, F_SETFL, O_NONBLOCK);
    #endif

    pollfds_.emplace_back((SOCKET)fd, POLLIN, 0);
    iostagings_.emplace_back();
    fdToIndex_.insert_or_assign(fd, pollfds_.size() - 1);
    printf("Connection Accepted at %i\n", fd);
  }
}

tcpserver_t::iostatus_e tcpserver_t::ReadFromClient(size_t index) {
  int fd = pollfds_[index].fd;
  auto& staging = iostagings_[index];

  // TODO add a maximum time a client is allowed to take each read
  // Read as many messages as possible
  do {
    do {
      size_t toread = 0;
      u8* dest = nullptr;
      bool readlength = false;

      // Messages start with their length - Read it first thing
      if(staging.plenOffset < sizeof(uint32_t)) {
        readlength = true;
      }
      else if(staging.expectedlen == 0) {
        // When the length has been fully read, but not converted yet, do that now
        uint32_t len_be = ntohl(staging.partlen);
        if(len_be == 0 || len_be > MESSAGE_MAX_SIZE) {
          // Invalid message size
          // TODO 
          return iostatus_e::ERR;
        }
        staging.expectedlen = len_be;
        staging.partbody.reserve(staging.expectedlen);
      }

      if(readlength) {
        toread = sizeof(uint32_t) - staging.plenOffset;
        u8* ptr = (u8*)&staging.partlen;
        ptr += staging.plenOffset;
        dest = ptr;
      }
      else {
        // If the message length has already been read and decoded, 
        // we have to read the message's body
        toread = staging.expectedlen - staging.pbodOffset;
        dest = staging.partbody.data() + staging.pbodOffset;
      }

      if(toread == 0) break; // Seems like message has been fully send already

      ssize_t chunk = recv(fd, (char*)dest, toread, 0);
      if(chunk == 0) {// Client has closed the connection
        return iostatus_e::ERR;
      }
      else if(chunk < 0) {
        #ifdef _WIN32
          int err = WSAGetLastError();
          if(err != WSAEWOULDBLOCK) {
            return iostatus_e::ERR;
          }
        #else
          if(errno != EAGAIN && errno != EWOULDBLOCK) return iostatus_e::ERR;
        #endif
        // Partial read: Wait for next poll
        return iostatus_e::SUSTAIN;
      }

      if(readlength) {
        staging.plenOffset += chunk;
      } 
      else staging.pbodOffset += chunk;

    } while(!staging.expectedlen || staging.partbody.size() < staging.expectedlen);

    // Insert message
    message_t m;
    m.fd = fd;
    m.mem.len = staging.expectedlen;
    m.mem.data = (u8*)malloc(staging.expectedlen);
    memcpy(m.mem.data, staging.partbody.data(), staging.expectedlen);
    inboundMessages_[activeInbound_].emplace_back(std::move(m));
    
    // Reset staging
    staging.expectedlen = 0;
    staging.partlen = 0;
    staging.pbodOffset = 0;
    staging.plenOffset = 0;
    staging.partbody.clear();
  }
  while(true);

  return iostatus_e::SUSTAIN;
}

tcpserver_t::iostatus_e tcpserver_t::WriteToClient(size_t index) {
  auto& pfd = pollfds_[index];
  auto& staging = iostagings_[index];

  while(!staging.outboundMQ.empty()) {
    auto& message = staging.outboundMQ.front();

    // Writing the message
    do {
      size_t towrite = 0;

      // Start / complete writing length of the message
      if(staging.bytesWrittenLength < sizeof(uint32_t)) {
        towrite = sizeof(uint32_t) - staging.bytesWrittenLength;

        size_t length = htonl(message.len); // Convert to little endian

        u8* ptr = (u8*)&length;
        ptr += staging.bytesWrittenLength;

        ssize_t chunk = send(
          pfd.fd,
          (char*)ptr,
          towrite,
          0
        );

        if(chunk == 0) // Client has closed the connection
          return iostatus_e::ERR;
        else if(chunk < 0) {
          #ifdef _WIN32
            int err = WSAGetLastError();
            if(err != WSAEWOULDBLOCK) return iostatus_e::ERR;
          #else
            if(errno != EAGAIN && errno != EWOULDBLOCK) return iostatus_e::ERR;
          #endif
          // Partial write: Wait for next poll
          return iostatus_e::SUSTAIN;
        }

        staging.bytesWrittenLength += chunk;
        continue;
      }

      towrite = message.len - staging.bytesWrittenBody;
      ssize_t chunk = send(
        pfd.fd,
        (char*)(message.data + staging.bytesWrittenBody),
        towrite,
        0
      );

      if(chunk == 0) // Client has closed the connection
        return iostatus_e::ERR;
      else if(chunk < 0) {
        #ifdef _WIN32
          int err = WSAGetLastError();
          if(err != WSAEWOULDBLOCK) return iostatus_e::ERR;
        #else
          if(errno != EAGAIN && errno != EWOULDBLOCK) return iostatus_e::ERR;
        #endif
        // Partial write: Wait for next poll
        return iostatus_e::SUSTAIN;
      }

      staging.bytesWrittenBody += chunk;
    } while(staging.bytesWrittenBody < message.len);

    // Pop the message written and free memory
    staging.PopFront();
    // Reset for next message
    staging.bytesWrittenLength = 0;
    staging.bytesWrittenBody = 0;
  }

  // Queue is empty, nothing more to send, unregister POLLOUT event
  pfd.events &= ~POLLOUT;

  return iostatus_e::SUSTAIN;
}

void tcpserver_t::SwapRemove(size_t index) {
  int fd = pollfds_[index].fd;

  pollfds_[index] = std::move(pollfds_.back());
  fdToIndex_[pollfds_[index].fd] = index;
  pollfds_.pop_back();

  iostagings_[index] = std::move(iostagings_.back());
  iostagings_.pop_back();

  fdToIndex_.erase(fd);

  printf("Connection Shutdown on %i\n", fd);
}