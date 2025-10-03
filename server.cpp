#include "server.h"
#include <algorithm>

#ifdef _WIN32
  #include <winsock2.h>
  #include <ws2tcpip.h>

  #define close closesocket           // On windows, function closesocket does the job of close
#else
  #include <sys/socket.h>
  #include <netinet/in.h>
  #include <arpa/inet.h>
  #include <unistd.h>
#endif

tcpserver_t::tcpserver_t(int port, size_t maxCapacity) 
  : port_(port), maxCapacity_(maxCapacity), activeBuffer_(&buffer1_), processingBuffer_(&buffer2_)
  {}

tcpserver_t::~tcpserver_t() {
  stop();
}

void tcpserver_t::start() {
  #ifdef _WIN32
    WSADATA wsaData;
    // Initialize Winsock library (version 2.2)
    if(WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) { 
      // error
      return; 
    }
    wsaInitialized_ = true;
  #endif

  #ifdef _WIN32
    // Windows returns INVALID_SOCKET on error, which when cast to int equals -1
    serverfd_ = (int) socket(AF_INET, SOCK_STREAM, 0);
  #else
    serverfd_ = socket(AF_INET, SOCK_STREAM, 0);
  #endif
  if(serverfd_ == INVALID_SOCKET_VALUE) {
    stop();
    return;
  }

  sockaddr_in addr = {0};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(port_);

  if(bind(serverfd_, (sockaddr*)&addr, sizeof(addr)) < 0) {
    stop();
    return;
  }

  if(listen(serverfd_, 5) < 0) {
    stop();
    return;
  }

  while(running_) {
    sockaddr_in clientAddr = {0};
    socklen_t clen = sizeof(clientAddr);
    int cfd = accept(serverfd_, (sockaddr*)&clientAddr, &clen);

    if(cfd == INVALID_SOCKET_VALUE) continue;

    // Spawn new thread for the client and add it to the structures
    std::thread t(&tcpserver_t::handle_client, this, cfd);
    {
      std::lock_guard<std::mutex> lock(threadsMut_);
      fdToThread_[cfd] = std::move(t);
      clientfds_.push_back(cfd);
    }
  }

  stop();
}

void tcpserver_t::stop(){
  running_ = false;

  // local structures for safe iteration
  std::vector<int> fds_copy;
  std::vector<std::thread> threads;
  {
    std::lock_guard<std::mutex> lock(threadsMut_);
    fds_copy = clientfds_;
    for(auto& [fd, t] : fdToThread_) {
      // Move threads from the map to the local vector.
      if(t.joinable()) threads.push_back(std::move(t));
    }
  }

  for(int fd : fds_copy) {
    // Close sockets. Recv returns -1
    // Client threads will self-remove from the map and vector we made copies of
    close(fd); 
  }

  for(auto& t : threads) {
    if(t.joinable()) t.join();
  }

  {
    // All threads are joined, it is safe to clear structures
    std::lock_guard<std::mutex> lock(threadsMut_);
    fdToThread_.clear();
    clientfds_.clear();
  }


  if(serverfd_ != INVALID_SOCKET_VALUE) {
    close(serverfd_);
    serverfd_ = INVALID_SOCKET_VALUE;
  }

  #ifdef _WIN32
    if(wsaInitialized_) {
      WSACleanup(); // Cleanup windows networking dll
      wsaInitialized_ = false;
    }
  #endif
}

bool tcpserver_t::is_running() {
  return running_;
}

void tcpserver_t::swap_buffers() {
  std::lock_guard<std::mutex> lock(bufferMut_);
  std::swap(activeBuffer_, processingBuffer_);
}

std::vector<u8>* tcpserver_t::get_buffer_to_process() {
  std::lock_guard<std::mutex> lock(bufferMut_);
  return processingBuffer_;
}

void tcpserver_t::reset_processed_buffer() {
  std::lock_guard<std::mutex> lock(bufferMut_);
  processingBuffer_->clear();
}

void tcpserver_t::append_message(const u8* msg, uint32_t size) {
  if(size > MESSAGE_MAX_SIZE) return;

  size_t projectedSize = activeBuffer_->size() + size + sizeof(uint32_t);
  if(projectedSize > maxCapacity_) {
    // Drop the message *for now*.
    // TODO should implement some evict-oldest method until the buffer has enough space to accomodate the new message.
    return;
  }

  // Convert back to big-endian for consistency (just like we got it)
  uint32_t mlen = htonl(size);

  std::lock_guard<std::mutex> lock(bufferMut_);

  // Write message's length before message contents
  activeBuffer_->insert(activeBuffer_->end(), (u8*)&mlen, (u8*)&mlen + sizeof(mlen));
  // Write message contents
  activeBuffer_->insert(activeBuffer_->end(), msg, msg + size);
}

void tcpserver_t::handle_client(int clientfd) {
  constexpr size_t MESSAGE_BUFFER_SIZE = 4096;
  u8 buffer[MESSAGE_BUFFER_SIZE];

  while(running_) {
    // TODO consider adding a magic byte to the message after the length for desync detection
    uint32_t receivedlen = 0;
    ssize_t bytesread = 0;
    while(bytesread < (ssize_t)sizeof(receivedlen)) { // Read length of message
      ssize_t chunk = recv(clientfd, (char*)&receivedlen + bytesread, sizeof(receivedlen) - bytesread, 0);

      if(chunk == 0) {
        // Peer has closed the connection
        goto cleanup;
      }
      else if(chunk == -1) {
        // Error
        // TODO might want to check errno/WSAGetLastError
        goto cleanup;
      }

      bytesread += chunk;
    }

    uint32_t mlen = ntohl(receivedlen);
    if(mlen == 0 || mlen > MESSAGE_BUFFER_SIZE) continue;

    bytesread = 0;
    while(bytesread < (ssize_t)mlen) {
      size_t remainingMessageLength = mlen - bytesread;
      ssize_t mchunk = recv(clientfd, (char*)(buffer + bytesread), remainingMessageLength, 0);

      if(mchunk <= 0) {
        goto cleanup;
      }
      bytesread += mchunk;
    }

    append_message(buffer, mlen);
    // TODO consider activating this for security
    // memset(buffer, 0, sizeof(u8) * MESSAGE_BUFFER_SIZE); 
  }

cleanup:
  close(clientfd);
  remove_thread(clientfd);
}

void tcpserver_t::remove_thread(int clientfd) {
  std::lock_guard<std::mutex> lock(threadsMut_);
  fdToThread_.erase(clientfd);
  clientfds_.erase(std::find(clientfds_.begin(), clientfds_.end(), clientfd));
}