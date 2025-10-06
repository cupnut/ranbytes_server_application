#include "server.h"
#include <algorithm>

#define POLL_TIMEOUT_MS 1000

tcpserver_t::tcpserver_t(int port, size_t maxCapacity) 
  : port_(port), maxCapacity_(maxCapacity), activeBuffer_(&buffer1_), processingBuffer_(&buffer2_)
  {}

tcpserver_t::~tcpserver_t() {
  stop();
}

void tcpserver_t::start() {
  #ifdef _WIN32
    WSADATA wsadata;
    // Initialize Winsock library (version 2.2)
    if(WSAStartup(MAKEWORD(2, 2), &wsadata) != 0) { 
      // error
      return; 
    }
    wsa_initialized_ = true;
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
    stop();
    return;
  }

  if(listen(serverfd_, 5) < 0) {
    stop();
    return;
  }

  // Initialize accept socket and start polling
  pollfds_.resize(1);
  pollfds_[0].fd = serverfd_;
  pollfds_[0].events = POLLIN; // Wait for incoming connections
  clientstates_.emplace_back(); // Ignored for server, but has to be here for synchronosity

  io_thread_ = std::thread(&tcpserver_t::poll_loop, this);
}

void tcpserver_t::stop(){
  running_ = false; // std::memory_order_seq_cst per default

  if(io_thread_.joinable()) {
    io_thread_.join();
  }

  for(size_t i = 0; i < pollfds_.size(); ++i) {
    if(pollfds_[i].fd != INVALID_SOCKET_VALUE)
      close(pollfds_[i].fd); // Close all open sockets
  }

  pollfds_.clear();
  clientstates_.clear();
  serverfd_ = INVALID_SOCKET_VALUE;
  
  #ifdef _WIN32
    if(wsa_initialized_) {
      WSACleanup(); // Cleanup windows networking dll
      wsa_initialized_ = false;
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

void tcpserver_t::poll_loop() {
  while(running_) {
    // Get number of events (count of sockets with an event)
    int numevents = poll(pollfds_.data(), pollfds_.size(), POLL_TIMEOUT_MS);
    if(numevents < 0) {
      // Poll error
      // TODO
      continue;
    }
    else if(numevents == 0) {
      // Timeout
      continue;
    }

    if(pollfds_[0].revents & POLLIN) { // Check for new connections
      sockaddr_in client_addr = {0};
      socklen_t clen = sizeof(client_addr);
      int cfd = accept(serverfd_, (sockaddr*)&client_addr, &clen);
      if(cfd != INVALID_SOCKET_VALUE) {
        // Set to non-block
        #ifdef _WIN32
          u_long mode = 1;
          ioctlsocket((SOCKET)cfd, FIONBIO, &mode);
        #else
          fcntl(cfd, F_SETFL, O_NONBLOCK);
        #endif

        pollfds_.emplace_back((struct pollfd){cfd, POLLIN, 0});
        clientstates_.emplace_back();
      }
      --numevents;
    }

    for(size_t i = 1; i < pollfds_.size() && numevents; ++i) {
      if(pollfds_[i].revents & (POLLHUP | POLLERR)) { // closed connection | error
        close(pollfds_[i].fd);
        swapremove(i);
        --i; // decrement i to check the same index
        --numevents;
        continue;
      }

      if(pollfds_[i].revents & POLLIN) { // data ready
        int result = handle_client(pollfds_[i].fd);
        if(result == -1) {
          close(pollfds_[i].fd);
          swapremove(i);
          --i;
          --numevents;
        }
      }
    }

  }
}

void tcpserver_t::swapremove(size_t index) {
  pollfds_[index] = std::move(pollfds_.back());
  pollfds_.pop_back();

  clientstates_[index] = std::move(clientstates_.back());
  clientstates_.pop_back();
}

int tcpserver_t::handle_client(size_t index) {
  constexpr size_t LEN_SIZE = sizeof(uint32_t);

  int cfd = pollfds_[index].fd;
  auto& state = clientstates_[index];

  // Try to read as much as possible
  ssize_t total_read = 0;
  do {
    size_t to_read = 0;
    u8* dest = nullptr;
    size_t len_read = state.partial_len.size();

    // Phase 1: Read length of message from stream
    if(len_read < LEN_SIZE) {
      to_read = LEN_SIZE - len_read;
      if(state.partial_len.capacity() < LEN_SIZE) {
        state.partial_len.resize(LEN_SIZE);
      }
      dest = state.partial_len.data() + len_read;
    }
    // PHASE 2: Decode length once only if bytes read match LEN_SIZE and is has not yet been decoded
    else if(len_read == LEN_SIZE && state.expectedlen == 0) {
      uint32_t len_be;
      memcpy(&len_be, state.partial_len.data(), LEN_SIZE);
      state.expectedlen = ntohl(len_be);
      if(state.expectedlen == 0 || state.expectedlen > MESSAGE_MAX_SIZE) {
        // Invalid message size, disconnect the client for now
        // TODO error handling
        return -1;
      }
      state.partial_contents.reserve(state.expectedlen);
    }

    // Phase 3: Read contents of the message
    size_t contents_read = state.partial_contents.size();
    if(state.expectedlen > 0 && contents_read < state.expectedlen) {
      to_read = state.expectedlen - contents_read;
      if(state.partial_contents.capacity() < state.expectedlen) {
        state.partial_contents.resize(state.expectedlen);
      }
      dest = state.partial_contents.data() + contents_read;
    }

    if(to_read == 0) break; // Nothing left to read

    ssize_t mchunk = recv(cfd, (char*)dest, to_read, 0); // Read data
    if(mchunk == 0) {
      // Peer has closed the connection
      return -1;
    }
    else if(mchunk == -1) {
      #ifdef _WIN32
        int err = WSAGetLastError();
        if(err != WSAEWOULDBLOCK) return -1;
      #else
        if(errno != EAGAIN && errno != EWOULDBLOCK) return -1;
      #endif
      // Partial read: Wait for next poll
      break;
    }

    total_read = mchunk;

    if(len_read < LEN_SIZE) continue; // All we had to do was read length.

    contents_read += mchunk;
    if(state.expectedlen > 0 && contents_read == state.expectedlen) {
      // Message contents have been fully read
      append_message(state.partial_contents.data(), state.expectedlen);
      state.partial_len.clear();
      state.partial_contents.clear();
      state.expectedlen = 0;
      break;
    }
  } while(total_read > 0 && running_);

  return 0;
}