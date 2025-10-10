#include "server.h"
#include <algorithm>

#define POLL_TIMEOUT_MS 1000

tcpserver_t::tcpserver_t(int port) 
  : port_(port), active_receiving_backbuffer_(&receiving_backbuffer1_), working_receiving_backbuffer_(&receiving_backbuffer2_), 
    active_receiving_messagebuffer_(&receiving_messagebuffer1_), working_receiving_messagebuffer_(&receiving_messagebuffer2_),
    active_sending_backbuffer_(&sending_backbuffer1_), working_sending_backbuffer_(&sending_backbuffer2_),
    active_sending_messagebuffer_(&sending_messagebuffer1_), working_sending_messagebuffer_(&sending_messagebuffer2_)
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
  pollfds_.emplace_back(
    (SOCKET)serverfd_, 
    POLLIN, // Wait for incoming connections
    0
  );

  client_iostates_.emplace_back(); // Ignored for server, but has to be here for synchronosity

  // Start IO thread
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

  sending_backbuffer1_.clear();
  sending_backbuffer2_.clear();
  sending_messagebuffer1_.clear();
  sending_messagebuffer2_.clear();
  receiving_backbuffer1_.clear();
  receiving_backbuffer2_.clear();
  receiving_messagebuffer1_.clear();
  receiving_messagebuffer2_.clear();

  pollfds_.clear();
  client_iostates_.clear();
  fd_to_index_.clear();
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
  std::lock_guard<std::mutex> lock(buffermut_);
  std::swap(active_receiving_backbuffer_, working_receiving_backbuffer_);
  std::swap(active_receiving_messagebuffer_, working_receiving_messagebuffer_);
}

std::span<message_t> tcpserver_t::get_messages() {
  return {working_receiving_messagebuffer_->data(), working_receiving_messagebuffer_->size()};
}

void tcpserver_t::reset_working_buffer() {
  std::lock_guard<std::mutex> lock(buffermut_);
  working_receiving_messagebuffer_->clear();
  working_receiving_backbuffer_->clear();
}

void tcpserver_t::enqueue_message(message_t message) {
  if(message.message.empty()) return;

  std::lock_guard<std::mutex> lock(enqueuemut_);

  // Resize byte-vector if necessary
  size_t required_size = active_sending_backbuffer_->size() + message.message.size() + sizeof(uint32_t);
  size_t start = active_sending_backbuffer_->size();
  if(active_sending_backbuffer_->capacity() < required_size) {
    active_sending_backbuffer_->reserve(required_size);
  }

  // Write size of message into buffer first as part of the message as per protocol
  uint32_t len_be = htonl(message.message.size());
  active_sending_backbuffer_->insert(
    active_sending_backbuffer_->end(),
    (u8*)&len_be,
    (u8*)&len_be + sizeof(uint32_t)
  );

  // Write contents of message into the buffer
  active_sending_backbuffer_->insert(
    active_sending_backbuffer_->end(), 
    message.message.begin(), 
    message.message.end()
  );

  active_sending_messagebuffer_->emplace_back(
    message.fd, 
    std::span<u8>(
      active_sending_backbuffer_->data() + start,
      message.message.size() + sizeof(uint32_t)
    )
  );
}


void tcpserver_t::append_message(size_t index) {
  int cfd = pollfds_[index].fd;
  auto& iostate = client_iostates_[index];

  std::lock_guard<std::mutex> lock(buffermut_);

  size_t oldsize = active_receiving_backbuffer_->size(); // Get size since the vector's data might relocate on insert()

  // Write message contents into the receiving byte-vector
  active_receiving_backbuffer_->insert(active_receiving_backbuffer_->end(), iostate.partial_contents.data(), iostate.partial_contents.data() + iostate.expectedlen);

  active_receiving_messagebuffer_->emplace_back(
    cfd,
    std::span<u8>(active_receiving_backbuffer_->data() + oldsize, iostate.expectedlen)
  );
}

void tcpserver_t::poll_loop() {
  while(running_) {
    // Swap enqueue buffers
    if(!active_sending_messagebuffer_->empty()) {
      std::lock_guard<std::mutex> lock(enqueuemut_);
      std::swap(active_sending_backbuffer_, working_sending_backbuffer_);
      std::swap(active_sending_messagebuffer_, working_sending_messagebuffer_);
    }
    // Drain enqueued messages and clear
    if(!working_sending_messagebuffer_->empty()) {
      drain_enqueued();
      working_sending_backbuffer_->clear();
      working_sending_messagebuffer_->clear();
    }

    // Block and get number of events (count of sockets with an event)
    // TODO set correct timeout based on server's tick rate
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
      accept_client();
      --numevents;
    }

    consume_pollevents(numevents);
  }
}

void tcpserver_t::accept_client() {
  sockaddr_in client_addr = {0};
  socklen_t clen = sizeof(client_addr);
  int cfd = accept(serverfd_, (sockaddr*)&client_addr, &clen);
  if(cfd != INVALID_SOCKET_VALUE) {
    // Set to non-block
    // Meaning, recv() and send() return EAGAIN if nothing to be done
    #ifdef _WIN32
      u_long mode = 1;
      ioctlsocket((SOCKET)cfd, FIONBIO, &mode);
    #else
      fcntl(cfd, F_SETFL, O_NONBLOCK);
    #endif

    pollfds_.emplace_back((SOCKET)cfd, POLLIN, 0);
    client_iostates_.emplace_back();
    fd_to_index_.insert_or_assign(cfd, pollfds_.size() - 1);
  }
}

void tcpserver_t::consume_pollevents(int numevents) {
  static std::vector<size_t> toremove {};

  // Reverse order loop so that indices to remove land in <toremove> in descending order 
  for(size_t i = pollfds_.size() - 1; i > 0 && numevents; --i) {
    auto& pfd = pollfds_[i];
    
    if(!pfd.revents) continue;

    --numevents;

    if(pfd.revents & (POLLHUP | POLLERR)) { // Closed connection | error
      close(pfd.fd);
      toremove.push_back(i);
      continue;
    }

    if(pfd.revents & POLLIN) { // Data ready to be read
      auto result = handle_client(i);

      if(result == io_status_e::ERR) {
        // TODO
        // close connection for now
        close(pfd.fd);
        toremove.push_back(i);
        continue;
      }
      else if(result == io_status_e::WORK_DONE) { // Message fully read, can be processed
        append_message(i);
        auto& iostate = client_iostates_[i];
        iostate.plen_offset = iostate.pcontents_offset = 0;
        iostate.expectedlen = 0;
      }
    }

    // Peer has ACK a message sent by us. The socket buffer has room for more data
    if(pfd.revents & POLLOUT) { 
      auto result = handle_write(i);

      if(result == io_status_e::ERR) {
        // TODO
        // close connection for now
        close(pfd.fd);
        toremove.push_back(i);
      }
      else if(result == io_status_e::WORK_DONE) { // Fully written all bytes in client-buffer
        // Use opportunity to reset write-state
        auto& iostate = client_iostates_[i];
        iostate.outgoing_buffer.clear();
        iostate.current_outgoing_offset = 0;
        // Since there is nothing more to right as of yet, remove the write event from socket
        pfd.events &= ~POLLOUT;
      }
    }
  }

  if(toremove.empty()) return;

  // Remove accumulated 
  for(size_t index_to_remove : toremove) {
    swapremove(index_to_remove);
  }
  toremove.clear();
}

void tcpserver_t::swapremove(size_t index) {
  int fd = pollfds_[index].fd;

  pollfds_[index] = std::move(pollfds_.back());
  fd_to_index_[pollfds_[index].fd] = index;
  pollfds_.pop_back();

  client_iostates_[index] = std::move(client_iostates_.back());
  client_iostates_.pop_back();

  fd_to_index_.erase(fd);
}

void tcpserver_t::drain_enqueued() {
  for(auto& m : *working_sending_messagebuffer_) {
    auto it = fd_to_index_.find(m.fd);
    if(it == fd_to_index_.end()) {
      // fd has been closed, drop message
      continue;
    }

    size_t index = it->second;
    auto& state = client_iostates_[index];
    auto& pfd = pollfds_[index];
    bool was_empty = state.outgoing_buffer.empty();

    // Resize byte-vector if necessary
    size_t required_size = state.outgoing_buffer.size() + m.message.size();
    if(state.outgoing_buffer.capacity() < required_size) {
      state.outgoing_buffer.reserve(required_size);
    }

    // Copy message bytes into the iostate's buffer
    state.outgoing_buffer.insert(
      state.outgoing_buffer.end(), 
      m.message.begin(),
      m.message.end()
    );

    if(was_empty) { // If there were no message to be sent before, activate write events
      pfd.events |= POLLOUT;
    }
  }
}

tcpserver_t::io_status_e tcpserver_t::handle_client(size_t index) {
  constexpr size_t LEN_SIZE = sizeof(uint32_t);

  int cfd = pollfds_[index].fd;
  auto& state = client_iostates_[index];

  // Try to read as much as possible
  ssize_t total_read = 0;
  do {
    size_t to_read = 0;
    u8* dest = nullptr;
    size_t len_read = state.plen_offset;

    // Phase 1: Read length of message from stream
    if(len_read < LEN_SIZE) {
      to_read = LEN_SIZE - len_read;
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
        return io_status_e::ERR;
      }
    }

    // Phase 3: Read contents of the message
    size_t contents_read = state.pcontents_offset;
    if(state.expectedlen > 0 && contents_read < state.expectedlen) {
      to_read = state.expectedlen - contents_read;
      dest = state.partial_contents.data() + contents_read;
    }

    if(to_read == 0) break; // Nothing left to read

    ssize_t mchunk = recv(cfd, (char*)dest, to_read, 0); // Read data
    if(mchunk == 0) {
      // Peer has closed the connection
      return io_status_e::ERR;
    }
    else if(mchunk < 0) {
      #ifdef _WIN32
        int err = WSAGetLastError();
        if(err != WSAEWOULDBLOCK) return io_status_e::ERR;
      #else
        if(errno != EAGAIN && errno != EWOULDBLOCK) return IO_STATUS::ERR;
      #endif
      // Partial read: Wait for next poll
      break;
    }

    total_read += mchunk;

    if(len_read < LEN_SIZE) {
      state.plen_offset += mchunk;
      continue;
    } // All we had to do was read length.

    state.pcontents_offset += mchunk;
    if(state.expectedlen > 0 && state.pcontents_offset == state.expectedlen) {
      // Message contents have been fully read
      return io_status_e::WORK_DONE;
    }
  } while(total_read > 0 && running_);

  return io_status_e::SUSTAIN;
}

tcpserver_t::io_status_e tcpserver_t::handle_write(size_t index) {
  auto& state = client_iostates_[index];
  auto& pfd = pollfds_[index];

  // Write as much as we can
  do {
    size_t writable = state.outgoing_buffer.size() - state.current_outgoing_offset;
    ssize_t wchunk = send(pfd.fd, (char*)(state.outgoing_buffer.data() + state.current_outgoing_offset), writable, 0);

    if(wchunk == 0) {
      // Peer has closed the connection
      return io_status_e::ERR;
    }
    else if(wchunk < 0) {
      #ifdef _WIN32
        int err = WSAGetLastError();
        if(err != WSAEWOULDBLOCK) return io_status_e::ERR;
      #else
        if(errno != EAGAIN && errno != EWOULDBLOCK) return io_status_e::ERR;
      #endif
      // Partial write: Wait for next poll
      break;
    }

    state.current_outgoing_offset += wchunk;

    if(state.current_outgoing_offset >= state.outgoing_buffer.size()) {
      // Fully sent buffer
      return io_status_e::WORK_DONE;
    }
  }
  while(state.current_outgoing_offset < state.outgoing_buffer.size());

  return io_status_e::SUSTAIN;
}