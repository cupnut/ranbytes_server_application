#include <vector>
#include <unordered_map>
#include <cstdint>
#include <mutex>
#include <thread>
#include <atomic>
#include <span>
#include <deque>

#ifdef _WIN32
  #include <winsock2.h>
  #include <ws2tcpip.h>
  #include <errno.h>
  #define close closesocket           // On windows, function closesocket does the job of close
  #define poll WSAPoll
  #else
  #include <sys/socket.h>
  #include <netinet/in.h>
  #include <arpa/inet.h>
  #include <unistd.h>
  #include <poll.h>
  #include <fcntl.h>
#endif

#define INVALID_SOCKET_VALUE -1
#define POLL_TIMEOUT_MS 1000
#define MESSAGE_MAX_SIZE 1024

typedef uint8_t u8;

struct memory_t {
  size_t len;
  u8* data;
};

struct message_t {
  int fd;
  memory_t mem;
};

struct iostaging_t {
private:
  void ClearQueue() {
    while(!outboundMQ.empty()) {
      PopFront();
    }
  };
public:
  ~iostaging_t() {
    ClearQueue();
  }

  iostaging_t() = default;
  iostaging_t(iostaging_t&) = delete;
  iostaging_t& operator=(iostaging_t&) = delete;

  iostaging_t(iostaging_t&& r){
    operator=(std::forward<iostaging_t>(r));
  }
  
  iostaging_t& operator=(iostaging_t&& r) {
    if(&r == this) return *this;

    partlen = r.partlen;
    partbody = r.partbody;
    plenOffset = r.plenOffset;
    pbodOffset = r.pbodOffset;
    bytesWrittenLength = r.bytesWrittenLength;
    bytesWrittenBody = r.bytesWrittenBody;

    // Clear current queue and move the queue
    ClearQueue();
    outboundMQ = std::move(r.outboundMQ);

    return *this;
  }

  /* Deallocates the message and removes it */
  void PopFront() {
    auto& m = outboundMQ.front();
    free(m.data);
    outboundMQ.pop_front();
  }

  uint32_t partlen = 0;
  std::vector<u8> partbody {};
  size_t plenOffset = 0, pbodOffset = 0;
  uint32_t expectedlen = 0;

  // Client-personal message queue to decouple the individual client's performances
  std::deque<memory_t> outboundMQ {};
  size_t bytesWrittenLength = 0;
  size_t bytesWrittenBody = 0;
};  

class tcpserver_t {
private:
  enum class iostatus_e {
    ERR = -1,
    SUSTAIN
  };

public:
  tcpserver_t(int port);
  ~tcpserver_t();

  /** Starts the IO thread */
  void Start();
  /** Stops the IO thread, closes sockets and clears memory  */
  void Stop();
  bool IsRunning();
  /**
   * Swap the receiving inbound and outbound containers.
   * Invoke this before calling Messages() 
  */
  void SwapBuffers();

  /** Returns the accumulated messags */
  std::span<message_t> Messages();
  /** Inserts a message to be send */
  void Enqueue(message_t message);

private:
  /** Server loop */
  void StartPolling();
  /* Accepts a client from the server's acceptor fd and inserts it into the containers */
  void AcceptConnection();
  /** Drains IO read and write socket events */
  void HandleIOEvents(int num_sockets_with_event);

  /** 
   * Reads messages from client <index>'s socket. Handles partial reads automatically.
   * Upon reading a full message, inserts it into the currently active inbound messages container
   */
  iostatus_e ReadFromClient(size_t index);
  /**
   * Writes the messages designated to the client <index>'s socket. Handles partial writes automatically.
   * Unregisters from the POLLOUT event if the client's message queue is empty
   */
  iostatus_e WriteToClient(size_t index);

  void SwapRemove(size_t index);

private:
  bool wsaIntitialized_{false};
  int serverfd_{INVALID_SOCKET_VALUE};
  int port_;
  std::thread iothread_;
  std::atomic<bool> running_;

  std::vector<struct pollfd> pollfds_{};
  std::vector<iostaging_t> iostagings_{};
  std::unordered_map<int, size_t> fdToIndex_{};

  bool activeInbound_ = false;
  std::vector<message_t> inboundMessages_[2]{{}, {}};
  std::mutex inboundMutex_;

  bool activeOutbound_ = false;
  std::vector<message_t> outboundMessages_[2]{{}, {}};
  std::mutex outboundMutex_;
};