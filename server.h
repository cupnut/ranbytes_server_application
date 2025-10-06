#include <vector>
#include <unordered_map>
#include <cstdint>
#include <mutex>
#include <thread>
#include <atomic>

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
#define MESSAGE_MAX_SIZE 4096

typedef uint8_t u8;

struct clientstate_t {
  clientstate_t() = default;

  std::vector<u8> partial_len;
  std::vector<u8> partial_contents;
  uint32_t expectedlen;
};

class tcpserver_t {
public:
  tcpserver_t(int port, size_t maxCapacity);
  ~tcpserver_t();

  void start();
  void stop();
  bool is_running();

  void swap_buffers();
  std::vector<u8>* get_buffer_to_process();
  void reset_processed_buffer();

private:
  void append_message(const u8* msg, uint32_t size);
  void poll_loop();
  void swapremove(size_t index);
  // TODO consider multiplexed event-driven single-threaded IO using select/poll/epoll
  int handle_client(size_t index);

private:
  int port_;
  // TODO switch to a ringbuffer
  std::vector<u8>* activeBuffer_;
  std::vector<u8>* processingBuffer_;
  std::vector<u8> buffer1_, buffer2_;
  // TODO switch to lock free alternatives like atomics
  std::mutex bufferMut_;
  size_t maxCapacity_;

  // TODO consider thread pooling with queue of tasks and worker loops
  std::vector<struct pollfd> pollfds_;
  std::vector<clientstate_t> clientstates_;
  std::thread io_thread_;

  std::atomic<bool> running_{true};
  int serverfd_ = INVALID_SOCKET_VALUE;
  bool wsa_initialized_ = false;
};