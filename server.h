#include <vector>
#include <unordered_map>
#include <cstdint>
#include <mutex>
#include <thread>
#include <atomic>

#define INVALID_SOCKET_VALUE -1

#define MESSAGE_MAX_SIZE 1 << 24

typedef uint8_t u8;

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
  // TODO consider multiplexed event-driven single-threaded IO using select/poll/epoll
  void handle_client(int clientfd);
  void remove_thread(int clientfd);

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
  std::unordered_map<int, std::thread> fdToThread_;
  std::vector<int> clientfds_;
  std::mutex threadsMut_;

  std::atomic<bool> running_{true};
  int serverfd_ = INVALID_SOCKET_VALUE;
  bool wsaInitialized_ = false;
};