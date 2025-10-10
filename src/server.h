#include <vector>
#include <unordered_map>
#include <cstdint>
#include <mutex>
#include <thread>
#include <atomic>
#include <span>
#include <array>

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

struct client_iostate_t {
  client_iostate_t() = default;

  std::vector<u8> outgoing_buffer;
  size_t current_outgoing_offset;

  std::array<u8, sizeof(uint32_t)> partial_len;
  std::array<u8, MESSAGE_MAX_SIZE> partial_contents;
  size_t plen_offset, pcontents_offset;

  uint32_t expectedlen;
};

struct message_t {
  int fd;
  std::span<u8> message;
};

class tcpserver_t {
private:
  enum class io_status_e {
    ERR = -1,
    SUSTAIN,
    WORK_DONE
  };

public:
  tcpserver_t(int port);
  ~tcpserver_t();

  void start();
  void stop();
  bool is_running();

  /** 
   * Swaps buffers for received messages.
   * Get the working buffer using get_buffer_to_process
   */
  void swap_buffers();
  /**
   * Gets the working buffer.
   * This buffer includes all received messages accumulated since the last call to swap_buffers
   */
  std::span<message_t> get_messages();
  /**
   * Resets the current working buffers
   */
  void reset_working_buffer();

  /**
   * Queues up a message to be sent
   */
  void enqueue_message(message_t message);

private:
  /**
   * Appends a message into the current receiver buffer from client <index>'s iostate
   */
  void append_message(size_t index);
  void poll_loop();
  void accept_client();
  void consume_pollevents(int numevents);
  void swapremove(size_t index);
  /**
   * Copies message from the server into their corresponding client's iostates
   */
  void drain_enqueued();

  /**
   * Reads from socket of client <index> into the client's iostate
   */
  io_status_e handle_client(size_t index);
  /**
   * Writes from the client's iostate into the socket of client <index>
   */
  io_status_e handle_write(size_t index);

private:
  int port_;
  // TODO switch to a ringbuffer
  std::vector<u8>* active_receiving_backbuffer_, *working_receiving_backbuffer_;
  std::vector<u8> receiving_backbuffer1_{}, receiving_backbuffer2_{};
  std::vector<message_t>* active_receiving_messagebuffer_, *working_receiving_messagebuffer_;
  std::vector<message_t> receiving_messagebuffer1_{}, receiving_messagebuffer2_{};
  // TODO switch to lock free alternatives like atomics
  std::mutex buffermut_;

  std::vector<u8>* active_sending_backbuffer_, *working_sending_backbuffer_;
  std::vector<u8> sending_backbuffer1_{}, sending_backbuffer2_{};
  // TODO this is easier, but heavier. Consider removing
  std::vector<message_t>* active_sending_messagebuffer_, *working_sending_messagebuffer_; 
  std::vector<message_t> sending_messagebuffer1_{}, sending_messagebuffer2_{};
  std::mutex enqueuemut_;

  // TODO consider thread pooling with queue of tasks and worker loops
  std::unordered_map<int, size_t> fd_to_index_{};
  std::vector<struct pollfd> pollfds_{};
  std::vector<client_iostate_t> client_iostates_{};
  
  std::thread io_thread_;

  std::atomic<bool> running_{true};
  int serverfd_ = INVALID_SOCKET_VALUE;
  bool wsa_initialized_ = false;
};