# Kafka like distributed-messaging-system

A lightweight, from-scratch implementation of a Kafka broker in C++. This project handles core Kafka networking and API requests, supporting multiple sequential and concurrent client connections through a multi-threaded architecture.

## About The Project

This project is a deep dive into network programming and protocol implementation. Built as an educational exercise, it demystifies the inner workings of a distributed messaging system like Apache Kafka by implementing a portion of its binary protocol from the ground up, without relying on any external Kafka libraries.

The primary goal is not to create a production-ready broker, but to serve as a hands-on learning tool for understanding low-level TCP server design, concurrency, and byte-level data manipulation.

##  Features

- **Multi-Threaded TCP Server**: Built using POSIX sockets, the server can handle multiple client connections concurrently, assigning each client to its own dedicated thread.

- **Sequential Request Handling**: A single client can maintain a connection and send multiple requests in sequence.

- **Kafka Protocol Implementation**: Manual serialization and deserialization of Kafka's binary protocol, including:
  - Handling Big-Endian byte order (htons, htonl)
  - Parsing complex request headers with variable-length fields
  - Building byte-perfect responses according to the protocol specification
  - Differentiating between standard and "compact" string/array formats

- **API Implementation**:
  - **ApiVersions (Key 18)**: Responds with the broker's supported API versions. Includes logic to handle requests for both supported and unsupported versions.
  - **DescribeTopicPartitions (Key 75)**: Responds to requests for topic information. For this simulation, it currently treats all topics as unknown and returns the appropriate `UNKNOWN_TOPIC_OR_PARTITION` error code and response structure.

##  Getting Started

To get a local copy up and running, follow these simple steps.

### Prerequisites

You will need a C++ compiler, CMake, and Make installed on your system.

- `g++` / `Clang`
- `CMake >= 3.10`
- `Make`

### Building the Project

1. **Clone the repository:**
   ```bash
   git clone https://github.com/jeevan10017/distributed-messaging-system
   ```

2. **Navigate to the project directory:**
   ```bash
   cd distributed-messaging-system
   ```

3. **Create a build directory and run CMake:**
   ```bash
   mkdir build
   cd build
   cmake ..
   ```

4. **Compile the source code:**
   ```bash
   make
   ```

##  Usage

After a successful build, the executable will be located in the `build` directory.

To start the server, run:
```bash
./build/kafka
```

The server will start and listen for client connections on port **9092**.

## Implementation Highlights

### Concurrency Model: Thread-Per-Client

The server uses a classic and robust "thread-per-client" concurrency model:

1. The main function initializes the server socket and enters an infinite loop, blocking on the `accept()` call
2. When a new client connects, `accept()` returns a unique socket descriptor for that client
3. A new `std::thread` is immediately created, and the client-handling logic is passed to this thread as its main function
4. The main thread `detach()`es the new client thread, allowing it to run independently in the background
5. The main thread immediately loops back to `accept()`, ready to handle the next incoming connection without delay

This design provides excellent isolation between clients and simplifies the logic within the client handler, as it doesn't need to worry about other concurrent connections.

### Low-Level Protocol Handling

All Kafka requests and responses are handled at the byte level. The server manually constructs response buffers by:

- Calculating the exact message size based on the contents
- Writing multi-byte integers in Big-Endian (network) byte order
- Correctly serializing different data structures as defined by the Kafka protocol, such as standard strings, compact arrays, and tagged fields
- Parsing incoming requests by carefully navigating byte offsets and interpreting variable-length fields to extract necessary information like API keys and topic names




## Acknowledgments

This project was inspired by and built as part of a coding challenge, providing an excellent framework for learning these concepts.

- [code Crafters](https://app.codecrafters.io/courses/kafka/completed)
- [Apache Kafka Protocol Documentation](https://kafka.apache.org/protocol.html)
- [Kafka Binary Protocol Guide](https://kafka.apache.org/protocol.html#protocol_messages)
