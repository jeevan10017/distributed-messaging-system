#include <cstdlib>
#include <cstring>
#include <iostream>
#include <netdb.h>
#include <string>
#include <unistd.h>
#include <vector>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>

int main(int argc, char* argv[]) {
    // Standard setup for the program and server socket
    std::cout << std::unitbuf;
    std::cerr << std::unitbuf;

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        std::cerr << "Failed to create server socket: " << std::endl;
        return 1;
    }

    int reuse = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        close(server_fd);
        std::cerr << "setsockopt failed: " << std::endl;
        return 1;
    }

    struct sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(9092);

    if (bind(server_fd, reinterpret_cast<struct sockaddr*>(&server_addr), sizeof(server_addr)) != 0) {
        close(server_fd);
        std::cerr << "Failed to bind to port 9092" << std::endl;
        return 1;
    }

    if (listen(server_fd, 5) != 0) {
        close(server_fd);
        std::cerr << "listen failed" << std::endl;
        return 1;
    }

    std::cout << "Waiting for a client to connect...\n";

    struct sockaddr_in client_addr{};
    socklen_t client_addr_len = sizeof(client_addr);

    int client_fd = accept(server_fd, reinterpret_cast<struct sockaddr*>(&client_addr), &client_addr_len);
    if (client_fd < 0) {
        std::cerr << "Failed to accept a client connection: " << std::endl;
        close(server_fd);
        return 1;
    }
    std::cout << "Client connected\n";

    // Receive the raw request data from the client into a buffer.
    char buffer[1024];
    ssize_t bytes_read = recv(client_fd, buffer, sizeof(buffer), 0);
    if (bytes_read <= 0) {
        std::cerr << "Failed to read request or client disconnected" << std::endl;
        close(client_fd);
        close(server_fd);
        return 1;
    }

    // --- Key Change: Reintroduce API Version Check ---
    // 1. Read the `request_api_version` from the incoming request.
    //    It's a 2-byte integer located at offset 6 in the request header.
    int16_t request_api_version;
    memcpy(&request_api_version, buffer + 6, sizeof(request_api_version));
    
    // 2. Convert the version from network byte order (big-endian) to the host
    //    computer's byte order. This is crucial for correctly comparing numbers.
    request_api_version = ntohs(request_api_version);

    // 3. Use an if/else block to decide which response to send based on the version.
    if (request_api_version >= 0 && request_api_version <= 4) {
        // --- SUCCESS PATH: The requested version is supported ---
        // This block builds the full, successful response with the API list.

        int16_t error_code = 0; // 0 means NO_ERROR.
        int16_t api_key = 18; // The key for ApiVersions itself.
        int16_t min_version = 0;
        int16_t max_version = 4;
        int32_t throttle_time = 0;

        // Calculate the size of the entire response following the initial size field.
        int32_t response_contents_size = sizeof(int32_t) + sizeof(error_code) + 1 +
                                         (sizeof(api_key) + sizeof(min_version) + sizeof(max_version) + 1) +
                                         sizeof(throttle_time) + 1;
        
        // Calculate the total packet size to allocate in our buffer.
        int32_t total_packet_size = sizeof(int32_t) + response_contents_size;
        
        // Build the response in a buffer before sending.
        std::vector<char> response_buffer(total_packet_size);
        int current_offset = 0;

        // Write the message size (in network byte order).
        int32_t network_contents_size = htonl(response_contents_size);
        memcpy(response_buffer.data() + current_offset, &network_contents_size, sizeof(network_contents_size));
        current_offset += sizeof(network_contents_size);

        // Echo back the correlation_id directly from the request buffer to avoid endianness issues.
        memcpy(response_buffer.data() + current_offset, buffer + 8, sizeof(int32_t));
        current_offset += sizeof(int32_t);

        // Write all other fields, converting them to network byte order.
        int16_t network_error_code = htons(error_code);
        memcpy(response_buffer.data() + current_offset, &network_error_code, sizeof(network_error_code));
        current_offset += sizeof(network_error_code);

        response_buffer[current_offset++] = 2; // Array length (Varint for 1 element is 2)

        int16_t network_api_key = htons(api_key);
        memcpy(response_buffer.data() + current_offset, &network_api_key, sizeof(network_api_key));
        current_offset += sizeof(network_api_key);

        int16_t network_min_version = htons(min_version);
        memcpy(response_buffer.data() + current_offset, &network_min_version, sizeof(network_min_version));
        current_offset += sizeof(network_min_version);

        int16_t network_max_version = htons(max_version);
        memcpy(response_buffer.data() + current_offset, &network_max_version, sizeof(network_max_version));
        current_offset += sizeof(network_max_version);

        response_buffer[current_offset++] = 0; // Tagged fields for the struct

        int32_t network_throttle_time = htonl(throttle_time);
        memcpy(response_buffer.data() + current_offset, &network_throttle_time, sizeof(network_throttle_time));
        current_offset += sizeof(network_throttle_time);
        
        response_buffer[current_offset++] = 0; // Top-level tagged fields

        send(client_fd, response_buffer.data(), response_buffer.size(), 0);

    } else {
        // --- ERROR PATH: The requested version is NOT supported ---
        // This block builds a much simpler response containing only the error code.

        int16_t error_code = 35; // 35 means UNSUPPORTED_VERSION.

        // The size is smaller, as it only includes the correlation ID and error code.
        int32_t response_contents_size = sizeof(int32_t) + sizeof(error_code);
        int32_t total_packet_size = sizeof(int32_t) + response_contents_size;

        std::vector<char> response_buffer(total_packet_size);
        int current_offset = 0;

        // Write message size.
        int32_t network_contents_size = htonl(response_contents_size);
        memcpy(response_buffer.data() + current_offset, &network_contents_size, sizeof(network_contents_size));
        current_offset += sizeof(network_contents_size);

        // Echo back correlation ID.
        memcpy(response_buffer.data() + current_offset, buffer + 8, sizeof(int32_t));
        current_offset += sizeof(int32_t);

        // Write the error code.
        int16_t network_error_code = htons(error_code);
        memcpy(response_buffer.data() + current_offset, &network_error_code, sizeof(network_error_code));
        current_offset += sizeof(network_error_code);

        send(client_fd, response_buffer.data(), response_buffer.size(), 0);
    }

    std::cout << "Response sent\n" << std::endl;

    // Clean up and close the sockets.
    close(client_fd);
    close(server_fd);
    return 0;
}