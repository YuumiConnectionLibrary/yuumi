#pragma once
#include <yuumi/types.hpp>
#include <asio.hpp>
#include <filesystem>
#include <string>
#include <string_view>

#if defined(_WIN32)
#include <asio/windows/stream_handle.hpp>
#endif

namespace yuumi {

    inline std::string resolve_transport_address(const std::string& pipe_name) {
#if defined(_WIN32)
        return "\\\\.\\pipe\\" + pipe_name;
#else
        constexpr std::string_view SOCKET_EXTENSION = ".sock";
        return (std::filesystem::temp_directory_path() / (pipe_name + std::string(SOCKET_EXTENSION))).string();
#endif
    }

    /**
     * @brief Gestore del trasporto fisico (Named Pipes/Unix Sockets).
     * Nasconde le differenze tra OS e fornisce un'interfaccia stream uniforme.
     */
    class Transport {
    public:
#if defined(_WIN32)
        using SocketType = asio::windows::stream_handle;
#else
        using SocketType = asio::local::stream_protocol::socket;
#endif

        explicit Transport(asio::io_context& ctx) : _socket(ctx) {}

        /**
         * @brief Avvia il server nel path specificato.
         * Su Windows il path sarà convertito in una Named Pipe (es. \\.\pipe\yuumi).
         */
        Result<> listen(const std::string& pipe_name) {
            try {
#if defined(_WIN32)
                std::string full_pipe_path = resolve_transport_address(pipe_name);
                HANDLE hPipe = CreateNamedPipeA(
                    full_pipe_path.c_str(),
                    PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
                    PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT,
                    1, 1024 * 16, 1024 * 16, 0, NULL);

                if (hPipe == INVALID_HANDLE_VALUE) return std::unexpected(Error::ConnectionFailed);
                _socket.assign(hPipe);
                
                // Attesa connessione sincrona per semplicità nel bridge
                ConnectNamedPipe(hPipe, NULL); 
#else
                std::string socket_path = resolve_transport_address(pipe_name);
                std::filesystem::remove(socket_path); // Pulisce socket precedente
                asio::local::stream_protocol::endpoint ep(socket_path);
                asio::local::stream_protocol::acceptor acceptor(_socket.get_executor(), ep);
                acceptor.accept(_socket);
#endif
                return {};
            } catch (...) {
                return std::unexpected(Error::ConnectionFailed);
            }
        }

        SocketType& socket() { return _socket; }

    private:
        SocketType _socket;
    };
}
