#pragma once
#include <yuumi/types.hpp>
#include <asio.hpp>
#include <algorithm>
#include <filesystem>
#include <string>
#include <string_view>

namespace yuumi {
    constexpr std::string_view SOCKET_EXTENSION = ".sock";
    constexpr std::size_t MAX_PIPE_NAME_LENGTH = 64;

    inline std::string resolve_transport_address(const std::string& pipe_name) {
        const std::size_t safe_name_length = std::min(pipe_name.size(), MAX_PIPE_NAME_LENGTH);
        const std::string safe_name = pipe_name.substr(0, safe_name_length);
        return (std::filesystem::temp_directory_path() / (safe_name + std::string(SOCKET_EXTENSION))).string();
    }

    /**
     * @brief Gestore del trasporto fisico (Unix Domain Sockets).
     * Nasconde le differenze tra OS e fornisce un'interfaccia stream uniforme.
     */
    class Transport {
    public:
        using SocketType = asio::local::stream_protocol::socket;

        explicit Transport(asio::io_context& ctx) : _io_ctx(ctx), _socket(ctx) {}

        /**
         * @brief Avvia il server nel path specificato.
         */
        Result<> listen(const std::string& pipe_name) {
            try {
                std::string socket_path = resolve_transport_address(pipe_name);
                std::filesystem::remove(socket_path);
                asio::local::stream_protocol::endpoint endpoint(socket_path);
                asio::local::stream_protocol::acceptor acceptor(_io_ctx, endpoint);
                acceptor.accept(_socket);
                return {};
            } catch (...) {
                return std::unexpected(Error::ConnectionFailed);
            }
        }

        SocketType& socket() { return _socket; }

    private:
        asio::io_context& _io_ctx;
        SocketType _socket;
    };
}

/* modificato: 2026-05-24 | fix DIV-001 + DIV-007 | asio::local su tutte le piattaforme */
