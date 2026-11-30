# Secure Multi-Group Chat Server

Minimal C++17 TLS chat demonstration using POSIX sockets, epoll, OpenSSL, libsodium, and libcurl.

## Build

```sh
sudo apt-get update
sudo apt-get install -y build-essential cmake pkg-config libssl-dev libsodium-dev libcurl4-openssl-dev
./gen_certs.sh
mkdir -p build && cd build
cmake .. && make -j4
```

Run `./build/log_service` and `./build/chat_server --mock-llm` in terminals one and two. In terminals three and four, run `./build/chat_client` and `./build/bot_test` (or `./build/attacker`). The server listens on port 8443. Client login uses `alice`, `bob`, or `eve`, each with password `pass123`.

The `.gitignore` excludes private keys, generated PEM/JSON files, environment secrets, logs, persistent data, and build output. Do not commit credentials or production keys.
