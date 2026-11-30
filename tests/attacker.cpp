#include "protocol.hpp"
#include "crypto_utils.hpp"
#include <openssl/ssl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <iostream>
using namespace chat;
int main(){SSL_CTX*c=SSL_CTX_new(TLS_client_method());SSL_CTX_set_verify(c,SSL_VERIFY_NONE,nullptr);int fd=socket(AF_INET,SOCK_STREAM,0);sockaddr_in a{};a.sin_family=AF_INET;a.sin_port=htons(8443);inet_pton(AF_INET,"127.0.0.1",&a.sin_addr);if(connect(fd,reinterpret_cast<sockaddr*>(&a),sizeof a)<0){perror("connect");return 1;}SSL*s=SSL_new(c);SSL_set_fd(s,fd);if(SSL_connect(s)!=1){std::cerr<<"TLS failed\n";return 1;}auto sendraw=[&](const std::vector<uint8_t>&b){SSL_write(s,b.data(),static_cast<int>(b.size()));};Header h;h.msg_type=REQUEST;h.proc_id=LOGIN;h.request_id=1;ByteWriter w;w.str("alice");w.str("pass123");auto over=encode_header(h);over[16]=0;over[17]=1;over[18]=0;over[19]=1;sendraw(over);Header bad=h;bad.magic=0;sendraw(frame(bad,w.data));h.request_id=3;sendraw(frame(h,w.data));Header fake;fake.msg_type=REQUEST;fake.proc_id=SEND_MESSAGE;fake.flags=HAS_MAC;fake.request_id=4;fake.seq_num=1;ByteWriter fw;fw.u32(1);fw.str("attack");auto f=frame(fake,fw.data);f.resize(f.size()+crypto_auth_BYTES);sendraw(f);std::cout<<"Malformed, unauthenticated and forged-token probes sent; run with a test server to inspect rejection.\n";SSL_shutdown(s);SSL_free(s);close(fd);SSL_CTX_free(c);return 0;}
