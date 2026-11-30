#include "protocol.hpp"
#include "crypto_utils.hpp"
#include <openssl/ssl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <iostream>
#include <thread>
#include <vector>
using namespace chat;
static bool readn(SSL*s,uint8_t*p,size_t n){while(n){int r=SSL_read(s,p,static_cast<int>(n));if(r<=0)return false;p+=r;n-=static_cast<size_t>(r);}return true;}
static void run(int idx){try{SSL_CTX*c=SSL_CTX_new(TLS_client_method());SSL_CTX_set_verify(c,SSL_VERIFY_NONE,nullptr);int fd=socket(AF_INET,SOCK_STREAM,0);sockaddr_in a{};a.sin_family=AF_INET;a.sin_port=htons(8443);inet_pton(AF_INET,"127.0.0.1",&a.sin_addr);if(connect(fd,reinterpret_cast<sockaddr*>(&a),sizeof a)<0){close(fd);SSL_CTX_free(c);return;}SSL*s=SSL_new(c);SSL_set_fd(s,fd);if(SSL_connect(s)!=1){SSL_free(s);close(fd);SSL_CTX_free(c);return;}auto req=[&](uint16_t proc,uint32_t id,const std::vector<uint8_t>&p,const std::array<unsigned char,crypto_auth_KEYBYTES>*k,uint32_t seq){Header h;h.msg_type=REQUEST;h.proc_id=proc;h.request_id=id;h.seq_num=seq;h.payload_len=static_cast<uint32_t>(p.size());if(k)h.flags=HAS_MAC;auto b=encode_header(h);b.insert(b.end(),p.begin(),p.end());if(k){auto m=mac(b,*k);b.insert(b.end(),m.begin(),m.end());}SSL_write(s,b.data(),static_cast<int>(b.size()));uint8_t hb[HEADER_SIZE];if(!readn(s,hb,sizeof hb))return std::vector<uint8_t>{};Header rh=decode_header(hb);std::vector<uint8_t>o(rh.payload_len);readn(s,o.data(),o.size());return o;};ByteWriter l;l.str("alice");l.str("pass123");auto out=req(LOGIN,1,l.data,nullptr,0);ByteReader r(out.data(),out.size());auto token=r.str();auto key=derive_key(token);for(int n=0;n<8;++n){ByteWriter w;w.u32(1);w.str("chat task");req(SEND_MESSAGE,2+n*2,w.data,&key,static_cast<uint32_t>(n*2+1));ByteWriter b;b.u32(1);b.str("test bot prompt "+std::to_string(idx));req(ASK_BOT,3+n*2,b.data,&key,static_cast<uint32_t>(n*2+2));}SSL_shutdown(s);SSL_free(s);close(fd);SSL_CTX_free(c);}catch(...) {}}
int main(){std::vector<std::thread>t;for(int i=0;i<25;++i)t.emplace_back(run,i);for(auto&x:t)x.join();std::cout<<"Completed 25 concurrent TLS clients.\n";return 0;}
