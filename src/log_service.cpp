#include "protocol.hpp"
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/stat.h>
#include <unistd.h>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <cstring>
using namespace chat;
static bool readn(int fd,void*p,size_t n){auto*b=static_cast<char*>(p);while(n){ssize_t r=read(fd,b,n);if(r==0)return false;if(r<0){if(errno==EINTR)continue;return false;}b+=r;n-=static_cast<size_t>(r);}return true;}
static bool writen(int fd,const void*p,size_t n){auto*b=static_cast<const char*>(p);while(n){ssize_t r=write(fd,b,n);if(r<0){if(errno==EINTR)continue;return false;}b+=r;n-=static_cast<size_t>(r);}return true;}
int main(){std::filesystem::create_directories("logs");chmod("logs",0700);int fd=socket(AF_UNIX,SOCK_STREAM,0);if(fd<0)return 1;sockaddr_un a{};a.sun_family=AF_UNIX;std::strncpy(a.sun_path,"/tmp/chat_log.sock",sizeof(a.sun_path)-1);unlink(a.sun_path);if(bind(fd,reinterpret_cast<sockaddr*>(&a),sizeof(a))<0||listen(fd,16)<0){perror("listen");return 1;}for(;;){int c=accept(fd,nullptr,nullptr);if(c<0){if(errno==EINTR)continue;break;}uint8_t hb[HEADER_SIZE];if(readn(c,hb,sizeof hb)){try{auto h=decode_header(hb);std::vector<uint8_t>p(h.payload_len);if(readn(c,p.data(),p.size())){std::string s(p.begin(),p.end());for(char&x:s)if(static_cast<unsigned char>(x)<32&&x!='\t')x=' ';struct stat st{};if(stat("logs/audit.log",&st)==0&&st.st_size>1024*1024)rename("logs/audit.log","logs/audit.log.1");std::ofstream f("logs/audit.log",std::ios::app);f<<s<<'\n';f.close();Header ack;ack.msg_type=RESPONSE;ack.request_id=h.request_id;ack.proc_id=LOG_EVENT;auto out=frame(ack,{});writen(c,out.data(),out.size());}}catch(const std::exception&e){std::cerr<<e.what()<<'\n';}}close(c);}close(fd);return 0;}
