#pragma once
#include <arpa/inet.h>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>
namespace chat {
constexpr uint16_t MAGIC=0xC4A7; constexpr uint8_t VERSION=2; constexpr uint32_t MAX_PAYLOAD=65536; constexpr size_t HEADER_SIZE=20;
constexpr uint16_t ENCRYPTED=1,HAS_MAC=2;
enum MsgType:uint8_t{REQUEST=1,RESPONSE=2,PUSH=3,ERROR=4};
enum Proc:uint16_t{LOGIN=1,LIST_GROUPS=2,CREATE_GROUP=3,JOIN_GROUP=4,SEND_MESSAGE=5,LEAVE_GROUP=6,ASK_BOT=7,LOG_EVENT=99};
struct Header{uint16_t magic=MAGIC;uint8_t version=VERSION,msg_type=REQUEST;uint32_t request_id=0;uint16_t proc_id=0,flags=0;uint32_t seq_num=0,payload_len=0;};
inline void put16(std::vector<uint8_t>&b,uint16_t x){x=htons(x);auto*p=reinterpret_cast<uint8_t*>(&x);b.insert(b.end(),p,p+2);} inline void put32(std::vector<uint8_t>&b,uint32_t x){x=htonl(x);auto*p=reinterpret_cast<uint8_t*>(&x);b.insert(b.end(),p,p+4);}
inline uint16_t get16(const uint8_t*p){uint16_t x;std::memcpy(&x,p,2);return ntohs(x);} inline uint32_t get32(const uint8_t*p){uint32_t x;std::memcpy(&x,p,4);return ntohl(x);}
inline std::vector<uint8_t> encode_header(const Header&h){std::vector<uint8_t>b;b.reserve(20);put16(b,h.magic);b.push_back(h.version);b.push_back(h.msg_type);put32(b,h.request_id);put16(b,h.proc_id);put16(b,h.flags);put32(b,h.seq_num);put32(b,h.payload_len);return b;}
inline Header decode_header(const uint8_t*p){Header h;h.magic=get16(p);h.version=p[2];h.msg_type=p[3];h.request_id=get32(p+4);h.proc_id=get16(p+8);h.flags=get16(p+10);h.seq_num=get32(p+12);h.payload_len=get32(p+16);if(h.magic!=MAGIC||h.version!=VERSION||h.payload_len>MAX_PAYLOAD)throw std::runtime_error("invalid frame header");return h;}
class ByteWriter{public:std::vector<uint8_t>data;void u8(uint8_t x){data.push_back(x);}void u32(uint32_t x){put32(data,x);}void str(const std::string&s){if(s.size()>MAX_PAYLOAD)throw std::runtime_error("string too long");u32(static_cast<uint32_t>(s.size()));data.insert(data.end(),s.begin(),s.end());}};
class ByteReader{const uint8_t*p_;size_t n_,i_=0;void need(size_t n){if(n>n_-i_)throw std::runtime_error("payload underrun");}public:ByteReader(const uint8_t*p,size_t n):p_(p),n_(n){}uint8_t u8(){need(1);return p_[i_++];}uint32_t u32(){need(4);auto x=get32(p_+i_);i_+=4;return x;}std::string str(){auto n=u32();need(n);std::string s(reinterpret_cast<const char*>(p_+i_),n);i_+=n;return s;}};
inline std::vector<uint8_t> frame(Header h,const std::vector<uint8_t>&p,const std::vector<uint8_t>&mac={}){if(p.size()>MAX_PAYLOAD)throw std::runtime_error("payload too large");h.payload_len=static_cast<uint32_t>(p.size());auto b=encode_header(h);b.insert(b.end(),p.begin(),p.end());b.insert(b.end(),mac.begin(),mac.end());return b;}
}
