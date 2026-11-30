#pragma once
#include <sodium.h>
#include <array>
#include <stdexcept>
#include <string>
#include <vector>
namespace chat {
inline void sodium_ready(){if(sodium_init()<0)throw std::runtime_error("libsodium init failed");}
inline std::string password_hash(const std::string&p){sodium_ready();char out[crypto_pwhash_STRBYTES];if(crypto_pwhash_str(out,p.c_str(),p.size(),crypto_pwhash_OPSLIMIT_INTERACTIVE,crypto_pwhash_MEMLIMIT_INTERACTIVE)!=0)throw std::runtime_error("password hashing failed");return out;}
inline bool password_verify(const std::string&h,const std::string&p){return crypto_pwhash_str_verify(h.c_str(),p.c_str(),p.size())==0;}
inline std::string session_token(){sodium_ready();unsigned char b[32];randombytes_buf(b,sizeof b);char out[65];sodium_bin2hex(out,sizeof out,b,sizeof b);return out;}
inline std::array<unsigned char,crypto_auth_KEYBYTES> derive_key(const std::string&t){std::array<unsigned char,crypto_auth_KEYBYTES>k{};crypto_generichash(k.data(),k.size(),reinterpret_cast<const unsigned char*>(t.data()),t.size(),nullptr,0);return k;}
inline std::array<unsigned char,crypto_auth_BYTES> mac(const std::vector<uint8_t>&b,const std::array<unsigned char,crypto_auth_KEYBYTES>&k){std::array<unsigned char,crypto_auth_BYTES>m{};crypto_auth(m.data(),b.data(),b.size(),k.data());return m;}
inline bool verify_mac(const std::vector<uint8_t>&b,const unsigned char*m,const std::array<unsigned char,crypto_auth_KEYBYTES>&k){return crypto_auth_verify(m,b.data(),b.size(),k.data())==0;}
}
