#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace GST {
namespace NET {

class Buffer {
    friend class Connection;
public:
    explicit Buffer(std::size_t initial_size = 1024);

    void write(const char* data, std::size_t len);
    void write(const std::string& data);

    std::string_view peek() const;
    void consume(std::size_t n);

    std::size_t readable_bytes() const;
    std::size_t capacity() const;
    void shrink();

private:
    char* prepare_write(std::size_t bytes, std::size_t limit);
    void commit_write(std::size_t bytes);
    std::size_t writable_bytes() const;
    void reset_if_empty();

    std::vector<char> _buf;
    std::size_t _read_idx;
    std::size_t _write_idx;
};

} // namespace NET
} // namespace GST
